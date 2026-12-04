# Design notes

What talks to what, what is stored where, why each piece was chosen and what happens when
something breaks. The short version is in the [README](../README.md).

- [Components](#components)
- [The happy path](#the-happy-path)
- [The broker is down](#the-broker-is-down)
- [Two requests at once](#two-requests-at-once)
- [Database](#database)
- [Visit statuses](#visit-statuses)
- [Failure cases](#failure-cases)
- [Choices and the alternatives](#choices-and-the-alternatives)
  - [RabbitMQ, not Kafka](#rabbitmq-not-kafka)
  - [Why not Redis](#why-not-redis)
  - [Why not Celery](#why-not-celery)
  - [Why a broker at all](#why-a-broker-at-all)
  - [Outbox, and what else could publish the event](#outbox-and-what-else-could-publish-the-event)
  - [The rest](#the-rest)

## Components

The same picture as an editable draw.io file, with a second page for the database:
[open it in the browser](https://drive.google.com/file/d/10L5J_rwt-5KNOvZ1y5JgCOY_xIUluyCD/view?usp=sharing) (source: [architecture.drawio](architecture.drawio)).

```mermaid
flowchart LR
    client([Client])

    subgraph api["api process (uvicorn)"]
        visits_api["Visits API<br/>POST /api/visits/{id}/complete"]
        billing_api["Billing API<br/>GET /api/billing-records"]
    end

    subgraph worker["worker process (FastStream)"]
        relay["Outbox relay<br/>(Visits)"]
        consumer["VisitCompleted handler<br/>(Billing)"]
    end

    subgraph pg["PostgreSQL"]
        subgraph visits_schema["schema visits"]
            visits_t[("visits")]
            outbox_t[("outbox")]
        end
        subgraph billing_schema["schema billing"]
            records_t[("billing_records")]
        end
    end

    subgraph rmq["RabbitMQ"]
        exchange{{"visits.events<br/>topic exchange"}}
        queue[["billing.visit-completed<br/>quorum queue"]]
        dlq[["billing.visit-completed.dlq"]]
    end

    client --> visits_api
    client --> billing_api
    visits_api -- "one transaction" --> visits_t
    visits_api -- "one transaction" --> outbox_t
    billing_api --> records_t
    relay -- "poll: FOR UPDATE SKIP LOCKED" --> outbox_t
    relay -- "publish + confirm" --> exchange
    exchange -- "visit.completed" --> queue
    queue --> consumer
    queue -. "rejected" .-> dlq
    consumer -- "INSERT ON CONFLICT DO NOTHING" --> records_t
```

- The **api** process has no line to RabbitMQ. A broker outage cannot affect a request:
  the request path does not know a broker exists.
- The only thing crossing from the Visits side to the Billing side is a message. Each module touches
  only its own schema.
- `api` and `worker` are the same image with a different command. `worker` hosts one piece of each
  module; the two pieces do not call each other.

## The happy path

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant A as Visits API
    participant DB as Postgres (visits)
    participant R as Outbox relay
    participant MQ as RabbitMQ
    participant B as Billing handler
    participant BDB as Postgres (billing)

    C->>A: POST /api/visits/{id}/complete
    note over A,DB: one transaction
    A->>DB: UPDATE visits SET status='completed'<br/>WHERE id=:id AND status='in_progress' RETURNING
    A->>DB: INSERT INTO outbox (VisitCompleted)
    A->>DB: COMMIT
    A-->>C: 200, status = completed

    loop every OUTBOX__POLL_INTERVAL
        R->>DB: SELECT unpublished FOR UPDATE SKIP LOCKED
        R->>MQ: publish (persistent, mandatory)
        MQ-->>R: confirm
        R->>DB: UPDATE outbox SET published_at, COMMIT
    end

    MQ->>B: deliver VisitCompleted
    B->>BDB: INSERT billing_records ON CONFLICT DO NOTHING, COMMIT
    B-->>MQ: ack
```

The client gets its answer at step 5. Steps 6-12 happen a moment later: the billing record is
eventually consistent with the visit, typically within a second.

## The broker is down

```mermaid
sequenceDiagram
    actor C as Client
    participant A as Visits API
    participant DB as Postgres (visits)
    participant R as Outbox relay
    participant MQ as RabbitMQ
    participant B as Billing handler

    note over MQ: down
    C->>A: POST /complete
    A->>DB: UPDATE visit + INSERT outbox, COMMIT
    A-->>C: 200

    loop until the broker answers
        R->>DB: SELECT unpublished FOR UPDATE SKIP LOCKED
        R-xMQ: publish
        note over R: error or timeout: log, leave the row<br/>unpublished, sleep, try again
    end

    note over MQ: back up
    R->>MQ: publish
    MQ-->>R: confirm
    R->>DB: mark published, COMMIT
    MQ->>B: deliver
    note over B: billing record created
```

There is no manual step. The event waited in Postgres, which
is the one component the operation cannot do without anyway.

## Two requests at once

```mermaid
sequenceDiagram
    participant A1 as Request 1
    participant DB as Postgres
    participant A2 as Request 2

    A1->>DB: UPDATE ... WHERE status='in_progress'
    note over DB: row locked by request 1
    A2->>DB: UPDATE ... WHERE status='in_progress'
    note over A2: waits for the row lock
    A1->>DB: INSERT outbox, COMMIT
    note over DB: lock released, Postgres re-checks<br/>request 2's WHERE on the new row version
    DB-->>A2: 0 rows
    A2->>DB: SELECT visit
    DB-->>A2: status = completed
    note over A1,A2: both answer 200, one event was written
```

This is ordinary READ COMMITTED behaviour in Postgres: a statement that had to wait for a row lock
re-evaluates its `WHERE` against the committed version of the row. Under REPEATABLE READ request 2
would fail with a serialization error instead and would need a retry.

## Database

```mermaid
erDiagram
    VISITS {
        uuid id PK
        timestamptz start_date_time
        timestamptz end_date_time "CHECK end > start"
        text description
        numeric rate "per hour, CHECK >= 0"
        varchar status "CHECK in (scheduled, in_progress, completed, canceled, missed)"
        timestamptz created_at
        timestamptz completed_at "CHECK set exactly when status = completed"
    }
    OUTBOX {
        uuid id PK "the event id"
        text event_type "routing key"
        jsonb payload
        timestamptz created_at
        timestamptz published_at "NULL until the broker confirmed"
    }
    BILLING_RECORDS {
        uuid id PK
        uuid visit_id "no FK, UNIQUE WHERE status = created"
        uuid event_id UK "de-duplication"
        numeric amount
        varchar status "CHECK in (created, reversed)"
        timestamptz created_at
    }
    VISITS ||--o| OUTBOX : "same transaction"
    VISITS ||..o{ BILLING_RECORDS : "by event only, no FK"
```

`VISITS` and `OUTBOX` are in schema `visits`; `BILLING_RECORDS` is in schema `billing`. The dotted
line is not a database relation - it is there to show that the link exists only as a value carried by
the event.

What each constraint is for:

| Constraint | What it stops |
|---|---|
| `outbox_unpublished_idx ON outbox (created_at) WHERE published_at IS NULL` | The relay scanning a table that only grows. The index holds unpublished rows only. |
| `billing_records.event_id UNIQUE` | A second record from the same event: redelivery, a relay retry, a replay from the DLQ, even after the first record was reversed. |
| `UNIQUE (visit_id) WHERE status = 'created'` | Two active records for one visit, whatever produced them. This is the business rule from the task, kept by the database. A reversed record does not count, so billing again after a reversal stays possible for a new event (nothing emits one today). |
| `CHECK (end_date_time > start_date_time)`, `CHECK (rate >= 0)` | A period that is not positive, a negative rate. The bounds on dates and on the rate are in the HTTP schema. |
| `CHECK ((status = 'completed') = (completed_at IS NOT NULL))` | A status and a timestamp that disagree. It is also the backstop behind the create endpoint's validation, which refuses a visit created as completed; that a completed visit has its event is guaranteed by the transaction in `complete_visit`, not by this constraint. |
| No foreign key `billing_records.visit_id -> visits.id` | Billing depending on a table of another module. |

## Visit statuses

```mermaid
stateDiagram-v2
    [*] --> scheduled
    scheduled --> in_progress
    scheduled --> canceled
    scheduled --> missed
    in_progress --> completed: POST /complete
    completed --> completed: POST /complete (no-op, 200)
    completed --> [*]
    canceled --> [*]
    missed --> [*]
```

Only `in_progress -> completed` is implemented (the task asks for one operation). `complete` on
`scheduled`, `canceled` or `missed` is 409.

## Failure cases

### The request

| Situation | What happens |
|---|---|
| Unknown visit id | 404. |
| Visit is scheduled / canceled / missed | 409, nothing written. |
| Visit is already completed | 200 with the visit, no new event. |
| Two (or ten) `complete` requests at once | All 200, one event. See [the diagram](#two-requests-at-once). Tested. |
| Client times out and retries | The retry is the "already completed" case: 200. |
| API crashes before the commit | Nothing happened. The client gets an error and retries. |
| API crashes after the commit, before the response | The visit is completed and the event is stored. The retry gets 200. |
| Postgres is down | 500. Nothing is half-done: there is one transaction and it did not start. |
| RabbitMQ is down | No effect on the request. |

### Publishing

| Situation | What happens |
|---|---|
| RabbitMQ is down | The relay fails to publish, keeps what the broker already confirmed in that batch, leaves the rest unpublished, sleeps `OUTBOX__POLL_INTERVAL`, tries again, forever. Tested with a publisher that fails; the real stop / start checked by hand. |
| RabbitMQ is down when the worker starts | The worker exits; `restart: unless-stopped` brings it back until the broker is there. The API is unaffected. |
| RabbitMQ dies mid-run | The connection is re-established automatically (aio-pika robust connection); the relay keeps retrying meanwhile. Checked by hand with `docker compose stop / start rabbitmq`. |
| The broker took the message but the confirm was lost | The row is not marked, so the event is published again. Billing ignores the duplicate. |
| The relay crashes after the publish, before marking the row | Same: published again, ignored by Billing. |
| The publish hangs (network black hole) | `OUTBOX__PUBLISH_TIMEOUT` cancels it; the transaction is released and the event retried. |
| No queue is bound for the routing key | The broker returns the message (`mandatory`), the channel turns that into an error (`on_return_raises`), the row stays unpublished. Without this the broker would accept the message and silently drop it. Tested. |
| Postgres is down | The relay loop catches the error, sleeps and tries again. It never exits: a dead relay inside a live worker would be an invisible outage. |
| Several workers | `FOR UPDATE SKIP LOCKED`: each takes different rows. No event is published by two relays at once. |
| The worker is down for hours | Events pile up in the outbox and go out when it is back. |
| RabbitMQ restarts | Nothing is lost: the exchange and the queues are durable, the queues are quorum queues, messages are persistent. |

### Consuming

| Situation | What happens |
|---|---|
| The same event delivered twice | The second insert hits `event_id UNIQUE` and does nothing. Tested, also over the real broker. |
| The same event delivered twice at the same moment | The second insert waits on the unique index for the first to commit, then does nothing. Tested with 10 at once. |
| Another event for a visit that has an active record | The partial unique index makes it a no-op. Tested. |
| An old event replayed after the record was reversed | No new record: the reversed one still holds the `event_id`. Tested. |
| Billing crashes before its commit | No ack was sent, RabbitMQ delivers again. |
| Billing crashes after its commit, before the ack | Delivered again, ignored as a duplicate. |
| Postgres is down while handling | Retried inside the handler every `BILLING__RETRY_DELAY`; after `BILLING__MAX_ATTEMPTS` (1 minute when attempts fail at once, about 2 when each one hangs) the message is requeued and the retries start over, so an outage of any length ends with a billing record. Tested with a database double; the real stop / start checked by hand. |
| The event fails validation: not JSON, a missing field, a rate Billing cannot price, a period that does not end after its start | Rejected at once to `billing.visit-completed.dlq`; the next message is handled normally. Tested over the broker (the period rule at the model). |
| The insert fails in a way that will repeat (SQLSTATE class 22, 23: bad data, constraint) | Dead-lettered at once, without holding the queue for minutes. Tested at the handler: it raises without retrying, and an exception is a reject. |
| The worker keeps dying mid-delivery | The message is redelivered every time: the queue has no delivery limit (`x-delivery-limit: -1`), so a valid event survives any number of crashes. Checked against a real broker: 25 consumer deaths, the message is still queued (with the default limit of 20 it leaves the queue for the DLQ and waits for a person). |
| Something is in the DLQ | A person looks at it, so it needs an alert. The other cases that need a person are faults of ours that are retried without end: a missing permission or table, an event no queue is bound for. |

## Choices and the alternatives

### RabbitMQ, not Kafka

For this task either works, and the design would not change - the outbox, the
relay and the idempotent consumer are the same with any broker. Kafka's idempotent producer and its
transactions make Kafka-to-Kafka exactly-once; they cannot include a Postgres commit, so they do not
replace the outbox.

The differences that matter here:

| | RabbitMQ | Kafka |
|---|---|---|
| What we have | A business event that means "do this once": one visit, one billing record, low volume. | Built for streams: high volume, many readers, history. |
| Acknowledgement | Per message. A bad message is rejected and the next one is handled. | Per partition offset. A message that cannot be processed blocks its partition until the consumer decides to skip it. |
| Dead-lettering | A queue argument. | Not built in: a retry topic, a DLQ topic and the code to move messages between them. |
| Lost-on-the-way protection | `mandatory` + confirms tell the publisher the message reached a queue. | The topic is the storage; there is nothing to "not reach". Simpler here, a point for Kafka. |
| Routing | Exchange and bindings: a new consumer binds its own queue, the publisher does not change. | Consumer groups on a topic: the same, and equally easy. |
| Operating it | One container. | A cluster with more to configure and monitor. |

When I would choose Kafka instead:

- The events are a **log other systems read later**: analytics, an audit trail, rebuilding a
  read model. Kafka keeps messages after they are consumed; RabbitMQ deletes them on ack.
- **Order per key matters** and consumers are scaled out: Kafka keeps order inside a partition
  (partition by `visit_id`). RabbitMQ with several competing consumers does not.
- **Volume**: tens of thousands of events per second.
- **Replay**: a new consumer wants last month's events.

If that day comes the move is small: replace the `publish` function and the subscriber;
the outbox table, the relay loop and the de-duplication stay as they are.

### Why not Redis

It depends on which Redis feature is meant.

- **Pub/Sub** is at-most-once and keeps nothing. A message published while Billing is down, or
  restarting, is gone. That breaks "a completed visit always gets a billing record" outright.
- **Lists** (`LPUSH` / `BRPOP`) have no acknowledgement: a consumer that pops a message and crashes
  has lost it. `LMOVE` to a processing list fixes that at the cost of writing the redelivery logic
  by hand.
- **Streams** with consumer groups are a real option: at-least-once, `XACK`, pending entries that can
  be claimed back with `XAUTOCLAIM`. With the outbox in front and the idempotent consumer behind,
  the three guarantees would hold. What is weaker than RabbitMQ:
  - Durability is a configuration matter. With the usual `appendfsync everysec` a crash can lose the
    last second of acknowledged writes; replication is asynchronous, so a failover can lose them too.
    A quorum queue confirms a message only after a majority of nodes has it on disk.
  - There is no dead-letter queue, no delivery counter that acts on its own, no routing. Each is a
    piece of code to write and test.
  - Memory: the stream lives in RAM, and trimming it (`MAXLEN`) can drop entries nobody has read yet.

Redis is the right tool next to this - a cache, rate limits, locks, a Celery backend. If the project
already ran Redis and no broker, Streams would be a defensible choice to avoid a new component. With a
free choice, a broker built for acknowledged delivery is less code and fewer ways to lose a message.

### Why not Celery

Celery is a task queue: the publisher names the function the worker must run. That is a command
("create a billing record"), and it makes Visits know what Billing does. The task asks for an event
("a visit was completed") that Billing reacts to, and tomorrow Payroll can react to the same event
without Visits changing. Celery also brings its own retry and acknowledgement defaults (ack before
execution unless `acks_late`) that are easy to get wrong for this kind of guarantee. FastStream is a
thin typed layer over the broker itself, so what RabbitMQ does is what the code says.

### Why a broker at all

Postgres is already a durable queue here - the outbox. Billing could poll it with
`FOR UPDATE SKIP LOCKED` and there would be one component fewer. Two reasons not to:

- The task says the modules must not read each other's tables and must talk through a broker.
- It is the right rule beyond the task: with a broker in between, either module can move to its own
  database or service without the other noticing.

### Outbox, and what else could publish the event

| Option | Why not |
|---|---|
| Publish after the commit | The process can die, or the broker be down, between the two: the visit is completed and no event ever exists. This is the exact failure the task forbids. |
| Publish before the commit | The reverse: the event is out and the transaction rolls back. Billing bills a visit that is not completed. |
| Two-phase commit across Postgres and the broker | RabbitMQ does not take part in XA transactions; where it exists it is slow and fragile. |
| Change data capture (Debezium on the WAL) | A good production answer, with no polling and no relay code. It needs Kafka Connect and replication slots to run and watch: too much for this size. The outbox table would stay the same, only the relay is replaced. |
| `LISTEN / NOTIFY` only | A notification sent while nobody listens is lost, so it cannot be the only mechanism. It is a good addition to wake the poller at once. |
| **Outbox + polling relay** | An update and an insert in one transaction, and a loop. Nothing to lose, easy to test. Cost: when idle, up to `OUTBOX__POLL_INTERVAL` before an event is picked up (a backlog adds to it), and a query per interval. |

### The rest

| Choice | Alternative | Why this one |
|---|---|---|
| Conditional `UPDATE ... WHERE status = 'in_progress' RETURNING` | `SELECT ... FOR UPDATE`, then check, then `UPDATE` | Same lock, one statement, no gap between reading and writing. `FOR UPDATE` would be correct too. |
| | Optimistic locking with a version column | The loser gets an error and has to retry. Here the loser simply finds the work done. |
| | An advisory lock or a Redis lock | A second mechanism to keep correct, when the row lock already does it. |
| `event_id UNIQUE` on the billing record | A separate `processed_events` (inbox) table | One event produces one row here, so the row itself can carry the key: one table, one statement. An inbox table is the answer when handling an event has several effects. |
| Partial unique index for "one active record" | Check in code before inserting | A check-then-insert races with itself; an index cannot be raced. |
| Billing computes the amount | Visits sends the amount | The event states facts (period, rate). Pricing is Billing's rule and can change without touching Visits. |
| Repeat `complete` returns 200 | 409 | A client that timed out cannot tell whether it succeeded. With 200 it just retries. |
| Status changes in the request | Status changes when the event is processed | The second needs an intermediate state (a status the task does not list, or a pending row in an infrastructure table) and a consumer inside Visits for its own event. The response would say "accepted" instead of "completed". |
| Retries inside the handler, then a slow requeue; the DLQ only for bad data | An immediate `nack` with requeue and a delivery limit | Tried first. RabbitMQ 4.3 does not count a requeue towards `x-delivery-limit`, and a requeued message returns instantly: one bad message spun ten thousand times a minute. |
| | Delayed retry queues (TTL + dead-letter back) | Better under load: a failing message does not hold the queue. More topology than this task needs; it is the next step. |
| One worker for the relay and the consumer | Two deployments | One thing to run for a demo. They share no code path; splitting is a second entry point. |
| Schema per module in one database | A database per module | A modular monolith: one database to run, boundaries by schema. Next step is a Postgres role per module with rights on its own schema only. |
| `VARCHAR` + `CHECK` for statuses | Postgres `ENUM` | No enum type to manage in migrations. |
| Constraints and indexes declared in the models, migration autogenerated | Hand-written SQL migration | One source of truth; a test runs `alembic check`, which catches drift in tables, columns, types, indexes and unique constraints (not in CHECK expressions or server defaults). |
| Tests on real Postgres and RabbitMQ | Mocks, SQLite | The things under test are row locks, unique indexes and broker confirms. |
