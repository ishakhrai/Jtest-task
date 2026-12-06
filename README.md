# Visits & Billing

A modular monolith with two modules, Visits and Billing, that talk only through events.
One business operation: `POST /api/visits/{id}/complete`.

FastAPI, PostgreSQL, SQLAlchemy 2 (async), Alembic, RabbitMQ, FastStream. Python 3.14.
Diagrams and the alternatives I weighed are in [docs/DESIGN.md](docs/DESIGN.md).
The architecture on one page: [diagram](https://drive.google.com/file/d/10L5J_rwt-5KNOvZ1y5JgCOY_xIUluyCD/view?usp=sharing).

## Run

```bash
docker compose up --build      # a port is taken: API_PORT=8010 RABBITMQ_UI_PORT=15673 docker compose up --build
```

Swagger: http://localhost:8000/docs. RabbitMQ UI: http://localhost:15672 (guest / guest).

```bash
# needs curl and jq: a visit that is already in progress (demo helper) -> complete it -> its billing record
ID=$(curl -s -X POST localhost:8000/api/visits -H 'content-type: application/json' -d '{
  "start_date_time": "2026-12-01T09:00:00Z", "end_date_time": "2026-12-01T11:30:00Z",
  "description": "Morning care", "rate": "24.00", "status": "in_progress"}' | jq -r .id)

curl -s -X POST localhost:8000/api/visits/$ID/complete | jq
curl -s "localhost:8000/api/billing-records?visit_id=$ID" | jq     # amount 60.00; billing is asynchronous, repeat if items is empty
```

The broker is down: `docker compose stop rabbitmq`, create and complete one more visit (still 200:
the API never talks to the broker), `docker compose start rabbitmq` - a few seconds later the
billing record exists, with no manual step. The waiting event is visible meanwhile:

```bash
docker compose exec postgres psql -U app -c "select id, created_at, published_at from visits.outbox"
```

## Tests

```bash
uv sync && uv run pytest       # needs Docker: starts its own Postgres and RabbitMQ (testcontainers)
uv run ruff check . && uv run mypy app tests && uv run lint-imports
```

They run against a real Postgres and a real RabbitMQ, because what is tested is row locks, unique
indexes and broker confirms. Concurrent requests, the broker being down, duplicate and concurrent
delivery, a replay after a reversal, a database outage in the consumer, an unroutable event and a
poison message each have a test.

## How it works

```
                    one transaction                                    one transaction
POST /complete -> [ UPDATE visits.visits     ]                      [ INSERT billing.billing_records ]
   (api)          [ INSERT visits.outbox     ]                      [   ON CONFLICT DO NOTHING       ]
                             |                                                   ^
                             v                                                   |
                    outbox relay (worker) --publish, confirm--> RabbitMQ --> Billing consumer (worker)
                    marks published_at                          visits.events    acks after commit
                                                                (topic exchange) -> billing.visit-completed
                                                                                 -> ...dlq on reject
```

Two processes from one image: `api` and `worker` (the outbox relay of Visits and the consumer of
Billing). `migrate` runs Alembic once before both.

| Guarantee | How |
|---|---|
| The status change and the event are atomic | Transactional outbox: the `UPDATE` of the visit and the `INSERT` into `visits.outbox` are one Postgres transaction. |
| A completed visit gets a billing record even if the broker is down | The API does not connect to RabbitMQ. The relay publishes with publisher confirms and marks a row only after the confirm; until then it retries. A message no queue is bound for is returned by the broker and counts as a failure. |
| Two concurrent `complete` requests -> one event | `UPDATE ... WHERE id = :id AND status = 'in_progress' RETURNING`: the second request waits for the row lock, re-checks the `WHERE`, matches nothing and returns the completed visit. |
| An event delivered twice -> one record | `billing_records.event_id` is `UNIQUE`, the insert is `ON CONFLICT DO NOTHING`. |
| One active billing record per visit | Partial unique index `(visit_id) WHERE status = 'created'`. |
| The modules are separate | A Postgres schema each, no foreign key between them. `import-linter` fails CI if one module imports the other. Billing has its own model of the event; the exchange, routing key and queue names are settings (`RABBITMQ__...`), one value for both sides. |

Delivery is at-least-once on both hops and the consumer is idempotent; together that is exactly one
billing record per `VisitCompleted` event, and Visits emits one such event per visit. The exception is an
event Billing cannot accept: it is dead-lettered and has no record until a person handles it.

## Decisions

**"After event processing, the visit is completed."** I read it as: the request changes the status and
writes the event atomically, Billing catches up asynchronously. The response says `completed` at
once and the billing record appears a moment later. Two things in the task point to this reading:
the event is named `VisitCompleted`, a fact that has already happened, and the first guarantee is
"a completed visit always gets a billing record", which only makes sense if completion comes before
billing. The other reading - the visit turns `completed` only when Visits consumes its own event -
needs an intermediate state (a status the task does not list, or a pending row in an infrastructure
table) and a consumer inside Visits: more moving parts for the same guarantees.

**Completing a completed visit is 200, not 409.** A client that timed out cannot know whether its
request went through; with an idempotent endpoint it retries. Scheduled, canceled and missed are 409.

**Conditional `UPDATE` instead of `SELECT ... FOR UPDATE`.** Same lock, one statement, no gap between
the check and the write. It relies on READ COMMITTED (the Postgres default); under REPEATABLE READ
the losing request would get a serialization error and need a retry.

**Retries inside the handler, not by an immediate requeue.** My first version nacked with requeue and relied on
the quorum queue's `x-delivery-limit`. Running it showed that RabbitMQ 4.3 does not count a requeue
towards that limit: one bad message looped ten thousand times a minute and blocked the queue. Now the
handler waits and retries in place; after `BILLING__MAX_ATTEMPTS` (a minute or two) it requeues the message
and starts over, so a database outage of any length heals without a person. Only what is wrong with
the message itself goes to the dead-letter queue, at once: a body that fails validation (shape, or a
rate outside what Billing can price), or a database error about its data (SQLSTATE class 22 or 23).

**Polling relay.** Nothing depends on a notification arriving. The cost: when idle, an event waits up
to `OUTBOX__POLL_INTERVAL` (1 s) to be picked up; a backlog adds to that. `FOR UPDATE SKIP LOCKED` makes several workers safe; the rows stay
locked while a batch is published, so the batch is small and the publish has a timeout.

**Billing computes the amount.** The event carries facts (period and rate, the rate as a string); the
pricing rule (`rate x hours`, exact arithmetic, half-up to cents) belongs to Billing.

## Where I questioned the task

- **No version in the path.** I kept `/api/visits/{id}/complete` exactly as specified. A public API
  needs a version, so the next step is `/api/v1/...` with the unversioned path kept as an alias.
- **"Never two billing records" next to a `Reversed` status.** After a reversal a visit may need a
  new record, so I enforce what the task also says: one *active* record per visit, and one record
  per event for good.
- **"Always gets a billing record even if the broker is unavailable".** I extended it to the other
  dependency: a Postgres outage on the Billing side also ends with a record and no manual step.
  "Always" assumes the dependencies come back and keep their data; an event with invalid data
  is left to a person (the dead-letter queue), and so is a fault of ours that is retried without
  end (a missing permission, an event no queue is bound for).
- **Billing by the scheduled period.** The task gives only start and end; in home care the bill
  usually follows the time actually worked (check-in / check-out). That, the currency and the
  rounding rule (I used half-up to cents) are the first questions I would ask.
- **Which statuses may be completed.** I allow only In Progress; whether Scheduled can be completed
  directly is a product decision.

## Known limits

- An event with bad data lands in `billing.visit-completed.dlq` and waits for a person. Any other
  failure is retried forever, so a bug in the handler that one event triggers holds the queue
  instead of losing events.
- Dead-lettering is at-most-once (the quorum queue default): a dead letter can be lost if the broker
  fails while moving it.
- The relay stops a batch at the first failed publish: an event the broker keeps refusing (no
  binding, too large) holds the ones behind it until someone fixes the cause.
- Published outbox rows are never deleted.
- No reconciliation: nothing compares completed visits with billing records. Recovery is manual and
  safe to repeat, because Billing de-duplicates by event id: `UPDATE visits.outbox SET published_at =
  NULL WHERE ...` republishes events (after a lost broker volume), and a dead letter can be moved
  back to the queue once its cause is fixed.
- The module boundary is enforced by the import check, not by the database: both modules connect
  with the same Postgres user.
- The outage tests (broker down, database down in the consumer) use doubles; the real
  `docker compose stop / start` of RabbitMQ and Postgres was checked by hand.
- No authentication, and only one visit transition (the task asks for one operation).
- `GET /health` is liveness only.

## Next steps

Reliability:

- Delayed retry queues (TTL + dead-letter back) instead of retrying in place, so a failing event
  no longer holds the ones behind it; an alert on the dead-letter queue and a command to replay it.
- Backoff per outbox row (`next_attempt_at`), so one event the broker refuses is skipped for a
  while and cannot stall the others.
- Outage tests that stop and start the real containers.

Operations, to make it a production service:

- An `ENVIRONMENT` setting (dev / staging / prod) that picks the defaults (log format, docs on or
  off) and tags everything below.
- Error tracking (Sentry) in both processes: an unhandled error, a dead-lettered event and a retry
  loop that does not end should reach a person, not only the log.
- Prometheus metrics with alerts: age of the oldest unpublished event, dead letters, retries,
  request latency.
- Tracing with the event id carried from the request to the billing record; today it is followed
  through the logs of both processes (`LOG_FORMAT=json` for a collector).
- Outbox cleanup: a periodic delete of published rows, or partitioning by day.
- A readiness probe that checks Postgres (and the broker, for the worker).

API and domain:

- API versioning: `/api/v1/...`, the unversioned path kept as an alias.
- Authentication and a Postgres role per module with rights on its own schema only.
- The other transitions (start, cancel, miss) and the reversal of a billing record, which the
  `Reversed` status and the partial unique index already allow for.
- Billing by the time actually worked, a currency on the rate, problem+json errors (RFC 9457).
