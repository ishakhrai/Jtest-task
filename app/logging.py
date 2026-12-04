"""Logging for both processes: text for a person at a terminal, JSON for a log collector."""

import json
import logging
from datetime import UTC, datetime
from typing import override

from app.config import settings


class JsonFormatter(logging.Formatter):
    @override
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def setup_logging() -> None:
    """Send every logger through one handler in the format LOG_FORMAT names."""
    handler = logging.StreamHandler()
    if settings.log_format == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s"))
    logging.basicConfig(level=settings.log_level, handlers=[handler], force=True)

    # uvicorn and FastStream install handlers of their own; drop them so their lines get the same format.
    for name in ("uvicorn", "uvicorn.error", "faststream"):
        library = logging.getLogger(name)
        library.handlers.clear()
        library.propagate = True
    # The request middleware logs every request with its duration instead.
    logging.getLogger("uvicorn.access").disabled = True
