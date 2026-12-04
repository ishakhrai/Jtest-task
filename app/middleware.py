import logging
import time
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, Request, Response

logger = logging.getLogger(__name__)


def add_request_log(app: FastAPI) -> None:
    """Log every request with its status and how long it took."""

    @app.middleware("http")
    async def log_request(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        started = time.perf_counter()
        status = 500  # what the client gets if the handler raises
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            if request.url.path != "/health":  # probes would drown the rest
                milliseconds = (time.perf_counter() - started) * 1000
                logger.info(f"{request.method} {request.url.path} -> {status} in {milliseconds:.1f} ms")
