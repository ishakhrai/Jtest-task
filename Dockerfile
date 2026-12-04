FROM python:3.14-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.10 /uv /bin/
WORKDIR /srv
ENV UV_COMPILE_BYTECODE=1
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-cache

FROM python:3.14-slim
RUN useradd --system --uid 1001 app
WORKDIR /srv
COPY --from=build /srv/.venv .venv
COPY pyproject.toml alembic.ini ./
COPY migrations migrations
COPY app app
ENV PATH="/srv/.venv/bin:$PATH" PYTHONUNBUFFERED=1
USER app
EXPOSE 8000
# uvicorn on 0.0.0.0:8000 without reload; the app is named by [tool.fastapi] in pyproject.toml.
CMD ["fastapi", "run"]
