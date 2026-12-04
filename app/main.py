"""The API process. Run: `fastapi run` (or `fastapi dev` with reload)."""

from app.factory import create_app

app = create_app()
