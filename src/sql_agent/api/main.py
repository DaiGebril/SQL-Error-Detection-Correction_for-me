"""FastAPI app.

Owner: member 6

Run locally:   uvicorn sql_agent.api.main:app --reload --port 8000
Docker:        docker compose up -d api      (http://localhost:8000/docs)
Prometheus scrapes GET /metrics.
"""
from fastapi import FastAPI

from sql_agent.api.routes import router

app = FastAPI(
    title="Intelligent SQL Error Detection & Correction",
    version="0.1.0",
    description=(
        "Finds the error in a SQL query, explains it, proposes a fix and checks the fix "
        "read-only. Corrections are applied only after POST /approve."
    ),
)
app.include_router(router)

try:
    from prometheus_client import make_asgi_app

    app.mount("/metrics", make_asgi_app())
except ImportError:  # metrics are optional
    pass
