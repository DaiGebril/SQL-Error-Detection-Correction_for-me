"""Routes: POST /analyze calls agent.analyze and returns the report.

Owner: member 6

POST /analyze   analyze a query; returns the FinalReport (status, errors, explanation, fix ...)
POST /approve   approve the correction of an earlier report (by request_id)
GET  /health    liveness and configuration
"""
import os
import threading
import time
from collections import OrderedDict

from fastapi import APIRouter, HTTPException

from sql_agent import agent
from sql_agent.api.schemas import AnalyzeRequest, AnalyzeResponse, ApproveRequest, HealthResponse
from sql_agent.events.publish import enabled as events_enabled

router = APIRouter()

# Recent reports, so a user can approve a correction after reading it. In memory and
# bounded: approvals must happen while the API process is running.
MAX_REPORTS = int(os.environ.get("API_MAX_REPORTS", "5000"))
_reports = OrderedDict()
_reports_lock = threading.Lock()

# The demo SQLite database is one shared in-memory connection: analyze one query at a time.
# A real PostgreSQL (DB_URL) uses a connection pool and needs no lock.
_sqlite_lock = threading.Lock() if agent.DEMO_ENGINE.dialect.name == "sqlite" else None

try:
    from prometheus_client import Counter, Histogram

    ANALYSES = Counter("api_analyses_total", "Analyses by final status", ["status"])
    LATENCY = Histogram("api_analyze_seconds", "Time to analyze one query",
                        buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30))
    APPROVALS = Counter("api_approvals_total", "Approved corrections")
except ImportError:  # metrics are optional
    ANALYSES = LATENCY = APPROVALS = None


def _remember(report):
    with _reports_lock:
        _reports[report.request_id] = report
        _reports.move_to_end(report.request_id)
        while len(_reports) > MAX_REPORTS:
            _reports.popitem(last=False)


@router.get("/health", response_model=HealthResponse)
def health():
    return HealthResponse(
        status="ok",
        llm_enabled=bool(os.getenv("GROQ_API_KEY")),
        database=agent.DEMO_ENGINE.dialect.name,
        events_enabled=events_enabled(),
    )


@router.post("/analyze", response_model=AnalyzeResponse)
def analyze(req: AnalyzeRequest):
    start = time.perf_counter()
    kwargs = dict(
        schema_ddl=req.schema_ddl or agent.SCHEMA_DDL,
        expected_rows=req.expected_rows,
        expected_behavior=req.expected_behavior,
        db_error_message=req.db_error_message,
        user_id=req.user_id,
        session_id=req.session_id,
        database=req.database,
    )
    if _sqlite_lock:
        with _sqlite_lock:
            report = agent.analyze(req.sql, **kwargs)
    else:
        report = agent.analyze(req.sql, **kwargs)
    _remember(report)
    if ANALYSES:
        ANALYSES.labels(status=report.status).inc()
        LATENCY.observe(time.perf_counter() - start)
    return report


@router.post("/approve", response_model=AnalyzeResponse)
def approve(req: ApproveRequest):
    with _reports_lock:
        report = _reports.get(req.request_id)
    if report is None:
        raise HTTPException(404, "Unknown request_id (or the report expired). Analyze the query again.")
    if report.approved:
        return report
    if not report.approval_required:
        raise HTTPException(409, f"This report has no correction to approve (status: {report.status}).")
    approved = agent.approve_correction(report, user_id=req.user_id, session_id=req.session_id)
    _remember(approved)
    if APPROVALS:
        APPROVALS.inc()
    return approved
