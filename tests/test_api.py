"""FastAPI service (member 6)."""
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient  # noqa: E402

from sql_agent import agent  # noqa: E402
from sql_agent.api.main import app  # noqa: E402


@pytest.fixture
def client(monkeypatch, tmp_path):
    monkeypatch.setattr(agent, "LLM_FN", lambda *a, **k: None)
    monkeypatch.setattr(agent, "AUDIT_LOG", str(tmp_path / "audit.jsonl"))
    monkeypatch.delenv("AGENT_PUBLISH_EVENTS", raising=False)
    return TestClient(app)


def test_health(client):
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_analyze_and_approve(client):
    r = client.post("/analyze", json={
        "sql": "SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name"})
    assert r.status_code == 200
    report = r.json()
    assert report["status"] == "fixed_verified"
    assert "GROUP BY name, salary" in report["corrections"][0]["sql"]
    assert report["approval_required"] and not report["approved"]

    r = client.post("/approve", json={"request_id": report["request_id"]})
    assert r.status_code == 200 and r.json()["approved"] is True


def test_destructive_query_is_rejected(client):
    r = client.post("/analyze", json={"sql": "DROP TABLE customers"})
    assert r.json()["status"] == "rejected"


def test_expected_rows_and_custom_schema(client):
    r = client.post("/analyze", json={
        "sql": "SELECT name FROM customers WHERE city = 'Cairo'",
        "expected_rows": [["Ahmed"], ["Sara"]],
    })
    assert r.json()["status"] == "no_errors_detected"
    r = client.post("/analyze", json={
        "sql": "SELECT titel FROM books",
        "schema_ddl": "CREATE TABLE books (id INT, title TEXT);",
    })
    errors = r.json()["errors"]
    assert errors[0]["category"] == "INVALID_COLUMN" and errors[0]["suggestion"] == "title"


def test_approve_errors(client):
    assert client.post("/approve", json={"request_id": "nope"}).status_code == 404
    rid = client.post("/analyze", json={"sql": "SELECT id FROM customers"}).json()["request_id"]
    assert client.post("/approve", json={"request_id": rid}).status_code == 409


def test_input_validation(client):
    assert client.post("/analyze", json={"sql": ""}).status_code == 422
    assert client.post("/analyze", json={"sql": "x" * 10001}).status_code == 422


def test_metrics_endpoint(client):
    client.post("/analyze", json={"sql": "SELECT id FROM customers"})
    r = client.get("/metrics/")
    assert r.status_code == 200 and "api_analyses_total" in r.text
