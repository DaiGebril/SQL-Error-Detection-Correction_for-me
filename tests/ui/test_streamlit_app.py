"""UI tests for ui/streamlit_app.py, run with Streamlit's AppTest (no browser needed).

The LLM is turned off for these tests, so results do not depend on an API key or network.
"""
from pathlib import Path

import pytest
from streamlit.testing.v1 import AppTest

from sql_agent import agent

APP = Path(__file__).resolve().parents[2] / "ui" / "streamlit_app.py"


@pytest.fixture
def app(monkeypatch, tmp_path):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.setattr(agent, "AUDIT_LOG", str(tmp_path / "audit.jsonl"))
    at = AppTest.from_file(str(APP), default_timeout=60)
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def button(at, label):
    return next(b for b in at.button if b.label == label)


def analyze(at):
    button(at, "Analyze").click().run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def values(elements):
    return [e.value for e in elements]


def test_page_loads(app):
    assert app.title[0].value == "SQL Error Detection & Correction"
    assert any(b.label == "Analyze" for b in app.button)


def test_example_selector_fills_query(app):
    app.selectbox(key="example_choice").set_value("Typo in table").run()
    assert app.text_area(key="sql").value == "SELECT name FROM custumers"


def test_default_example_is_fixed_and_verified(app):
    analyze(app)
    assert "Fixed and verified" in values(app.success)
    assert app.code[0].value == "SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name, salary"


def test_typo_in_table_is_corrected(app):
    app.text_area(key="sql").set_value("SELECT name FROM custumers").run()
    analyze(app)
    assert "Fixed and verified" in values(app.success)
    assert app.code[0].value == "SELECT name FROM customers"


def test_valid_query_reports_no_errors(app):
    app.text_area(key="sql").set_value("SELECT id, name FROM customers WHERE city = 'Cairo'").run()
    analyze(app)
    assert "No errors detected" in values(app.success)


def test_destructive_statement_is_rejected(app):
    app.text_area(key="sql").set_value("DROP TABLE customers").run()
    analyze(app)
    assert "Rejected" in values(app.error)


def test_empty_result_asks_for_clarification(app):
    app.text_area(key="sql").set_value("SELECT name FROM customers WHERE city = 'Luxor'").run()
    analyze(app)
    assert "Needs clarification" in values(app.info)


def test_invalid_expected_rows_show_an_error(app):
    app.text_area(key="expected").set_value("not json").run()
    analyze(app)
    assert any("Expected rows are not valid" in v for v in values(app.error))


def test_no_llm_warning_when_key_is_missing(app):
    analyze(app)
    assert not any("LLM was not used" in v for v in values(app.warning))


def test_approval_is_required_and_recorded(app):
    analyze(app)
    assert any(b.label == "Approve correction" for b in app.button)
    button(app, "Approve correction").click().run()
    assert "Correction approved and recorded in the audit log." in values(app.success)
