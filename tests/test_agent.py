"""Regression tests for the core agent. Run with: pytest"""
import pytest

from sql_agent import agent


@pytest.fixture(autouse=True)
def isolated(monkeypatch, tmp_path):
    # No LLM calls, and the audit log goes to a temporary folder
    monkeypatch.setattr(agent, "LLM_FN", lambda *a, **k: None)
    monkeypatch.setattr(agent, "AUDIT_LOG", str(tmp_path / "audit.jsonl"))


@pytest.mark.parametrize("sql, categories, status", [
    ("SELECT id, name FROM customers WHERE city = 'Cairo'", set(), "no_errors_detected"),
    ("SELECT name FROM custumers", {"INVALID_TABLE"}, "fixed_verified"),
    ("SELECT nme FROM customers WHERE city = 'Cairo'", {"INVALID_COLUMN"}, "fixed_verified"),
    ("SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name",
     {"GROUP_BY_ERROR"}, "fixed_verified"),
    ("SELECT name FROM customers WHERE", {"SYNTAX_ERROR"}, "unresolved"),
    ("SELECT name FROM customers WHERE city = 'Luxor'", {"LOGICAL_SUSPECTED"}, "needs_clarification"),
    ("DROP TABLE customers", set(), "rejected"),
])
def test_analysis(sql, categories, status):
    rep = agent.analyze(sql)
    assert {e.category for e in rep.errors} == categories
    assert rep.status == status


def test_misspelled_column_is_corrected_to_schema_name():
    rep = agent.analyze("SELECT salaryy FROM employees", db_error_message='column "salaryy" does not exist')
    assert rep.corrections[0].sql == "SELECT salary FROM employees"


def test_group_by_fix_adds_missing_column():
    rep = agent.analyze("SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name")
    assert "GROUP BY name, salary" in rep.corrections[0].sql
