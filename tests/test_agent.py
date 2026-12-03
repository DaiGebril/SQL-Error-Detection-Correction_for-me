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


@pytest.mark.parametrize("sql", [
    # aggregate inside a subquery does not make the outer query grouped
    "SELECT name FROM employees WHERE salary > (SELECT AVG(salary) FROM employees)",
    # CTE names and derived-table columns are not schema objects
    "WITH t AS (SELECT name FROM customers) SELECT name FROM t",
    "SELECT x FROM (SELECT name AS x FROM customers) s",
    # joins with USING, explicit CROSS JOIN, and comma joins linked in WHERE
    "SELECT c.name, o.total_amount FROM customers c JOIN orders o USING (id)",
    "SELECT * FROM customers CROSS JOIN orders",
    "SELECT * FROM customers, orders WHERE customers.id = orders.customer_id",
    # window functions are not GROUP BY aggregates
    "SELECT name, SUM(salary) OVER () FROM employees",
    # GROUP BY an alias, a position, or an expression
    "SELECT city AS c, COUNT(*) FROM customers GROUP BY c",
    "SELECT city, COUNT(*) FROM customers GROUP BY 1",
    "SELECT LOWER(city), COUNT(*) FROM customers GROUP BY LOWER(city)",
    # grouping by the primary key makes the other columns of that table valid
    "SELECT c.id, c.name, COUNT(o.id) FROM customers c JOIN orders o ON o.customer_id = c.id GROUP BY c.id",
    # correlated subqueries
    "SELECT name, (SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id) AS n FROM customers c",
    "SELECT name FROM customers WHERE id IN (SELECT customer_id FROM orders)",
    "SELECT name FROM customers UNION SELECT name FROM employees",
])
def test_valid_queries_have_no_false_positives(sql):
    rep = agent.analyze(sql)
    assert rep.errors == [], [e.description for e in rep.errors]
    assert rep.status == "no_errors_detected"


@pytest.mark.parametrize("sql, category", [
    ("SELECT c.name FROM customers c JOIN orders o", "JOIN_ERROR"),
    ("SELECT * FROM customers, orders", "JOIN_ERROR"),
    ("SELECT c.name FROM customers c, orders o JOIN employees e ON c.id = e.id", "JOIN_ERROR"),
    ("SELECT department_id, name, MAX(salary) FROM employees GROUP BY department_id", "GROUP_BY_ERROR"),
    ("SELECT x FROM (SELECT nme AS x FROM customers) s", "INVALID_COLUMN"),
    ("SELECT name FROM customers c WHERE c.id IN (SELECT o.cust_id FROM orders o)", "INVALID_COLUMN"),
])
def test_errors_in_nested_queries_are_still_found(sql, category):
    rep = agent.analyze(sql)
    assert category in {e.category for e in rep.errors}


def test_group_by_error_inside_subquery_is_not_fixed_on_the_outer_query():
    sql = ("SELECT name FROM customers WHERE id IN "
           "(SELECT customer_id, MAX(total_amount) FROM orders GROUP BY status)")
    rep = agent.analyze(sql)
    assert "GROUP_BY_ERROR" in {e.category for e in rep.errors}
    assert not any(c.source == "deterministic" for c in rep.corrections)


def test_group_by_fix_adds_missing_column():
    rep = agent.analyze("SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name")
    assert "GROUP BY name, salary" in rep.corrections[0].sql


def test_failed_correction_is_kept_and_not_offered_for_approval(monkeypatch):
    # The deterministic fix fails verification and the LLM is off:
    # the report keeps the failed attempt, says unresolved, and asks for no approval.
    monkeypatch.setattr(agent, "add_to_group_by", lambda sql, cols, dialect=None: "SELECT nme FROM employees")
    rep = agent.analyze("SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name")
    assert rep.status == "unresolved"
    assert rep.corrections and rep.corrections[-1].sql == "SELECT nme FROM employees"
    assert rep.approval_required is False
