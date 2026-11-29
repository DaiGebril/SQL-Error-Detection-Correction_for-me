"""Synthetic error dataset and detection evaluation.

Follows the PDF pipeline:
  1. Start from valid queries.
  2. Inject known errors (mutations) and label each result with the injected category.
  3. Run every query through the agent.
  4. Measure how often the agent detects the injected category (recall),
     and how often it reports errors on valid queries (false positives).

The LLM is turned off during evaluation, so results are reproducible and cost nothing.

Run from the project root:  python scripts/run_eval.py
"""
import json
import os
import re

from pathlib import Path

from sql_agent import agent

PROJECT_ROOT = Path(__file__).resolve().parents[3]
OUT_DIR = PROJECT_ROOT / "data" / "datasets"

SEEDS = [
    "SELECT name FROM customers WHERE city = 'Cairo'",
    "SELECT id, name FROM customers",
    "SELECT name, email FROM customers WHERE city = 'Giza'",
    "SELECT name FROM employees WHERE salary > 8000",
    "SELECT name, salary FROM employees WHERE department_id = 10",
    "SELECT id, total_amount FROM orders WHERE status = 'paid'",
    "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id = c.id",
    "SELECT city, COUNT(*) FROM customers GROUP BY city",
    "SELECT department_id, SUM(salary) FROM employees GROUP BY department_id",
    "SELECT status, SUM(total_amount) FROM orders GROUP BY status",
]

TABLE_TYPOS = {"customers": "custumers", "employees": "employes", "orders": "ordrs"}
COLUMN_TYPOS = {"name": "nme", "salary": "salaryy", "city": "cty", "total_amount": "total_amt",
                "customer_id": "cust_id", "department_id": "dept_id", "status": "stats", "email": "emial"}


def mutate_syntax(sql):
    return ("SYNTAX_ERROR", re.sub(r" FROM ", " FROM ( ", sql, count=1))


def mutate_table(sql):
    m = re.search(r"FROM (\w+)", sql)
    if not m or m.group(1) not in TABLE_TYPOS:
        return None
    return ("INVALID_TABLE", sql.replace(f"FROM {m.group(1)}", f"FROM {TABLE_TYPOS[m.group(1)]}", 1))


def mutate_column(sql):
    for col, typo in COLUMN_TYPOS.items():
        pattern = rf"\b{col}\b"
        if re.search(pattern, sql):
            return ("INVALID_COLUMN", re.sub(pattern, typo, sql, count=1))
    return None


def mutate_join(sql):
    if " JOIN " not in sql or " ON " not in sql:
        return None
    return ("JOIN_ERROR", re.sub(r" ON .*$", "", sql))


def mutate_group_by(sql):
    if " GROUP BY " not in sql:
        return None
    return ("GROUP_BY_ERROR", re.sub(r" GROUP BY .*$", "", sql))


def mutate_data_type(sql):
    m = re.search(r"WHERE (\w+) (=|>) (\d+)", sql)
    if not m:
        return None
    return ("DATA_TYPE_ERROR", sql[:m.start(3)] + "'high'" + sql[m.end(3):])


MUTATORS = [mutate_syntax, mutate_table, mutate_column, mutate_join, mutate_group_by, mutate_data_type]


def build_dataset():
    rows = []
    for sql in SEEDS:
        rows.append({"sql": sql, "label": "VALID", "mutation": None})
        for fn in MUTATORS:
            res = fn(sql)
            if res and res[1] != sql:
                label, bad_sql = res
                rows.append({"sql": bad_sql, "label": label, "mutation": fn.__name__})
    return rows


def evaluate(rows):
    original_llm = agent.LLM_FN
    original_log = agent.AUDIT_LOG
    agent.LLM_FN = lambda *a, **k: None                      # deterministic only
    agent.AUDIT_LOG = os.path.join(OUT_DIR, "eval_audit.jsonl")
    results = []
    try:
        for row in rows:
            rep = agent.analyze(row["sql"])
            detected = sorted({e.category for e in rep.errors})
            if row["label"] == "VALID":
                correct = not detected
            else:
                correct = row["label"] in detected
            results.append({**row, "detected": detected, "status": rep.status, "correct": correct})
    finally:
        agent.LLM_FN = original_llm
        agent.AUDIT_LOG = original_log
    return results


def summarize(results):
    print(f"{'label':<20}{'count':>7}{'detected':>10}{'recall':>9}")
    metrics = {}
    for label in sorted({r["label"] for r in results if r["label"] != "VALID"}):
        rows = [r for r in results if r["label"] == label]
        hit = sum(1 for r in rows if label in r["detected"])
        metrics[label] = {"count": len(rows), "detected": hit, "recall": round(hit / len(rows), 2)}
        print(f"{label:<20}{len(rows):>7}{hit:>10}{metrics[label]['recall']:>9.0%}")

    valid = [r for r in results if r["label"] == "VALID"]
    fp = sum(1 for r in valid if r["detected"])
    metrics["VALID"] = {"count": len(valid), "false_positives": fp,
                        "false_positive_rate": round(fp / len(valid), 2)}
    print(f"\nValid queries: {len(valid)} | false positives: {fp}")
    metrics["overall_accuracy"] = round(sum(r["correct"] for r in results) / len(results), 2)
    print(f"Overall accuracy: {metrics['overall_accuracy']:.0%} over {len(results)} queries")
    return metrics

