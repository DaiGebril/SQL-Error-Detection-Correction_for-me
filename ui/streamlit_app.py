"""Streamlit interface for the SQL error agent.

Run from the project root:  streamlit run ui/streamlit_app.py
"""
import json
import os

import streamlit as st

from sql_agent import agent

st.set_page_config(page_title="SQL Error Detection & Correction", layout="wide")

EXAMPLES = {
    "PDF example: GROUP BY error": (
        "SELECT name, salary FROM employees WHERE department_id = 10 GROUP BY name",
        'column "salary" must appear in the GROUP BY clause or be used in an aggregate function',
    ),
    "PDF example: column typo": ("SELECT salaryy FROM employees", 'column "salaryy" does not exist'),
    "Typo in column": ("SELECT nme FROM customers WHERE city = 'Cairo'", ""),
    "Typo in table": ("SELECT name FROM custumers", ""),
    "Wrong FK column": ("SELECT cust_id FROM orders", ""),
    "Syntax error": ("SELECT name FROM customers WHERE", ""),
    "JOIN without ON": ("SELECT c.name, o.total_amount FROM customers c JOIN orders o", ""),
    "Empty result": ("SELECT name FROM customers WHERE city = 'Luxor'", ""),
    "Valid query": ("SELECT id, name FROM customers WHERE city = 'Cairo'", ""),
    "Destructive statement": ("DROP TABLE customers", ""),
}

# status -> (label shown to the user, Streamlit message type)
STATUS_STYLE = {
    "fixed_verified": ("Fixed and verified", "success"),
    "no_errors_detected": ("No errors detected", "success"),
    "fixed_unverified": ("Fixed, not verified", "warning"),
    "needs_clarification": ("Needs clarification", "info"),
    "unresolved": ("Unresolved", "error"),
    "rejected": ("Rejected", "error"),
}

PLACEHOLDER_QUERY = next(iter(EXAMPLES.values()))[0]
st.session_state.setdefault("example_choice", "Choose an example")
st.session_state.setdefault("sql", PLACEHOLDER_QUERY)
st.session_state.setdefault("dbmsg", "")
st.session_state.setdefault("behavior", "")
st.session_state.setdefault("expected", "")
st.session_state.setdefault("ddl", agent.SCHEMA_DDL)
st.session_state.setdefault("report", None)


def load_example():
    choice = st.session_state.example_choice
    if choice in EXAMPLES:
        st.session_state.sql, st.session_state.dbmsg = EXAMPLES[choice]


def parse_expected(text):
    if not text.strip():
        return None
    data = json.loads(text)
    if not isinstance(data, list) or not all(isinstance(r, list) for r in data):
        raise ValueError('expected a JSON list of lists, for example [["Ahmed"], ["Sara"]]')
    return [tuple(r) for r in data]


def render_report(rep):
    label, kind = STATUS_STYLE.get(rep.status, (rep.status, "info"))
    getattr(st, kind)(label)
    st.write(rep.summary)

    if rep.errors and rep.explanation_source == "template" and os.getenv("OPENAI_API_KEY"):
        st.warning(f"The LLM was not used for this explanation. Reason: "
                   f"{agent.LAST_LLM_ERROR or 'no valid response'}")

    if rep.errors:
        first = rep.errors[0]
        st.markdown(f"Category: **{agent.CATEGORY_LABELS.get(first.category, first.category)}**"
                    f"  |  Severity: **{first.severity.capitalize()}**")

    c1, c2, c3 = st.columns(3)
    c1.metric("Validation", rep.validation_status)
    c2.metric("Confidence", "n/a" if rep.confidence is None else f"{rep.confidence:.2f}")
    c3.metric("Retries used", rep.retries_used)
    if rep.confidence is not None:
        st.progress(min(max(rep.confidence, 0.0), 1.0), text="Confidence, computed from evidence")

    if rep.clarification_question:
        st.info(rep.clarification_question)

    if rep.errors:
        st.subheader("Detected errors")
        st.dataframe(
            [{"Category": agent.CATEGORY_LABELS.get(e.category, e.category), "Location": e.location,
              "Severity": e.severity, "Method": e.detection_method,
              "Description": e.description, "Suggestion": e.suggestion} for e in rep.errors],
            hide_index=True,
        )

    if rep.explanation:
        st.subheader("Explanation")
        st.markdown(rep.explanation)
        if rep.explanation_source == "llm":
            st.caption(f"Written by the LLM ({agent.MODEL_BY_TASK['explainer']}).")
        else:
            st.caption("Built-in template. No LLM response was used.")

    if rep.corrections:
        st.subheader("Suggested correction")
        for c in rep.corrections:
            st.code(c.sql, language="sql")
            st.caption(f"Source: {c.source}. {c.rationale}")

    if rep.validation:
        st.subheader("Validation checks")
        st.dataframe(
            [{"Check": v.check, "Passed": "not run" if v.passed is None else v.passed, "Detail": v.detail}
             for v in rep.validation],
            hide_index=True,
        )

    if rep.corrections:
        if rep.approved:
            st.success("Correction approved and recorded in the audit log.")
        else:
            st.warning("Corrections are never applied automatically. Review them, then approve.")
            if st.button("Approve correction", key="approve"):
                st.session_state.report = agent.approve_correction(rep)
                st.rerun()

    with st.expander("Confidence breakdown"):
        st.json(rep.confidence_breakdown or {})
    with st.expander("Raw report (JSON)"):
        st.code(rep.model_dump_json(indent=2), language="json")


# ---------- Sidebar ----------
with st.sidebar:
    st.header("Settings")
    llm_on = bool(os.getenv("OPENAI_API_KEY"))
    st.write("LLM:", "enabled" if llm_on else "off (rules only)")
    st.write("Explainer:", f"`{agent.MODEL_BY_TASK['explainer']}`")
    st.write("Fixer:", f"`{agent.MODEL_BY_TASK['fixer']}`")
    st.write("Database:", f"`{agent.DEMO_ENGINE.dialect.name}`")
    st.caption("Execution uses the demo database: customers, orders, employees.")
    if st.button("Test LLM connection"):
        ok, message = agent.test_llm_connection()
        (st.success if ok else st.error)(message)
    st.caption("After changing .env, stop Streamlit and start it again.")

# ---------- Input ----------
st.title("SQL Error Detection & Correction")
st.caption("Parse, check the schema, run read-only, classify, explain, fix, and verify.")

with st.container(border=True):
    st.selectbox("Load an example", ["Choose an example"] + list(EXAMPLES),
                 key="example_choice", on_change=load_example)
    left, right = st.columns([3, 2])
    with left:
        st.text_area("SQL query", key="sql", height=110)
        st.text_input("Database error message (optional)", key="dbmsg",
                      placeholder='for example: column "salary" must appear in the GROUP BY clause')
    with right:
        st.text_input("Expected behavior (optional)", key="behavior",
                      placeholder="for example: customers living in Cairo")
        st.text_area("Expected rows (optional, JSON)", key="expected", height=110,
                     placeholder='[["Ahmed"], ["Sara"]]')
    with st.expander("Schema (DDL)"):
        st.text_area("Schema", key="ddl", height=220, label_visibility="collapsed")
    analyze_clicked = st.button("Analyze", type="primary")

if analyze_clicked:
    try:
        expected = parse_expected(st.session_state.expected)
    except (ValueError, json.JSONDecodeError) as e:
        st.error(f"Expected rows are not valid: {e}")
        st.stop()
    with st.spinner("Running the agent..."):
        st.session_state.report = agent.analyze(
            st.session_state.sql,
            schema_ddl=st.session_state.ddl,
            expected_rows=expected,
            expected_behavior=st.session_state.behavior or None,
            db_error_message=st.session_state.dbmsg or None,
        )

# ---------- Results ----------
st.divider()
if st.session_state.report is None:
    st.info("Pick an example or write a query, then press Analyze.")
else:
    render_report(st.session_state.report)

with st.expander("Audit log (latest entries)"):
    if os.path.exists(agent.AUDIT_LOG):
        lines = open(agent.AUDIT_LOG, encoding="utf-8").read().splitlines()[-10:]
        st.code("\n".join(lines), language="json")
    else:
        st.write("No entries yet.")
