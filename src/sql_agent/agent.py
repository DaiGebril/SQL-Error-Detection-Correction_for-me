
"""SQL error detection and correction agent (core).

Main entry point: analyze(sql, schema_ddl=..., expected_rows=..., expected_behavior=...)
"""

import os
import re
import json
import uuid
from pathlib import Path
import difflib
from datetime import datetime, timezone
from typing import Any, Literal, Optional, TypedDict

from .events.publish import publish as publish_event
from .rules.rule_engine import detect_error_type
from pydantic import BaseModel, Field
import sqlglot
from sqlglot import exp
from sqlglot.optimizer.scope import Scope, traverse_scope
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool
from langgraph.graph import StateGraph, END
from dotenv import load_dotenv

load_dotenv()

DIALECT = "postgres"
MAX_RETRIES = 2
PROJECT_ROOT = Path(__file__).resolve().parents[2]
AUDIT_LOG = str(PROJECT_ROOT / "data" / "logs" / "audit_log.jsonl")
DESTRUCTIVE = re.compile(
    r"^\s*(DROP|DELETE|UPDATE|INSERT|ALTER|TRUNCATE|GRANT|CREATE)\b",
    re.IGNORECASE,
)


ErrorCategory = Literal[
    "SYNTAX_ERROR", "INVALID_TABLE", "INVALID_COLUMN", "JOIN_ERROR",
    "GROUP_BY_ERROR", "DATA_TYPE_ERROR", "CONSTRAINT_VIOLATION",
    "LOGICAL_SUSPECTED", "EXECUTION_ERROR",
]


CATEGORY_LABELS = {
    "SYNTAX_ERROR": "Syntax",
    "INVALID_TABLE": "Table",
    "INVALID_COLUMN": "Column",
    "JOIN_ERROR": "JOIN",
    "GROUP_BY_ERROR": "Aggregation",
    "DATA_TYPE_ERROR": "Data Type",
    "CONSTRAINT_VIOLATION": "Constraint",
    "LOGICAL_SUSPECTED": "Logical",
    "EXECUTION_ERROR": "Runtime",
}


class DetectedError(BaseModel):
    category: ErrorCategory
    location: Optional[str] = None
    description: str
    severity: Literal["low", "medium", "high"]
    detection_method: Literal[
        "sqlglot_parser",
        "schema_inspector",
        "ast_rules",
        "db_execution",
        "db_error_message",
        "expected_result",
        "rule_engine",
        "codebert",
    ]
    suggestion: Optional[str] = None
    model_confidence: Optional[float] = None


class Correction(BaseModel):
    sql: str
    rationale: str
    source: Literal["deterministic", "llm"]


class ValidationResult(BaseModel):
    check: Literal["parse", "schema", "execution", "expected_result"]
    passed: Optional[bool]
    detail: str


class FinalReport(BaseModel):
    request_id: str
    original_sql: str
    status: Literal[
        "rejected", "no_errors_detected", "needs_clarification",
        "fixed_verified", "fixed_unverified", "unresolved"
    ]
    errors: list[DetectedError] = Field(default_factory=list)
    explanation: Optional[str] = None
    corrections: list[Correction] = Field(default_factory=list)
    validation: list[ValidationResult] = Field(default_factory=list)
    validation_status: Literal[
        "not_run", "verified", "unverified", "failed"
    ] = "not_run"
    confidence: Optional[float] = None
    confidence_breakdown: dict[str, float] = Field(default_factory=dict)
    clarification_question: Optional[str] = None
    db_error_message: Optional[str] = None
    explanation_source: Optional[str] = None
    retries_used: int = 0
    approval_required: bool = False
    approved: bool = False
    summary: str


class GraphState(TypedDict, total=False):
    request_id: str
    original_sql: str
    dialect: str
    schema_ddl: Optional[str]
    expected_rows: Optional[list]
    expected_behavior: Optional[str]
    db_error_message: Optional[str]
    db_engine: Any
    status: str
    rejection_reason: Optional[str]
    parsed: dict
    schema: dict
    primary_keys: dict
    issues: list
    errors: list
    db_result: Optional[dict]
    explanation: str
    explanation_source: str
    corrections: list
    validation: list
    validation_status: str
    retry_count: int
    clarification_question: Optional[str]
    fix_exhausted: bool
    final_report: FinalReport


def _token_join_flags(sql, dialect):
    """Return [(start, explicit_cross)] for every JOIN keyword in the SQL text.

    SQLGlot stores a bare "JOIN t" (no ON) as kind=CROSS, exactly like an
    explicit "CROSS JOIN t", so the tokens are the only way to tell them apart.
    """
    try:
        tokens = sqlglot.Dialect.get_or_raise(dialect).tokenize(sql)
    except Exception:
        return None
    flags = []
    for i, tok in enumerate(tokens):
        if tok.token_type.name == "JOIN":
            prev = tokens[i - 1].token_type.name if i else ""
            flags.append((tok.start, prev == "CROSS"))
    return flags


def _node_start(node):
    starts = [
        n.meta["start"] for n in node.walk()
        if isinstance(getattr(n, "meta", None), dict) and "start" in n.meta
    ]
    return min(starts) if starts else None


def _join_is_explicit_cross(join, join_flags, sql):
    pos = _node_start(join.this)
    if join_flags is None or pos is None:
        return bool(re.search(r"\bCROSS\s+JOIN\b", sql, re.IGNORECASE))
    before = [explicit for start, explicit in join_flags if start < pos]
    return bool(before) and before[-1]


def _select_scopes(tree):
    """Every SELECT in the query (root, subqueries, CTEs, derived tables) as a scope."""
    try:
        scopes = list(traverse_scope(tree))
    except Exception:
        return []
    return [s for s in scopes if isinstance(s.expression, exp.Select)]


def _owned_by(node, select):
    """True when the node belongs to this SELECT and not to a nested subquery."""
    return node.find_ancestor(exp.Select) is select


def _in_aggregate(node, select):
    anc = node.find_ancestor(exp.AggFunc, exp.Select)
    return isinstance(anc, exp.AggFunc) and _owned_by(anc, select)


def _is_linked(alias, select):
    """True when a WHERE or ON condition of this SELECT ties `alias` to another table.

    Used for comma joins ("FROM a, b"): without such a condition every row of
    one table pairs with every row of the other (cartesian product).
    """
    conditions = [select.args.get("where")] + [
        j.args.get("on") for j in select.args.get("joins") or []
    ]
    for cond in conditions:
        if cond is None:
            continue
        for pred in cond.find_all(exp.Predicate):
            if not _owned_by(pred, select):
                continue
            cols = [c for c in pred.find_all(exp.Column) if _owned_by(c, select)]
            qualifiers = {c.table for c in cols}
            if "" in qualifiers and len(cols) > 1:
                return True  # unqualified columns: cannot tell, assume linked
            if alias in qualifiers and len(qualifiers) > 1:
                return True
    return False


def parse_sql(sql, dialect=DIALECT):
    r = {
        "ok": False, "error": None, "statement": None,
        "tables": [], "joins": [], "clauses": [], "tree": None,
        "scope_errors": [],
    }
    try:
        tree = sqlglot.parse_one(sql, read=dialect)
    except Exception as e:
        r["error"] = str(e).splitlines()[0]
        return r

    r["ok"] = True
    r["tree"] = tree
    r["statement"] = type(tree).__name__

    scopes = _select_scopes(tree)
    tables = set()
    for scope in scopes:
        for _, (_, source) in scope.selected_sources.items():
            if isinstance(source, exp.Table) and not source.args.get("db"):
                tables.add(source.name)
    r["tables"] = sorted(tables)

    join_flags = _token_join_flags(sql, dialect)
    for scope in scopes:
        # In PostgreSQL a comma binds weaker than JOIN: in "a, b JOIN c ON ..."
        # the ON condition can only see b and c. Track the visible group.
        # SQLGlot >= 28 names the key "from_", older versions "from".
        from_ = scope.expression.args.get("from_") or scope.expression.args.get("from")
        group = {from_.this.alias_or_name} if from_ is not None else set()
        earlier = set()
        for j in scope.expression.args.get("joins") or []:
            alias = j.this.alias_or_name
            is_comma = not (
                j.args.get("kind") or j.args.get("side")
                or j.args.get("on") is not None or j.args.get("using")
                or j.args.get("method")
            )
            if is_comma:
                earlier |= group
                group = {alias}
            else:
                group.add(alias)
                on = j.args.get("on")
                hidden = sorted({
                    c.table for c in (on.find_all(exp.Column) if on is not None else [])
                    if c.table in earlier and c.table not in group
                })
                if hidden:
                    r["scope_errors"].append(
                        f"The ON condition of the JOIN with '{alias}' uses "
                        f"{', '.join(repr(h) for h in hidden)}, which is listed before a comma "
                        "and is not visible there. Write the comma as JOIN ... ON."
                    )

        for j in scope.expression.args.get("joins") or []:
            kind = str(j.args.get("kind") or "").upper()
            method = str(j.args.get("method") or "").upper()
            has_condition = bool(
                j.args.get("on") is not None
                or j.args.get("using")
                or method == "NATURAL"
            )
            if kind == "CROSS":
                needs_condition = not _join_is_explicit_cross(j, join_flags, sql)
            elif kind or j.args.get("side"):
                needs_condition = True
            else:
                # Comma join ("FROM a, b"): valid when WHERE links the tables.
                needs_condition = not _is_linked(
                    j.this.alias_or_name, scope.expression
                )
            r["joins"].append({
                "table": (
                    j.this.name if isinstance(j.this, exp.Table)
                    else j.this.alias_or_name
                ),
                "has_on": has_condition or not needs_condition,
                "kind": kind,
                "in_root": scope.is_root,
            })

    for key in ["from", "joins", "where", "group", "having", "order", "limit"]:
        if tree.args.get(key) or tree.args.get(key + "_"):
            r["clauses"].append(key.upper())

    return r


def _group_issues(scope, schema, primary_keys):
    """Columns selected next to an aggregate but neither grouped nor aggregated."""
    sel = scope.expression
    group = sel.args.get("group")
    if group is not None and any(
        group.args.get(k) for k in ("rollup", "cube", "grouping_sets")
    ):
        return []

    aggregates = [
        a for a in sel.find_all(exp.AggFunc)
        if _owned_by(a, sel)
        and not isinstance(a.find_ancestor(exp.Window, exp.Select), exp.Window)
    ]
    if not aggregates and group is None:
        return []

    selects = sel.selects
    alias_map = {p.alias: p.this for p in selects if isinstance(p, exp.Alias)}
    grouped_sql = set()
    grouped_cols = set()
    for g in (group.expressions if group is not None else []):
        target = g
        if isinstance(g, exp.Literal) and not g.is_string and str(g.this).isdigit():
            idx = int(g.this) - 1
            if 0 <= idx < len(selects):
                target = selects[idx].unalias()
        elif isinstance(g, exp.Column) and not g.table and g.name in alias_map:
            target = alias_map[g.name]
        grouped_sql.add(target.sql(dialect=DIALECT).lower())
        if isinstance(target, exp.Column):
            grouped_cols.add(target.name)

    # Real tables in this scope: alias -> table name
    local_tables = {
        alias: source.name
        for alias, (_, source) in scope.selected_sources.items()
        if isinstance(source, exp.Table)
    }
    local_names = set(scope.selected_sources)

    # PostgreSQL: grouping by a table's primary key makes all its columns valid.
    covered = {
        alias for alias, table in local_tables.items()
        if primary_keys.get(table)
        and set(primary_keys[table]) <= grouped_cols
    }

    def is_covered(col):
        if col.table:
            return col.table in covered
        return any(
            col.name in schema.get(local_tables[a], []) for a in covered
        )

    def is_local(col):
        if col.table:
            return col.table in local_names
        for _, (_, source) in scope.selected_sources.items():
            cols = _source_columns(source, schema)
            if cols is None or col.name in cols:
                return True
        # Not found here: in a subquery it is an outer (correlated) reference.
        return scope.is_root

    missing, seen = [], set()
    for p in selects:
        e = p.unalias()
        if isinstance(e, exp.Star) or e.sql(dialect=DIALECT).lower() in grouped_sql:
            continue
        for c in e.find_all(exp.Column):
            if isinstance(c.this, exp.Star) or not _owned_by(c, sel):
                continue
            if _in_aggregate(c, sel) or c.name in grouped_cols:
                continue
            if is_covered(c) or not is_local(c):
                continue
            key = c.sql(dialect=DIALECT)
            if key not in seen:
                seen.add(key)
                missing.append(key)
    return missing


def ast_rules(p, schema=None, primary_keys=None):
    """Structural rules that SQLGlot parses fine but are logically dangerous.

    Every SELECT (root, subqueries, CTEs) is checked on its own.
    """
    schema = schema or {}
    primary_keys = primary_keys or {}
    errs = []
    for j in p["joins"]:
        if not j["has_on"]:
            errs.append(DetectedError(
                category="JOIN_ERROR",
                location=j["table"],
                severity="high",
                detection_method="ast_rules",
                description=(
                    f"JOIN with '{j['table']}' has no ON condition, "
                    "so every row pairs with every row (cartesian product)."
                ),
            ))

    for message in p.get("scope_errors", []):
        errs.append(DetectedError(
            category="JOIN_ERROR",
            severity="high",
            detection_method="ast_rules",
            description=message,
        ))

    p["group_fix_safe"] = True
    tree = p.get("tree")
    for scope in _select_scopes(tree) if tree is not None else []:
        for col in _group_issues(scope, schema, primary_keys):
            if not scope.is_root:
                p["group_fix_safe"] = False
            errs.append(DetectedError(
                category="GROUP_BY_ERROR",
                location=col,
                severity="high",
                detection_method="ast_rules",
                description=(
                    f"Column '{col}' is selected next to an aggregate "
                    "function but is not in GROUP BY."
                ),
            ))
    return errs


def mask_literals(sql, dialect=DIALECT):
    """Used before writing logs: string and number values are hidden."""
    try:
        tree = sqlglot.parse_one(sql, read=dialect)
    except Exception:
        return "<UNPARSEABLE>"

    def fn(node):
        if isinstance(node, exp.Literal):
            return exp.Var(
                this="'<STR>'" if node.is_string else "<NUM>"
            )
        return node

    return tree.transform(fn).sql(dialect=dialect)


def apply_renames(sql, table_map, col_map, dialect=DIALECT):
    tree = sqlglot.parse_one(sql, read=dialect)

    def fn(node):
        if isinstance(node, exp.Table) and node.name in table_map:
            node.set("this", exp.to_identifier(table_map[node.name]))
        if isinstance(node, exp.Column) and node.name in col_map:
            node.set("this", exp.to_identifier(col_map[node.name]))
        return node

    return tree.transform(fn).sql(dialect=dialect)


SCHEMA_DDL = """
CREATE TABLE customers (
    id INT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(255),
    city VARCHAR(50)
);

CREATE TABLE orders (
    id INT PRIMARY KEY,
    customer_id INT REFERENCES customers(id),
    total_amount NUMERIC(10, 2),
    order_date DATE,
    status VARCHAR(20)
);

CREATE TABLE employees (
    id INT PRIMARY KEY,
    name VARCHAR(100),
    salary NUMERIC(10, 2),
    department_id INT
);
"""


def build_schema(ddl, dialect=DIALECT):
    schema = {}
    for stmt in sqlglot.parse(ddl, read=dialect):
        if isinstance(stmt, exp.Create):
            target = (
                stmt.this.this
                if isinstance(stmt.this, exp.Schema)
                else stmt.this
            )
            schema[target.name] = [
                cd.name for cd in stmt.find_all(exp.ColumnDef)
            ]
    return schema


def suggest(name, candidates):
    match = difflib.get_close_matches(
        name, list(candidates), n=1, cutoff=0.6
    )
    return match[0] if match else None


def build_primary_keys(ddl, dialect=DIALECT):
    """{table: [primary key columns]} from CREATE TABLE statements."""
    keys = {}
    try:
        statements = sqlglot.parse(ddl, read=dialect)
    except Exception:
        return keys
    for stmt in statements:
        if not isinstance(stmt, exp.Create) or not isinstance(stmt.this, exp.Schema):
            continue
        table = stmt.this.this.name
        cols = [
            cd.name for cd in stmt.find_all(exp.ColumnDef)
            if any(isinstance(c.kind, exp.PrimaryKeyColumnConstraint)
                   for c in cd.args.get("constraints") or [])
        ]
        for pk in stmt.find_all(exp.PrimaryKey):
            cols += [e.name for e in pk.expressions]
        if cols:
            keys[table] = cols
    return keys


def _source_columns(source, schema):
    """Column names a FROM source exposes, or None when unknown (SELECT *)."""
    if isinstance(source, exp.Table):
        return set(schema[source.name]) if source.name in schema else None
    if isinstance(source, Scope):
        expr = source.expression
        if isinstance(expr, exp.Select):
            if any(isinstance(s, exp.Star) or (
                isinstance(s, exp.Column) and isinstance(s.this, exp.Star)
            ) for s in expr.selects):
                return None
            return set(expr.named_selects)
        return None
    return None


def check_references(parsed, schema):
    issues = []
    tree = parsed.get("tree")
    if tree is None:
        return issues

    known_tables = set(schema)
    for t in parsed["tables"]:
        if t not in known_tables:
            issues.append({
                "category": "INVALID_TABLE",
                "name": t,
                "suggestion": suggest(t, known_tables),
            })

    seen = set()
    for scope in _select_scopes(tree):
        select_aliases = {
            p.alias for p in scope.expression.selects if isinstance(p, exp.Alias)
        }

        # This scope's sources, then the outer scopes' (correlated subqueries).
        chain, s = [], scope
        while s is not None:
            chain.append(s)
            s = s.parent if not s.is_cte else None

        for col in scope.columns:
            if isinstance(col.this, exp.Star) or not col.name:
                continue
            if not _owned_by(col, scope.expression):
                continue  # belongs to a nested subquery: checked in its own scope
            if not col.table and col.name in select_aliases:
                continue

            if col.table:
                source = None
                for sc in chain:
                    if col.table in sc.selected_sources:
                        source = sc.selected_sources[col.table][1]
                        break
                if source is None:
                    continue
                candidates = _source_columns(source, schema)
                name = f"{col.table}.{col.name}"
            else:
                candidates, unknown = set(), False
                for sc in chain:
                    for _, (_, source) in sc.selected_sources.items():
                        cols = _source_columns(source, schema)
                        if cols is None:
                            unknown = True
                        else:
                            candidates |= cols
                if unknown:
                    continue
                name = col.name

            if not candidates:
                continue
            if col.name not in candidates and name not in seen:
                seen.add(name)
                issues.append({
                    "category": "INVALID_COLUMN",
                    "name": name,
                    "suggestion": suggest(col.name, candidates),
                })

    return issues


def execute_readonly(sql, engine, max_rows=100):
    database = engine.dialect.name

    try:
        tree = sqlglot.parse_one(sql, read=DIALECT)
        if not isinstance(tree, (exp.Select, exp.Union)):
            return {
                "ok": False,
                "error": "Only SELECT queries can be executed.",
                "sqlstate": None,
                "database": database,
            }
    except Exception as e:
        return {
            "ok": False,
            "error": str(e).splitlines()[0],
            "sqlstate": None,
            "database": database,
        }

    try:
        with engine.connect() as conn:
            if database == "sqlite":
                conn.execute(text("PRAGMA query_only = ON"))
            else:
                conn.execute(text("SET TRANSACTION READ ONLY"))
                conn.execute(text("SET LOCAL statement_timeout = '3s'"))

            result = conn.execute(text(sql))
            cols = list(result.keys())
            rows = [tuple(r) for r in result.fetchmany(max_rows)]
            conn.rollback()

        return {
            "ok": True,
            "columns": cols,
            "rows": rows,
            "database": database,
            "sqlstate": None,
        }

    except Exception as e:
        original_error = getattr(e, "orig", e)
        sqlstate = (
            getattr(original_error, "sqlstate", None)
            or getattr(original_error, "pgcode", None)
        )
        diagnostic = getattr(original_error, "diag", None)
        primary_message = getattr(diagnostic, "message_primary", None)
        error_message = (
            primary_message or str(original_error).splitlines()[0]
        )

        return {
            "ok": False,
            "error": error_message,
            "sqlstate": sqlstate,
            "database": database,
        }


def same_rows(actual, expected):
    def norm(rows):
        return sorted((tuple(r) for r in rows), key=repr)
    return norm(actual) == norm(expected)


def make_demo_engine():
    url = os.getenv("DB_URL")
    if url:
        return create_engine(url)

    engine = create_engine(
        "sqlite://",
        poolclass=StaticPool,
        connect_args={"check_same_thread": False},
    )

    with engine.begin() as conn:
        for stmt in SCHEMA_DDL.split(";"):
            if stmt.strip():
                conn.execute(text(stmt))

        conn.execute(text(
            "INSERT INTO customers VALUES "
            "(1,'Ahmed','ahmed@x.com','Cairo'), "
            "(2,'Sara','sara@x.com','Cairo'), "
            "(3,'Omar','omar@x.com','Giza'), "
            "(4,'Mona','mona@x.com','Alexandria')"
        ))
        conn.execute(text(
            "INSERT INTO orders VALUES "
            "(1,1,250.0,'2026-01-05','paid'), "
            "(2,1,90.0,'2026-02-11','paid'), "
            "(3,2,430.0,'2026-03-02','pending'), "
            "(4,3,120.0,'2026-03-09','paid')"
        ))
        conn.execute(text(
            "INSERT INTO employees VALUES "
            "(1,'Ahmed',9000,10), "
            "(2,'Sara',12000,10), "
            "(3,'Omar',7000,20)"
        ))

    return engine


DEMO_ENGINE = make_demo_engine()


# Groq configuration for the Explainer and SQL Fixer.
MODEL_BY_TASK = {
    "explainer": os.getenv(
        "EXPLAINER_MODEL", "llama-3.3-70b-versatile"
    ),
    "fixer": os.getenv(
        "FIXER_MODEL", "llama-3.3-70b-versatile"
    ),
}

LAST_LLM_ERROR = None


def llm_json(task, system, user):
    """Call Groq and return parsed JSON.

    Returns None if the API key is missing, the call fails,
    or the response is not valid JSON.
    The failure reason is stored in LAST_LLM_ERROR.
    """
    global LAST_LLM_ERROR

    api_key = os.getenv("GROQ_API_KEY")
    if not api_key:
        LAST_LLM_ERROR = "GROQ_API_KEY is not configured in .env"
        return None

    try:
        from langchain_groq import ChatGroq

        llm = ChatGroq(
            model=MODEL_BY_TASK.get(
                task, "llama-3.3-70b-versatile"
            ),
            temperature=0,
            timeout=30,
            max_retries=2,
            model_kwargs={
                "response_format": {"type": "json_object"}
            },
        )

        msg = llm.invoke([
            ("system", system),
            ("user", user),
        ])

        data = json.loads(msg.content)

        if not isinstance(data, dict):
            raise ValueError("The LLM response must be a JSON object.")

        LAST_LLM_ERROR = None
        return data

    except Exception as e:
        LAST_LLM_ERROR = (
            f"{type(e).__name__}: {str(e)[:300]}"
        )
        return None


LLM_FN = llm_json


def test_llm_connection():
    """Test the Groq API key and the configured model."""
    if not os.getenv("GROQ_API_KEY"):
        return False, "GROQ_API_KEY is not set in .env"

    reply = llm_json(
        "explainer",
        "Return only JSON with key ok.",
        'Return {"ok": true}',
    )

    if reply is None:
        return False, LAST_LLM_ERROR or "No valid JSON was returned"

    return True, (
        f"Connected to Groq model: {MODEL_BY_TASK['explainer']}"
    )


EXPLAIN_SYSTEM = (
    "You explain SQL errors to beginners. Return only JSON with key explanation. "
    "Cover what is wrong, where, why it happened, which SQL rule was violated, and what to do. "
    "Only explain the errors listed. Do not invent new ones."
)

FIX_SYSTEM = (
    "You correct SQL queries. Return only JSON with keys sql and rationale. "
    "Preserve the original intent. Use only tables and columns that exist in the schema. "
    "Never produce destructive statements. Read previous failures and avoid repeating them."
)


def input_check(state):
    sql = (state.get("original_sql") or "").strip()

    if not sql:
        return {
            "status": "rejected",
            "rejection_reason": "The query is empty.",
            "original_sql": "",
        }

    if DESTRUCTIVE.match(sql):
        return {
            "status": "rejected",
            "rejection_reason": (
                "Destructive statements are not analyzed or executed."
            ),
            "original_sql": sql,
        }

    return {"status": "accepted", "original_sql": sql}


def understand(state):
    p = parse_sql(state["original_sql"], state["dialect"])
    errors = []

    if not p["ok"]:
        errors.append(DetectedError(
            category="SYNTAX_ERROR",
            description=p["error"],
            severity="high",
            detection_method="sqlglot_parser",
        ))

    return {"parsed": p, "errors": errors}


def inspect_schema(state):
    ddl = state.get("schema_ddl")
    schema = build_schema(ddl, state["dialect"]) if ddl else {}
    primary_keys = build_primary_keys(ddl, state["dialect"]) if ddl else {}

    if not ddl or not state["parsed"]["ok"]:
        return {"schema": schema, "primary_keys": primary_keys, "issues": []}

    return {
        "schema": schema,
        "primary_keys": primary_keys,
        "issues": check_references(state["parsed"], schema),
    }


def detect(state):
    errors = list(state.get("errors", []))

    for issue in state.get("issues", []):
        hint = (
            f" Did you mean '{issue['suggestion']}'?"
            if issue["suggestion"] else ""
        )
        errors.append(DetectedError(
            category=issue["category"],
            location=issue["name"],
            description=f"'{issue['name']}' does not exist.{hint}",
            severity="high",
            detection_method="schema_inspector",
            suggestion=issue["suggestion"],
        ))

    parsed = dict(state["parsed"])
    if parsed["ok"]:
        errors.extend(ast_rules(
            parsed, state.get("schema"), state.get("primary_keys")
        ))

    return {"errors": errors, "parsed": parsed}


def execute(state):
    if (
        state.get("errors")
        or not state["parsed"]["ok"]
        or state.get("db_engine") is None
    ):
        return {"db_result": None}

    return {
        "db_result": execute_readonly(
            state["original_sql"], state["db_engine"]
        )
    }


def classify_db_error(msg, method="db_execution"):
    m = msg.lower()

    if "no such table" in m or (
        "relation" in m and "does not exist" in m
    ):
        cat = "INVALID_TABLE"
    elif "no such column" in m or (
        "column" in m and "does not exist" in m
    ):
        cat = "INVALID_COLUMN"
    elif any(x in m for x in [
        "constraint", "unique", "duplicate", "not null",
        "foreign key", "violates",
    ]):
        cat = "CONSTRAINT_VIOLATION"
    elif "group by" in m:
        cat = "GROUP_BY_ERROR"
    elif any(x in m for x in [
        "type", "cannot cast", "operator does not exist",
        "invalid input syntax",
    ]):
        cat = "DATA_TYPE_ERROR"
    elif "syntax error" in m:
        cat = "SYNTAX_ERROR"
    else:
        cat = "EXECUTION_ERROR"

    return DetectedError(
        category=cat,
        description=msg,
        severity="high",
        detection_method=method,
    )


_CODEBERT_CLASSIFIER = None
_CODEBERT_LOAD_ATTEMPTED = False


def predict_with_codebert(sql, error_message):
    """Load CodeBERT once and use it for PostgreSQL errors when needed."""
    global _CODEBERT_CLASSIFIER, _CODEBERT_LOAD_ATTEMPTED

    if not _CODEBERT_LOAD_ATTEMPTED:
        _CODEBERT_LOAD_ATTEMPTED = True

        try:
            from .ml.predict import CodeBERTClassifier
            _CODEBERT_CLASSIFIER = CodeBERTClassifier()
        except Exception:
            _CODEBERT_CLASSIFIER = None

    if _CODEBERT_CLASSIFIER is None:
        return None

    try:
        return _CODEBERT_CLASSIFIER.predict(sql, error_message)
    except Exception:
        return None


# SQLSTATE codes that mean a value has the wrong type.
DATA_TYPE_SQLSTATES = {
    "42804",  # datatype_mismatch
    "42846",  # cannot_coerce
    "22P02",  # invalid_text_representation, e.g. integer = 'abc'
    "22007",  # invalid_datetime_format
    "22008",  # datetime_field_overflow
    "22003",  # numeric_value_out_of_range
}
TYPED_FUNCTIONS = {
    "sum", "avg", "min", "max", "count", "round", "abs", "lower", "upper",
    "length", "substring", "date_part", "extract", "to_char", "coalesce",
}

# CodeBERT was trained on five classes only, and its test score comes from the
# error message (see docs/reports/ml_evaluation.md). It is therefore used only when
# there is no SQLSTATE, and only when it is confident.
CODEBERT_MIN_CONFIDENCE = float(os.getenv("CODEBERT_MIN_CONFIDENCE", "0.9"))


def is_data_type_error(sqlstate, message):
    code = (sqlstate or "").strip()
    text_ = (message or "").lower()
    if code in DATA_TYPE_SQLSTATES:
        return True
    if "operator does not exist" in text_ or "invalid input syntax for type" in text_:
        return True
    m = re.search(r"function (\w+)\(", text_)
    return bool(
        m and "does not exist" in text_ and m.group(1) in TYPED_FUNCTIONS
    )


def classify_postgres_error(sql, message, sqlstate=None):
    """Classify PostgreSQL errors: data-type codes, the SQLSTATE rule engine,
    then CodeBERT (only without a SQLSTATE), then the regex fallback."""

    if is_data_type_error(sqlstate, message):
        return DetectedError(
            category="DATA_TYPE_ERROR",
            description=message,
            severity="high",
            detection_method="rule_engine",
        )

    label_to_category = {
        "syntax_error": "SYNTAX_ERROR",
        "invalid_table": "INVALID_TABLE",
        "invalid_column": "INVALID_COLUMN",
        "wrong_join": "JOIN_ERROR",
        "missing_group_by": "GROUP_BY_ERROR",
    }

    rule_label = detect_error_type(sqlstate, message)

    if rule_label in label_to_category:
        return DetectedError(
            category=label_to_category[rule_label],
            description=message,
            severity="high",
            detection_method="rule_engine",
        )

    prediction = None
    if not sqlstate:
        prediction = predict_with_codebert(sql, message)

    if prediction and prediction.get("confidence", 0) >= CODEBERT_MIN_CONFIDENCE:
        return DetectedError(
            category=prediction["error_category"],
            description=message,
            severity="high",
            detection_method="codebert",
            model_confidence=prediction["confidence"],
        )

    return classify_db_error(message)


def enrich_db_error(err, msg, schema):
    if err.category not in ("INVALID_COLUMN", "INVALID_TABLE") or not schema:
        return err

    if err.category == "INVALID_TABLE":
        m = re.search(
            r'(?:relation|table)[:\s]+"?(\w+)"?',
            msg,
            re.IGNORECASE,
        )
        candidates = set(schema)
    else:
        m = re.search(
            r'column[:\s]+"?(?:\w+\.)?(\w+)"?',
            msg,
            re.IGNORECASE,
        )
        candidates = {
            c for cols in schema.values() for c in cols
        }

    if m:
        err.location = m.group(1)
        err.suggestion = suggest(m.group(1), candidates)

    return err


def classify(state):
    errors = list(state.get("errors", []))
    msg = state.get("db_error_message")
    r = state.get("db_result")
    engine = state.get("db_engine")

    engine_dialect = getattr(
        getattr(engine, "dialect", None),
        "name",
        None,
    )

    database = (r or {}).get("database") or engine_dialect

    if msg and not errors:
        if database == "postgresql":
            err = classify_postgres_error(
                sql=state["original_sql"],
                message=msg,
            )
        else:
            err = classify_db_error(
                msg, method="db_error_message"
            )

        errors.append(
            enrich_db_error(err, msg, state.get("schema") or {})
        )

    if not errors and r:
        if not r["ok"]:
            if database == "postgresql":
                err = classify_postgres_error(
                    sql=state["original_sql"],
                    message=r["error"],
                    sqlstate=r.get("sqlstate"),
                )
            else:
                err = classify_db_error(
                    r["error"], method="db_execution"
                )

            errors.append(
                enrich_db_error(
                    err, r["error"], state.get("schema") or {}
                )
            )

        elif state.get("expected_rows") is not None:
            if not same_rows(r["rows"], state["expected_rows"]):
                errors.append(DetectedError(
                    category="LOGICAL_SUSPECTED",
                    severity="medium",
                    detection_method="expected_result",
                    description=(
                        "The query runs but its rows differ "
                        "from the expected result."
                    ),
                ))

        elif len(r["rows"]) == 0:
            errors.append(DetectedError(
                category="LOGICAL_SUSPECTED",
                severity="low",
                detection_method="db_execution",
                description=(
                    "The query returned 0 rows. It may be intended, "
                    "or a filter may be wrong."
                ),
            ))

    return {"errors": errors}


def ask_clarify(state):
    q = (
        "The query returned no rows. Is that what you expected? "
        "If not, tell me which rows should appear, or give a small "
        "sample of the expected output."
    )
    return {"clarification_question": q}


def fallback_explanation(e):
    hint = (
        f" Did you mean '{e.suggestion}'?"
        if e.suggestion else ""
    )

    msgs = {
        "SYNTAX_ERROR": (
            "The SQL text is not valid. Check punctuation, keywords, "
            "and that every clause is complete."
        ),
        "INVALID_TABLE": (
            f"The table '{e.location}' is not in the schema.{hint}"
        ),
        "INVALID_COLUMN": (
            f"The column '{e.location}' does not exist "
            f"in the tables used by the query.{hint}"
        ),
        "JOIN_ERROR": (
            "A JOIN has no ON condition, so each row pairs with "
            "every row of the other table."
        ),
        "GROUP_BY_ERROR": (
            "A column is selected next to an aggregate but is "
            "not listed in GROUP BY."
        ),
        "LOGICAL_SUSPECTED": (
            f"The result may not match the intent. {e.description}"
        ),
    }

    return msgs.get(
        e.category,
        f"The database reported: {e.description}",
    )


def explain(state):
    errors = state["errors"]

    fallback = "\n".join(
        f"- {e.category}: {fallback_explanation(e)}"
        for e in errors
    )

    payload = json.dumps({
        "dialect": state["dialect"],
        "sql": state["original_sql"],
        "errors": [e.model_dump() for e in errors],
    }, ensure_ascii=False)

    result = LLM_FN(
        "explainer", EXPLAIN_SYSTEM, payload
    )

    if isinstance(result, dict) and result.get("explanation"):
        return {
            "explanation": result["explanation"],
            "explanation_source": "llm",
        }

    return {
        "explanation": fallback,
        "explanation_source": "template",
    }


RENAME_CATS = {"INVALID_TABLE", "INVALID_COLUMN"}


def add_to_group_by(sql, cols, dialect=DIALECT):
    tree = sqlglot.parse_one(sql, read=dialect)
    group = tree.args.get("group")

    if group is None:
        tree.set(
            "group",
            exp.Group(expressions=[exp.to_column(c) for c in cols]),
        )
    else:
        for c in cols:
            group.append("expressions", exp.to_column(c))

    return tree.sql(dialect=dialect)


def fix(state):
    retry = state.get("retry_count", 0)
    errors = state.get("errors", [])
    corrections = []

    renamable = bool(errors) and all(
        e.category in RENAME_CATS and e.suggestion
        for e in errors
    )
    group_only = bool(errors) and all(
        e.category == "GROUP_BY_ERROR"
        for e in errors
    ) and state["parsed"].get("group_fix_safe", True)

    if retry == 0 and group_only:
        new_sql = add_to_group_by(
            state["original_sql"],
            [e.location for e in errors],
            state["dialect"],
        )

        corrections.append(Correction(
            sql=new_sql,
            source="deterministic",
            rationale=(
                "Added the non-aggregated columns to GROUP BY. "
                "Alternative: wrap them in an aggregate such as SUM or MAX."
            ),
        ))

    elif retry == 0 and renamable:
        table_map = {
            e.location: e.suggestion
            for e in errors
            if e.category == "INVALID_TABLE"
        }
        col_map = {
            e.location.split(".")[-1]: e.suggestion
            for e in errors
            if e.category == "INVALID_COLUMN"
        }

        new_sql = apply_renames(
            state["original_sql"],
            table_map,
            col_map,
            state["dialect"],
        )

        corrections.append(Correction(
            sql=new_sql,
            source="deterministic",
            rationale=(
                "Replaced misspelled names with the closest "
                "real names in the schema."
            ),
        ))

    else:
        failures = [
            v.detail
            for v in state.get("validation", [])
            if v.passed is False
        ]

        payload = json.dumps({
            "dialect": state["dialect"],
            "schema": state.get("schema_ddl"),
            "sql": state["original_sql"],
            "expected_behavior": state.get("expected_behavior"),
            "errors": [e.model_dump() for e in errors],
            "previous_sql": (
                state["corrections"][-1].sql
                if state.get("corrections") else None
            ),
            "previous_failures": failures,
        }, ensure_ascii=False)

        result = LLM_FN(
            "fixer", FIX_SYSTEM, payload
        )

        if isinstance(result, dict) and result.get("sql"):
            corrections.append(Correction(
                sql=result["sql"],
                source="llm",
                rationale=result.get(
                    "rationale", "LLM correction"
                ),
            ))

    if not corrections and retry > 0:
        # No new attempt (for example the LLM is off): keep the last failed
        # correction in the report and stop retrying.
        return {
            "corrections": list(state.get("corrections") or []),
            "fix_exhausted": True,
        }

    return {"corrections": corrections, "fix_exhausted": False}


def same_or_none(x):
    return x


def verify(state):
    if not state.get("corrections"):
        return {
            "validation": [],
            "validation_status": "unverified",
        }

    sql = state["corrections"][-1].sql
    checks = []
    p = parse_sql(sql, state["dialect"])

    if not p["ok"]:
        checks.append(ValidationResult(
            check="parse",
            passed=False,
            detail=p["error"],
        ))
    else:
        static = ast_rules(
            p, state.get("schema"), state.get("primary_keys")
        )

        checks.append(ValidationResult(
            check="parse",
            passed=not static,
            detail=(
                "Parsed with no structural problems."
                if not static
                else "; ".join(e.description for e in static)
            ),
        ))

        issues = check_references(p, state["schema"])

        checks.append(ValidationResult(
            check="schema",
            passed=not issues,
            detail=(
                "All tables and columns exist."
                if not issues
                else "; ".join(
                    f"'{i['name']}' not found" for i in issues
                )
            ),
        ))

    static_ok = all(c.passed for c in checks)
    engine = state.get("db_engine")

    if engine is None:
        checks.append(ValidationResult(
            check="execution",
            passed=None,
            detail=(
                "No database connection, so execution was not run."
            ),
        ))
    elif not static_ok:
        checks.append(ValidationResult(
            check="execution",
            passed=None,
            detail="Skipped because static checks failed.",
        ))
    else:
        r = execute_readonly(sql, engine)

        checks.append(ValidationResult(
            check="execution",
            passed=r["ok"],
            detail=(
                "Executed read-only without errors."
                if r["ok"] else r["error"]
            ),
        ))

        if r["ok"] and state.get("expected_rows") is not None:
            match = same_rows(
                r["rows"], state["expected_rows"]
            )

            checks.append(ValidationResult(
                check="expected_result",
                passed=match,
                detail=(
                    "Rows match the expected result."
                    if match
                    else "Rows differ from the expected result."
                ),
            ))

    failed = any(c.passed is False for c in checks)
    unverified = any(c.passed is None for c in checks)

    vstatus = (
        "failed" if failed
        else ("unverified" if unverified else "verified")
    )

    retry = state.get("retry_count", 0) + (
        1 if failed else 0
    )

    return {
        "validation": checks,
        "validation_status": vstatus,
        "retry_count": retry,
    }


WEIGHTS = {
    "parse": 0.2,
    "schema": 0.2,
    "execution": 0.3,
    "expected_result": 0.3,
}


def compute_confidence(validation, expected_given):
    breakdown = {
        c.check: WEIGHTS[c.check]
        for c in validation if c.passed
    }

    score = round(sum(breakdown.values()), 2)

    if not expected_given:
        score = min(score, 0.7)

    return score, breakdown


def write_audit(event):
    os.makedirs(os.path.dirname(AUDIT_LOG), exist_ok=True)

    with open(AUDIT_LOG, "a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


def report(state):
    errors = state.get("errors", [])
    corrections = state.get("corrections", [])
    vstatus = state.get("validation_status", "not_run")
    validation = state.get("validation", [])
    expected_given = state.get("expected_rows") is not None

    if state.get("status") == "rejected":
        status, summary = (
            "rejected", state["rejection_reason"]
        )
    elif state.get("clarification_question"):
        status, summary = (
            "needs_clarification",
            "The intended result is unclear. Please answer the question.",
        )
    elif not errors:
        status = "no_errors_detected"
        summary = (
            "No errors found by parsing, schema, structure rules, "
            "or read-only execution."
            + (
                "" if expected_given
                else " Logical correctness was not checked: "
                     "no expected result was given."
            )
        )
    elif vstatus == "verified":
        status, summary = (
            "fixed_verified",
            "A correction was found and passed every available check.",
        )
    elif corrections and vstatus in ("unverified", "not_run"):
        status, summary = (
            "fixed_unverified",
            "A correction was proposed but could not be fully verified.",
        )
    else:
        status, summary = (
            "unresolved",
            "No verified correction was found. Review the explanation and errors.",
        )

    confidence, breakdown = (
        compute_confidence(validation, expected_given)
        if status == "fixed_verified"
        else (None, {})
    )

    final = FinalReport(
        request_id=state["request_id"],
        original_sql=state.get("original_sql", ""),
        status=status,
        errors=errors,
        explanation=state.get("explanation"),
        corrections=corrections,
        validation=validation,
        validation_status=vstatus,
        confidence=confidence,
        confidence_breakdown=breakdown,
        clarification_question=state.get("clarification_question"),
        db_error_message=state.get("db_error_message"),
        explanation_source=state.get("explanation_source"),
        retries_used=state.get("retry_count", 0),
        approval_required=(
            bool(corrections)
            and status in ("fixed_verified", "fixed_unverified")
        ),
        summary=summary,
    )

    write_audit({
        "ts": datetime.now(timezone.utc).isoformat(),
        "event": "analysis",
        "request_id": final.request_id,
        "sql_masked": mask_literals(final.original_sql),
        "status": final.status,
        "categories": [e.category for e in errors],
        "validation_status": vstatus,
        "retries_used": final.retries_used,
        "corrections_masked": [
            mask_literals(c.sql) for c in corrections
        ],
    })

    return {"final_report": final}


def route_after_input(state):
    return (
        "report"
        if state["status"] == "rejected"
        else "understand"
    )


def route_after_classify(state):
    errs = state.get("errors", [])

    if not errs:
        return "report"

    has_logical = any(
        e.category == "LOGICAL_SUSPECTED" for e in errs
    )

    if (
        has_logical
        and state.get("expected_rows") is None
        and not state.get("expected_behavior")
    ):
        return "ask_clarify"

    return "explain"


def route_after_fix(state):
    return "report" if state.get("fix_exhausted") else "verify"


def route_after_verify(state):
    if (
        state.get("validation_status") == "failed"
        and state.get("retry_count", 0) <= MAX_RETRIES
    ):
        return "fix"

    return "report"


builder = StateGraph(GraphState)

for name, fn in [
    ("input_check", input_check),
    ("understand", understand),
    ("inspect_schema", inspect_schema),
    ("detect", detect),
    ("execute", execute),
    ("classify", classify),
    ("ask_clarify", ask_clarify),
    ("explain", explain),
    ("fix", fix),
    ("verify", verify),
    ("report", report),
]:
    builder.add_node(name, fn)


builder.set_entry_point("input_check")

builder.add_conditional_edges(
    "input_check",
    route_after_input,
    {"report": "report", "understand": "understand"},
)

builder.add_edge("understand", "inspect_schema")
builder.add_edge("inspect_schema", "detect")
builder.add_edge("detect", "execute")
builder.add_edge("execute", "classify")

builder.add_conditional_edges(
    "classify",
    route_after_classify,
    {
        "report": "report",
        "ask_clarify": "ask_clarify",
        "explain": "explain",
    },
)

builder.add_edge("ask_clarify", "report")
builder.add_edge("explain", "fix")
builder.add_conditional_edges(
    "fix",
    route_after_fix,
    {"verify": "verify", "report": "report"},
)

builder.add_conditional_edges(
    "verify",
    route_after_verify,
    {"fix": "fix", "report": "report"},
)

builder.add_edge("report", END)

graph = builder.compile()


def analyze(
    sql,
    schema_ddl=SCHEMA_DDL,
    expected_rows=None,
    expected_behavior=None,
    db_error_message=None,
    db_engine=None,
    user_id=None,
    session_id=None,
    database="demo",
):
    """Analyze one query. With AGENT_PUBLISH_EVENTS=1 the result is also sent to Kafka."""
    state = graph.invoke({
        "request_id": str(uuid.uuid4()),
        "original_sql": sql,
        "dialect": DIALECT,
        "schema_ddl": schema_ddl,
        "expected_rows": expected_rows,
        "expected_behavior": expected_behavior,
        "db_error_message": db_error_message,
        "db_engine": (
            db_engine if db_engine is not None
            else DEMO_ENGINE
        ),
    })

    final = state["final_report"]
    publish_event(
        final, "query_analyzed",
        user_id=user_id, session_id=session_id, database=database,
    )
    return final


def approve_correction(report_obj, user_id=None, session_id=None, database="demo"):
    if not report_obj.corrections:
        raise ValueError("There is no correction to approve.")

    approved = report_obj.model_copy(
        update={"approved": True}
    )

    write_audit({
        "ts": datetime.now(timezone.utc).isoformat(),
        "event": "approval",
        "request_id": report_obj.request_id,
        "status": report_obj.status,
    })

    publish_event(
        approved, "feedback",
        user_id=user_id, session_id=session_id, database=database,
    )
    return approved
