import re

import sqlglot
from sqlglot import exp

# The real PostgreSQL SQLSTATE codes we accept for each error type.
EXPECTED = {
    "syntax_error": {"42601"},
    "invalid_column": {"42703"},
    "invalid_table": {"42P01"},
    "wrong_join": {"42601", "42702", "42883", "42P01"},
    "missing_group_by": {"42803"},
}

SYNTAX_RULES = [
    ("misspelled SELECT", r"^SELECT\b", "SELEC"),
    ("misspelled FROM", r"\bFROM\b", "FORM"),
    ("misspelled WHERE", r"\bWHERE\b", "WHER"),
    ("missing BY after GROUP", r"\bGROUP BY\b", "GROUP"),
    ("missing BY after ORDER", r"\bORDER BY\b", "ORDER"),
    ("trailing comma before FROM", r"\s+FROM\b", ", FROM"),
    ("missing closing parenthesis", r"\)(?!.*\))", ""),
    ("unterminated string", r"'(?!.*')", ""),
    ("duplicated SELECT", r"^SELECT\b", "SELECT SELECT"),
    ("missing table after FROM", r'\bFROM\s+"[^"]+"(?:\s+AS\s+\w+)?', "FROM"),
]

NUMERIC_TYPES = {"integer", "bigint", "smallint", "numeric", "double precision", "real"}
TEXT_TYPES = {"text", "character varying", "character"}


def type_category(data_type):
    if data_type in NUMERIC_TYPES:
        return "numeric"
    if data_type in TEXT_TYPES:
        return "text"
    if data_type.startswith("date") or data_type.startswith("timestamp"):
        return "date"
    return "other"


def load_catalog(conn):
    """{schema: {table: {column: type_category}}} for all loaded databases."""
    cur = conn.cursor()
    cur.execute("SELECT table_schema, table_name, column_name, data_type "
                "FROM information_schema.columns "
                "WHERE table_schema NOT IN ('pg_catalog', 'information_schema', 'public')")
    catalog = {}
    for schema, table, col, dtype in cur.fetchall():
        catalog.setdefault(schema, {}).setdefault(table, {})[col] = type_category(dtype)
    conn.rollback()
    return catalog


def make_wrong_name(old, rng, unknown):
    kind = rng.choice(["typo", "suffix", "unknown"])
    if kind == "typo" and len(old) >= 3:
        i = rng.randrange(len(old))
        return old[:i] + old[i + 1:], "typo"
    if kind == "suffix":
        return old + "_x", "suffix"
    return unknown, "unknown"


def syntax_variants(sql, rng, k):
    options = []
    for detail, pattern, repl in SYNTAX_RULES:
        new = re.sub(pattern, repl, sql, count=1, flags=re.I | re.S)
        if new != sql:
            options.append((new, detail))
    rng.shuffle(options)
    return options[:k]


def column_variants(tree, rng, k):
    def usable(t):
        return [c for c in t.find_all(exp.Column) if isinstance(c.this, exp.Identifier)]

    count = len(usable(tree))
    out, seen = [], set()
    if count == 0:
        return out
    for _ in range(k * 3):
        if len(out) >= k:
            break
        t = tree.copy()
        col = usable(t)[rng.randrange(count)]
        old = col.this.name
        new, kind = make_wrong_name(old, rng, "unknown_column")
        col.this.set("this", new)
        sql = t.sql(dialect="postgres")
        if sql not in seen:
            seen.add(sql)
            out.append((sql, f"column {old} -> {new} ({kind})"))
    return out


def table_variants(tree, rng, k):
    def usable(t):
        return [x for x in t.find_all(exp.Table) if isinstance(x.this, exp.Identifier)]

    count = len(usable(tree))
    out, seen = [], set()
    if count == 0:
        return out
    for _ in range(k * 3):
        if len(out) >= k:
            break
        t = tree.copy()
        tbl = usable(t)[rng.randrange(count)]
        old = tbl.this.name
        new, kind = make_wrong_name(old, rng, "unknown_table")
        tbl.this.set("this", new)
        sql = t.sql(dialect="postgres")
        if sql not in seen:
            seen.add(sql)
            out.append((sql, f"table {old} -> {new} ({kind})"))
    return out


def join_equalities(join):
    on = join.args.get("on")
    if on is None:
        return []
    return [e for e in on.find_all(exp.EQ)
            if isinstance(e.this, exp.Column) and isinstance(e.expression, exp.Column)]


def apply_join(t, cand, rng, catalog, schema):
    kind, i = cand[0], cand[1]
    join = list(t.find_all(exp.Join))[i]
    if kind == "missing_on":
        if join.args.get("on") is None:
            return None
        join.set("on", None)
        return "removed the ON condition"
    eq = join_equalities(join)[cand[2]]
    col, other = (eq.this, eq.expression) if cand[3] == 0 else (eq.expression, eq.this)
    if kind == "ambiguous":
        if not col.table:
            return None
        col.set("table", None)
        return f"join column {col.name} left without table qualifier"
    if kind == "wrong_alias":
        qualifier = col.args.get("table")
        if not isinstance(qualifier, exp.Identifier):
            return None
        qualifier.set("this", "t9")
        return "join column points to a table alias that does not exist"
    if kind == "type_mismatch":
        names = {x.alias_or_name: x.name for x in t.find_all(exp.Table)}
        columns = catalog.get(schema, {}).get(names.get(col.table), {})
        other_type = catalog.get(schema, {}).get(names.get(other.table), {}).get(other.name)
        options = [c for c, cat in columns.items() if other_type and cat != other_type]
        if not options or not isinstance(col.this, exp.Identifier):
            return None
        new = rng.choice(options)
        old = col.name
        col.this.set("this", new)
        return f"join column {old} replaced by {new} (different data type)"
    return None


def join_variants(tree, rng, k, catalog, schema):
    joins = list(tree.find_all(exp.Join))
    candidates = []
    for i, join in enumerate(joins):
        candidates.append(("missing_on", i))
        for j, _ in enumerate(join_equalities(join)):
            for side in (0, 1):
                for kind in ("ambiguous", "wrong_alias", "type_mismatch"):
                    candidates.append((kind, i, j, side))
    rng.shuffle(candidates)
    out, seen = [], set()
    for cand in candidates:
        if len(out) >= k:
            break
        t = tree.copy()
        detail = apply_join(t, cand, rng, catalog, schema)
        if detail is None:
            continue
        sql = t.sql(dialect="postgres")
        if sql not in seen:
            seen.add(sql)
            out.append((sql, detail))
    return out


def group_variants(tree, rng, k, catalog, schema):
    if not isinstance(tree, exp.Select) or not tree.args.get("group"):
        return []
    group_size = len(tree.args["group"].expressions)
    candidates = ["drop_group", "add_plain_column", "add_plain_column"]
    if group_size > 1:
        candidates.append("drop_one_group_column")
    rng.shuffle(candidates)
    out, seen = [], set()
    for kind in candidates:
        if len(out) >= k:
            break
        t = tree.copy()
        if kind == "drop_group":
            t.set("group", None)
            detail = "removed the GROUP BY clause"
        elif kind == "drop_one_group_column":
            items = list(t.args["group"].expressions)
            del items[rng.randrange(len(items))]
            t.args["group"].set("expressions", items)
            detail = "removed one column from GROUP BY"
        else:
            tbl = t.find(exp.Table)
            columns = catalog.get(schema, {}).get(tbl.name, {}) if tbl else {}
            if not columns:
                continue
            name = rng.choice(sorted(columns))
            t.append("expressions", exp.column(name, table=tbl.alias_or_name, quoted=True))
            detail = f"added column {name} that is not in GROUP BY"
        sql = t.sql(dialect="postgres")
        if sql not in seen:
            seen.add(sql)
            out.append((sql, detail))
    return out


def generate(pg_sql, rng, per_type, catalog, schema):
    """Returns a list of (error_type, bad_sql, detail) for one valid query."""
    results = [("syntax_error", s, d) for s, d in syntax_variants(pg_sql, rng, per_type)]
    try:
        tree = sqlglot.parse_one(pg_sql, read="postgres")
    except Exception:
        return results
    results += [("invalid_column", s, d) for s, d in column_variants(tree, rng, per_type)]
    results += [("invalid_table", s, d) for s, d in table_variants(tree, rng, per_type)]
    results += [("wrong_join", s, d)
                for s, d in join_variants(tree, rng, per_type, catalog, schema)]
    results += [("missing_group_by", s, d)
                for s, d in group_variants(tree, rng, per_type, catalog, schema)]
    return results