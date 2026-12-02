import hashlib
import re

import sqlglot
from sqlglot import exp


def mask_sql(sql):
    sql = re.sub(r"'(?:[^']|'')*'", "'?'", sql)
    sql = re.sub(r"\b\d+(\.\d+)?\b", "?", sql)
    return sql


def fingerprint(sql):
    try:
        parsed_sql = sqlglot.parse_one(sql, read="postgres")
        parsed_sql = parsed_sql.transform(
            lambda node: exp.Placeholder()
            if isinstance(node, exp.Literal) else node
        )
        sql_text = parsed_sql.sql(dialect="postgres")
        parsed = True
    except Exception:
        sql_text = " ".join(mask_sql(sql).lower().split())
        parsed = False

    return hashlib.sha256(sql_text.encode()).hexdigest()[:16], parsed