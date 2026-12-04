"""Builds ml_training_dataset: features (tokens, keywords, error message, dialect) and the label.

Owner: member 5

The label is the agent's error category (SYNTAX_ERROR, INVALID_TABLE, ...).
SQL and error messages are masked the same way as in Silver, so a model trained here
sees the same text it will see on pipeline data.

Sources:
- build_from_dataset(): the verified PostgreSQL error dataset (data/datasets/error_dataset_verified.csv)
- build_from_pairs():   mined error-to-fix pairs from the pipeline (Spark DataFrame)

Run:  python -m sql_agent.ml.features   -> data/datasets/ml_training_dataset.csv
"""
import re
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]
DATASET_PATH = PROJECT_ROOT / "data" / "datasets" / "error_dataset_verified.csv"
OUTPUT_PATH = PROJECT_ROOT / "data" / "datasets" / "ml_training_dataset.csv"

# Dataset labels -> agent categories
LABEL_TO_CATEGORY = {
    "syntax_error": "SYNTAX_ERROR",
    "invalid_table": "INVALID_TABLE",
    "invalid_column": "INVALID_COLUMN",
    "wrong_join": "JOIN_ERROR",
    "missing_group_by": "GROUP_BY_ERROR",
}

SQL_KEYWORDS = ("select", "from", "where", "join", "on", "group by", "having", "order by",
                "limit", "union", "distinct", "count", "sum", "avg", "min", "max", "as", "in",
                "exists", "like", "between", "case")

COLUMNS = ["sample_id", "database", "sql_dialect", "sql_masked", "error_message_masked",
           "keyword_profile", "label"]


def mask_sql(sql):
    """Same masking as Silver: string and number values become '?'."""
    sql = re.sub(r"'(?:[^']|'')*'", "'?'", sql or "")
    return re.sub(r"\b\d+(\.\d+)?\b", "?", sql)


def mask_message(message):
    message = re.sub(r"'(?:[^']|'')*'", "'?'", message or "")
    return re.sub(r'(for type \w+(?: \w+)?: )"[^"]*"', r'\1"?"', message)


def keyword_profile(sql):
    """Space-separated keyword flags, e.g. 'kw_select kw_from kw_join'.

    Also flags common structural slips: a JOIN without ON, aggregate without GROUP BY.
    """
    low = " ".join((sql or "").lower().split())
    flags = [f"kw_{k.replace(' ', '_')}" for k in SQL_KEYWORDS if re.search(rf"\b{k}\b", low)]
    if " join " in low and " on " not in low and " using" not in low:
        flags.append("join_without_on")
    if re.search(r"\b(count|sum|avg|min|max)\s*\(", low) and "group by" not in low:
        flags.append("aggregate_without_group_by")
    if low.count("(") != low.count(")"):
        flags.append("unbalanced_parentheses")
    if low.count("'") % 2:
        flags.append("unbalanced_quotes")
    return " ".join(flags)


def category_from_sqlstate(sqlstate, message=None):
    """Category for pipeline events, from the real SQLSTATE (same rules as the agent)."""
    from sql_agent.rules.rule_engine import detect_error_type, is_data_type_error

    code = (sqlstate or "").strip()
    if is_data_type_error(code, message):
        return "DATA_TYPE_ERROR"
    if code.startswith("23"):
        return "CONSTRAINT_VIOLATION"
    return LABEL_TO_CATEGORY.get(detect_error_type(code, message), "EXECUTION_ERROR")


def build_from_dataset(path=DATASET_PATH):
    import pandas as pd

    df = pd.read_csv(path, usecols=["sample_id", "database", "bad_sql", "error_message", "error_type"])
    out = pd.DataFrame({
        "sample_id": df["sample_id"],
        "database": df["database"],
        "sql_dialect": "postgres",
        "sql_masked": df["bad_sql"].map(mask_sql),
        "error_message_masked": df["error_message"].fillna("").map(mask_message),
        "keyword_profile": df["bad_sql"].map(keyword_profile),
        "label": df["error_type"].map(LABEL_TO_CATEGORY),
    })
    return out.dropna(subset=["label"]).reset_index(drop=True)[COLUMNS]


def build_from_pairs(pairs_df):
    """Spark: mined pairs -> the same columns (label from the real SQLSTATE)."""
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    to_label = F.udf(category_from_sqlstate, T.StringType())
    to_profile = F.udf(keyword_profile, T.StringType())
    return pairs_df.select(
        F.col("error_event_id").alias("sample_id"),
        "database",
        F.lit("postgres").alias("sql_dialect"),
        F.col("error_sql_masked").alias("sql_masked"),
        F.coalesce("error_message_masked", F.lit("")).alias("error_message_masked"),
        to_profile("error_sql_masked").alias("keyword_profile"),
        to_label("sqlstate", "error_message_masked").alias("label"),
    )


def main():
    df = build_from_dataset()
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(OUTPUT_PATH, index=False)
    print(f"Saved {len(df)} rows to {OUTPUT_PATH}")
    print(df["label"].value_counts().to_string())


if __name__ == "__main__":
    main()
