"""Builds DATA_CARD.md, README.md and requirements.txt from the real dataset files."""
import os
from datetime import date

import pandas as pd

from rule_engine import detect_error_type

VERIFIED = "error_dataset_verified.csv"
REPRO_CHECK = (2000, 2000)  # (errors that repeated, bad queries re-run) from step8_verify.py

TYPE_NOTES = {
    "syntax_error": "misspelled keyword, missing parenthesis, unterminated string, ...",
    "invalid_column": "a column name is replaced by a name that does not exist",
    "invalid_table": "a table name is replaced by a name that does not exist",
    "wrong_join": "ON condition removed, ambiguous or mistyped join column, wrong alias",
    "missing_group_by": "GROUP BY removed, or a plain column added that is not grouped",
}


def md_table(headers, rows):
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(headers)) + "|"]
    lines += ["| " + " | ".join(str(x) for x in r) + " |" for r in rows]
    return "\n".join(lines)


def postgres_version():
    try:
        import psycopg2
        conn = psycopg2.connect(host="localhost", port=5432, user="postgres",
                                password="postgres", dbname="spiderman")
        cur = conn.cursor()
        cur.execute("SHOW server_version")
        version = cur.fetchone()[0]
        conn.close()
        return version
    except Exception:
        return "not detected (could not connect when this file was generated)"


df = pd.read_csv(VERIFIED)
total = len(df)
counts = df["error_type"].value_counts()
types = list(counts.index)
splits = pd.crosstab(df["error_type"], df["split"])
codes = pd.crosstab(df["error_type"], df["sqlstate"])
n_databases = df["database"].nunique()
n_source = df[["schema", "fixed_sql"]].drop_duplicates().shape[0]
ratio = counts.max() / counts.min()
predicted = [detect_error_type(s, m) for s, m in zip(df["sqlstate"], df["error_message"])]
df["predicted"] = predicted
rule_all = (df["predicted"] == df["error_type"]).mean()
test_df = df[df["split"] == "test"]
rule_test = (test_df["predicted"] == test_df["error_type"]).mean()
all_fixes_ok = bool(df["fix_verified"].all()) if "fix_verified" in df.columns else None
pg_version = postgres_version()
today = date.today().isoformat()

failures_text = "The file source_failures.csv was not found."
if os.path.exists("source_failures.csv"):
    sf = pd.read_csv("source_failures.csv")
    by_code = sf["sqlstate"].value_counts()
    failures_text = (f"{len(sf)} source queries did not run on PostgreSQL and were left out "
                     f"(SQLSTATE counts: " +
                     ", ".join(f"{c}: {n}" for c, n in by_code.items()) + "). "
                     "They are listed with their real error messages in source_failures.csv.")

type_rows = [(t, f"{counts[t]:,}", f"{counts[t] / total:.1%}", TYPE_NOTES.get(t, "")) for t in types]
split_rows = [(t, f"{splits.loc[t].get('train', 0):,}", f"{splits.loc[t].get('test', 0):,}") for t in types]
code_rows = []
for t in types:
    parts = [f"{c}: {codes.loc[t, c]:,}" for c in codes.columns if codes.loc[t, c] > 0]
    code_rows.append((t, ", ".join(parts)))

fix_line = ("every sample in this file has fix_verified = True" if all_fixes_ok
            else "fix_verified column not found")

data_card = f"""# Data Card: SQL Error Dataset (PostgreSQL)

Generated on {today} by step9_make_docs.py. All numbers below are computed from `{VERIFIED}`.

## 1. Summary

A dataset of **{total:,} SQL queries that fail on PostgreSQL**, each paired with the query that fixes it.
Every error is a real PostgreSQL error: the broken query was executed in a sandbox and the
real SQLSTATE code and error message were recorded.

Each sample has: the broken query, the fixed (valid) query, the error type, the SQLSTATE,
the error message, the database name, and the natural-language question the query answers.

## 2. Source and license

- **Source data:** the SpiderMan dataset by Cloudera (a plain-text version of Spider 1.0),
  https://github.com/cloudera/spiderman. We used all 157 databases and the train/test query files
  (4,663 train and 682 test queries, written for MySQL).
- **License:** the SpiderMan dataset is CC BY-SA 4.0. This derived dataset is therefore also
  released under **CC BY-SA 4.0** (attribution and share-alike). Please credit Cloudera SpiderMan
  and the original Spider authors.
- WikiSQL was **not** used.

## 3. How it was created

1. **Load databases:** the 157 Spider databases were converted from MySQL to PostgreSQL with SQLGlot
   and loaded, one PostgreSQL schema per database (PostgreSQL {pg_version}).
   Names were converted to lower case, because MySQL names are case-insensitive and PostgreSQL
   quoted names are not. When the CSV values did not fit the declared column types, the loader
   widened the column (INT to DOUBLE PRECISION, VARCHAR to TEXT), dropped NOT NULL, or normalised
   values such as 1.0 to 1.
2. **Valid queries:** the Spider queries were translated to PostgreSQL and executed in a sandbox.
   Only queries that run successfully were kept (duplicates removed).
3. **Mutation engine:** each valid query was broken in up to 5 ways (section 5).
4. **Execution:** every broken query was executed in the sandbox. A sample was kept only if
   PostgreSQL returned an error whose SQLSTATE matches the intended error type.
5. **Verification:** the fixed query of every sample was executed again and had to succeed.

The sandbox is read-only, has a 5 second statement timeout, and rolls back after every query.
The mutation engine uses a fixed random seed (42), so the dataset can be regenerated.

## 4. Columns

{md_table(["column", "meaning"], [
    ("sample_id", "unique id of the sample"),
    ("source_id", "id of the original Spider query (unique only inside one split)"),
    ("split", "train or test (the original Spider split, which separates databases)"),
    ("database", "original Spider database name"),
    ("schema", "PostgreSQL schema name (lower case) where the query runs"),
    ("question", "natural-language question the query answers (describes the intent, not the mistake)"),
    ("error_type", "syntax_error, invalid_column, invalid_table, wrong_join or missing_group_by"),
    ("sqlstate", "real PostgreSQL SQLSTATE code returned by the sandbox"),
    ("error_message", "real PostgreSQL error message"),
    ("bad_sql", "the broken query (PostgreSQL syntax)"),
    ("fixed_sql", "the original valid query (the correct fix)"),
    ("mutation_detail", "what was changed to break the query"),
    ("fix_verified", "True if the fixed query was executed successfully"),
])}

## 5. Error types

{md_table(["error type", "samples", "share", "how it is created"], type_rows)}

Real SQLSTATE codes per type:

{md_table(["error type", "SQLSTATE: count"], code_rows)}

Note: wrong_join can return 42P01, the same SQLSTATE as invalid_table. They are separated by the
error message ("missing FROM-clause entry" means a wrong join).

## 6. Statistics

- Samples: **{total:,}** from **{n_source:,}** distinct valid source queries and **{n_databases}** databases
  (about {total / n_source:.0f} samples per source query).
- Class balance: the largest class is **{ratio:.1f} times** bigger than the smallest one.

{md_table(["error type", "train", "test"], split_rows)}

The file `error_dataset_balanced.csv` (made by step6_report.py) keeps at most 5,000 samples per type.

## 7. Quality checks

- Rule-based detector (`rule_engine.py`): accuracy **{rule_all:.2%}** on all samples and
  **{rule_test:.2%}** on the test split. This only shows that the labels are consistent with the
  real PostgreSQL errors, because the labels come from the same SQLSTATE codes. It is not a hard benchmark.
- Verifier (`verifier.py`): {fix_line}. In a random re-run of {REPRO_CHECK[1]:,} broken queries,
  {REPRO_CHECK[0]:,} produced the same error type again.
- Unit tests: `test_mutations.py` and `test_event_simulator.py`.

## 8. Intended use

Training and evaluating models that detect, classify and fix SQL errors, and feeding the
streaming data pipeline of this project.

## 9. Limitations (please read)

- **Errors are synthetic.** They are made by rules, not written by real users, so the mix of
  mistakes is not the real-world mix.
- **Imbalanced classes** (section 6). Use the balanced file or class weights when training.
- **Many samples share one source query.** Do not split randomly by sample. Use the provided
  train/test split, which separates databases.
- **Only PostgreSQL and mostly small Spider databases.** Results may not transfer to other dialects or to large schemas.
- {failures_text}
- Some column types were widened when loading (section 3), so a few tables differ slightly from the original schema.
- The question describes what the query should do, not what is wrong with it.
"""

readme = f"""# SQL Error Data Sources and Sandbox (Member 1)

Builds a historical dataset of PostgreSQL SQL errors, a sandbox to run queries safely, an error
generator, a rule-based error detector with a verifier, and an event simulator.

## Deliverables

{md_table(["deliverable", "where"], [
    ("Historical dataset (50k+) with Data Card", f"{VERIFIED} ({total:,} samples) and DATA_CARD.md"),
    ("SQL Error Generator (mutation engine)", "mutations.py, step5_generate.py"),
    ("Event Simulator (10 to 1000 events/second)", "event_simulator.py"),
    ("Sandbox DB (read-only, timeout, rollback)", "sandbox.py and the loaded `spiderman` database"),
    ("Rule Engine and Verifier", "rule_engine.py, verifier.py"),
    ("Tests", "test_mutations.py, test_event_simulator.py"),
])}

## Requirements

- Python 3.10 or newer
- PostgreSQL (the scripts expect user `postgres`, password `postgres`, port 5432;
  change `PG` in `sandbox.py` and `step3_load_spider.py` if yours is different)
- Install the libraries:

        py -m pip install -r requirements.txt

## How to run (in this order)

1. Download SpiderMan from https://github.com/cloudera/spiderman and unzip it.
2. Load the 157 databases into PostgreSQL (database `spiderman`):

        py step3_load_spider.py "<path>\\dataset_mysql\\databases"

3. Check the sandbox (should print 6 results with SQLSTATE codes):

        py sandbox.py

4. Find the queries that run on PostgreSQL (writes valid_queries.csv and source_failures.csv):

        py step4_valid_queries.py "<path>\\dataset_mysql"

5. Generate the broken queries and run them in the sandbox (writes error_dataset.csv):

        py step5_generate.py 6

6. Class balance report (writes class_balance.csv and error_dataset_balanced.csv):

        py step6_report.py

7. Evaluate the rule engine:

        py step7_evaluate_rules.py

8. Verify fixes and error reproduction (writes {VERIFIED}):

        py step8_verify.py

9. Build the documents (this file, DATA_CARD.md and requirements.txt):

        py step9_make_docs.py

10. Event simulator (example: 100 events per second, 5000 events):

        py event_simulator.py --rate 100 --count 5000 --out events.jsonl

11. Run the tests:

        py -m pytest -q test_mutations.py test_event_simulator.py

## Results

{md_table(["error type", "samples"], [(t, f"{counts[t]:,}") for t in types])}

Total: {total:,} verified samples, {n_databases} databases.
Rule engine accuracy: {rule_all:.2%}. See DATA_CARD.md for details and limitations.

## Event format

Valid events are JSON lines with: event_id, user_id, session_id, timestamp (ISO 8601),
database, sql_text (plus event_type and source). `EVENT_SCHEMA` in event_simulator.py is the
JSON Schema and `validate_event()` checks one line. The simulator also produces broken events
on purpose (missing field, wrong type, bad timestamp, empty SQL, null id, truncated JSON,
oversized SQL), duplicates (same event_id) and late events (old timestamp).
"""

requirements = """sqlglot==30.35.0
psycopg2-binary==2.9.13
pandas>=2.0
pytest>=8.0
"""

for name, text in [("DATA_CARD.md", data_card), ("README.md", readme),
                   ("requirements.txt", requirements)]:
    with open(name, "w", encoding="utf-8") as f:
        f.write(text)
    print("Saved", name)