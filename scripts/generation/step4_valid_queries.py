import csv
import os
import sys

import sqlglot
from sqlglot import exp

from sql_agent.sandbox.db import Sandbox


def lower_identifiers(tree):
    # MySQL names are case-insensitive, PostgreSQL quoted names are not.
    for ident in tree.find_all(exp.Identifier):
        ident.set("this", ident.name.lower())
    return tree


def to_postgres(mysql_sql):
    tree = sqlglot.parse_one(mysql_sql, read="mysql")
    return lower_identifiers(tree).sql(dialect="postgres")


def read_split(root, split):
    path = os.path.join(root, f"{split}_queries.csv")
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def main():
    if len(sys.argv) < 2:
        print('Usage: py step4_valid_queries.py "<path to dataset_mysql>" [limit_per_split]')
        return
    root = sys.argv[1]
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else None

    sb = Sandbox()
    cur = sb.conn.cursor()
    cur.execute("SELECT schema_name FROM information_schema.schemata")
    loaded = {r[0] for r in cur.fetchall()}
    sb.conn.rollback()

    stats = {"total": 0, "db_not_loaded": 0, "duplicate": 0,
             "transpile_failed": 0, "run_failed": 0, "valid": 0}
    valid, failures, seen = [], [], set()

    for split in ("train", "test"):
        rows = read_split(root, split)
        if limit:
            rows = rows[:limit]
        for i, r in enumerate(rows, 1):
            stats["total"] += 1
            db = r["database"]
            schema = db.lower()
            if schema not in loaded:
                stats["db_not_loaded"] += 1
                continue
            try:
                pg_sql = to_postgres(r["sql"])
            except Exception as e:
                stats["transpile_failed"] += 1
                failures.append([r["id"], split, db, schema, r["sql"], "",
                                 "TRANSPILE", str(e)[:200]])
                continue
            key = (schema, pg_sql)
            if key in seen:
                stats["duplicate"] += 1
                continue
            seen.add(key)
            res = sb.run(schema, pg_sql)
            if res["ok"]:
                stats["valid"] += 1
                valid.append([r["id"], split, db, schema, r["question"],
                              r["sql"], pg_sql])
            else:
                stats["run_failed"] += 1
                failures.append([r["id"], split, db, schema, r["sql"], pg_sql,
                                 res["sqlstate"], res["message"]])
            if i % 500 == 0:
                print(f"  {split}: {i}/{len(rows)} done")
    sb.close()

    with open("valid_queries.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["id", "split", "database", "schema", "question",
                    "mysql_sql", "pg_sql"])
        w.writerows(valid)
    with open("source_failures.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["id", "split", "database", "schema", "mysql_sql",
                    "pg_sql", "sqlstate", "message"])
        w.writerows(failures)

    print("\nSummary")
    for k, v in stats.items():
        print(f"  {k}: {v}")
    print("Saved valid_queries.csv and source_failures.csv")


if __name__ == "__main__":
    main()