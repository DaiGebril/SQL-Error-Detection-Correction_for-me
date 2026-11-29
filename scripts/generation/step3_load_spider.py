import csv
import io
import os
import re
import sys

import psycopg2
import sqlglot
from sqlglot import exp

PG = dict(host="localhost", port=5432, user="postgres", password="postgres")
DB_NAME = "spiderman"

INT_WIDTH = re.compile(r"\b(TINYINT|SMALLINT|MEDIUMINT|BIGINT|INTEGER|INT)\s*\(\s*\d+\s*\)", re.I)
FLOAT_ARGS = re.compile(r"\b(FLOAT|REAL|DOUBLE PRECISION|DOUBLE)\s*\(\s*\d+\s*(?:,\s*\d+\s*)?\)", re.I)
INDEX_LINE = re.compile(r",\s*(?:UNIQUE\s+)?(?:INDEX|KEY)\s+`?\w+`?\s*\([^)]*\)", re.I)

INT_COLS = ("a.atttypid IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype) "
            "AND a.attnum NOT IN (SELECT unnest(c.conkey) FROM pg_constraint c "
            "WHERE c.conrelid = a.attrelid)")
NOTNULL_COLS = ("a.attnotnull AND a.attnum NOT IN (SELECT unnest(c.conkey) "
                "FROM pg_constraint c WHERE c.conrelid = a.attrelid AND c.contype = 'p')")
TEXT_COLS = "a.atttypid IN ('varchar'::regtype, 'bpchar'::regtype)"
INT_ANY = "a.atttypid IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype)"
FLOAT_INT = re.compile(r"-?\d+\.0+")


def ensure_database():
    conn = psycopg2.connect(dbname="postgres", **PG)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DB_NAME,))
    if cur.fetchone() is None:
        cur.execute(f'CREATE DATABASE "{DB_NAME}" ENCODING \'UTF8\' TEMPLATE template0')
        print("Created database", DB_NAME)
    conn.close()


def lower_identifiers(tree):
    # MySQL names are case-insensitive, PostgreSQL quoted names are not.
    for ident in tree.find_all(exp.Identifier):
        ident.set("this", ident.name.lower())
    return tree


def create_tables(cur, schema_path, folder_name):
    schema = folder_name.lower()
    text = open(schema_path, encoding="utf-8-sig").read()
    text = INDEX_LINE.sub("", text)
    statements = [s for s in sqlglot.parse(text, read="mysql") if s is not None]
    pending = []
    for s in statements:
        sql = lower_identifiers(s).sql(dialect="postgres")
        sql = INT_WIDTH.sub(r"\1", sql)
        sql = FLOAT_ARGS.sub(r"\1", sql)
        pending.append(sql)

    for name in {folder_name, schema}:
        cur.execute(f'DROP SCHEMA IF EXISTS "{name}" CASCADE')
    cur.execute(f'CREATE SCHEMA "{schema}"')

    # Some tables reference tables defined later, so retry failed ones.
    while pending:
        failed = []
        for stmt in pending:
            cur.execute("SAVEPOINT sp")
            try:
                cur.execute(stmt)
                cur.execute("RELEASE SAVEPOINT sp")
            except psycopg2.Error as e:
                cur.execute("ROLLBACK TO SAVEPOINT sp")
                failed.append((stmt, e))
        if len(failed) == len(pending):
            raise RuntimeError(str(failed[0][1]).strip().splitlines()[0])
        pending = [s for s, _ in failed]
    return schema


def find_columns(cur, schema, table, condition):
    cur.execute("SELECT a.attname FROM pg_attribute a "
                "WHERE a.attrelid = %s::regclass AND a.attnum > 0 "
                "AND NOT a.attisdropped AND " + condition,
                (f'"{schema}"."{table}"',))
    return [r[0] for r in cur.fetchall()]


def alter_columns(cur, schema, table, condition, action):
    for col in find_columns(cur, schema, table, condition):
        cur.execute(f'ALTER TABLE "{schema}"."{table}" ALTER COLUMN "{col}" {action}')


def cleaned_stream(path, int_idx):
    """Rewrites values like 1.0 as 1, but only in integer columns."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    with open(path, encoding="utf-8-sig", newline="") as f:
        for i, row in enumerate(csv.reader(f)):
            if i > 0:
                for j in int_idx:
                    if j < len(row) and FLOAT_INT.fullmatch(row[j]):
                        row[j] = row[j].split(".")[0]
            writer.writerow(row)
    out.seek(0)
    return out


def copy_table(cur, schema, table, header, path):
    target = f'"{schema}"."{table}"'
    cols = ", ".join('"' + c + '"' for c in header)
    null_mode = False
    intify = False
    repaired = set()
    while True:
        options = "FORMAT csv, HEADER true" + (", NULL 'NULL'" if null_mode else "")
        command = f"COPY {target} ({cols}) FROM STDIN WITH ({options})"
        cur.execute("SAVEPOINT cp")
        try:
            if intify:
                names = set(find_columns(cur, schema, table, INT_ANY))
                idx = {i for i, c in enumerate(header) if c in names}
                cur.copy_expert(command, cleaned_stream(path, idx))
            else:
                with open(path, encoding="utf-8-sig", newline="") as f:
                    cur.copy_expert(command, f)
            cur.execute("RELEASE SAVEPOINT cp")
            return
        except psycopg2.Error as e:
            cur.execute("ROLLBACK TO SAVEPOINT cp")
            msg = str(e)
            if "invalid input syntax" in msg and 'NULL"' in msg and not null_mode:
                null_mode = True
            elif (re.search(r'type (integer|bigint|smallint): "-?\d+\.0+"', msg)
                  and "intify" not in repaired):
                repaired.add("intify")
                intify = True
            elif "invalid input syntax" in msg and "ints" not in repaired:
                repaired.add("ints")
                alter_columns(cur, schema, table, INT_COLS, "TYPE DOUBLE PRECISION")
            elif "violates not-null" in msg and "notnull" not in repaired:
                repaired.add("notnull")
                alter_columns(cur, schema, table, NOTNULL_COLS, "DROP NOT NULL")
            elif "value too long" in msg and "text" not in repaired:
                repaired.add("text")
                alter_columns(cur, schema, table, TEXT_COLS, "TYPE TEXT")
            else:
                raise


def load_data(cur, data_dir, schema):
    cur.execute("SET LOCAL session_replication_role = replica")
    for fname in sorted(os.listdir(data_dir)):
        if not fname.lower().endswith(".csv"):
            continue
        table = fname[:-4].lower()
        path = os.path.join(data_dir, fname)
        with open(path, encoding="utf-8-sig", newline="") as f:
            header = [c.lower() for c in next(csv.reader(f))]
        copy_table(cur, schema, table, header, path)


def main():
    if len(sys.argv) < 2:
        print('Usage: py step3_load_spider.py "<path to databases folder>" [how_many | name1,name2]')
        return
    root = sys.argv[1]
    names = sorted(d for d in os.listdir(root)
                   if os.path.isdir(os.path.join(root, d)))
    arg = sys.argv[2] if len(sys.argv) > 2 else None
    if arg and not arg.isdigit():
        wanted = arg.split(",")
        names = [n for n in names if n in wanted]
    limit = int(arg) if arg and arg.isdigit() else len(names)

    ensure_database()
    conn = psycopg2.connect(dbname=DB_NAME, **PG)
    conn.set_client_encoding("UTF8")

    ok, bad = [], []
    for i, name in enumerate(names[:limit], 1):
        folder = os.path.join(root, name)
        try:
            with conn.cursor() as cur:
                schema = create_tables(cur, os.path.join(folder, "schema.sql"), name)
                load_data(cur, os.path.join(folder, "data"), schema)
            conn.commit()
            ok.append(name)
            print(f"[{i}] OK    {name}")
        except Exception as e:
            conn.rollback()
            reason = str(e).strip().splitlines()[0] if str(e).strip() else repr(e)
            bad.append((name, reason))
            print(f"[{i}] FAIL  {name}: {reason}")

    print(f"\nLoaded {len(ok)} databases, failed {len(bad)}")
    for name, reason in bad:
        print(" -", name, ":", reason)
    conn.close()


if __name__ == "__main__":
    main()