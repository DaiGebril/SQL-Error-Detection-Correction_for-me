import psycopg2

PG = dict(host="localhost", port=5432, user="postgres",
          password="postgres", dbname="spiderman")


class Sandbox:
    """Runs one SQL query safely: read-only, with a timeout, always rolled back."""

    def __init__(self, timeout_ms=5000):
        self.timeout_ms = timeout_ms
        self.conn = psycopg2.connect(**PG)
        self.conn.set_client_encoding("UTF8")
        self.conn.set_session(readonly=True, autocommit=False)

    def run(self, schema, sql):
        quoted_schema = '"' + schema.replace('"', '""') + '"'
        cur = self.conn.cursor()
        try:
            cur.execute("SELECT set_config('statement_timeout', %s, true)",
                        (str(self.timeout_ms),))
            cur.execute("SELECT set_config('search_path', %s, true)",
                        (quoted_schema,))
            cur.execute(sql)
            rows = cur.fetchmany(5) if cur.description else []
            return {"ok": True, "sqlstate": "00000", "message": "",
                    "rows_sample": len(rows)}
        except psycopg2.Error as e:
            msg = (e.diag.message_primary or str(e)).strip()
            return {"ok": False, "sqlstate": e.pgcode or "", "message": msg,
                    "rows_sample": 0}
        finally:
            self.conn.rollback()
            cur.close()

    def close(self):
        self.conn.close()


if __name__ == "__main__":
    sb = Sandbox()
    tests = [
        ("good query", 'SELECT COUNT(*) FROM "Faculty"'),
        ("wrong column", 'SELECT "nope" FROM "Faculty"'),
        ("wrong table", 'SELECT * FROM "NoSuchTable"'),
        ("syntax error", 'SELEC * FROM "Faculty"'),
        ("write attempt", 'DELETE FROM "Faculty"'),
        ("slow query", "SELECT pg_sleep(10)"),
    ]
    for label, q in tests:
        r = sb.run("activity_1", q)
        print(f"{label:14} ok={str(r['ok']):5} sqlstate={r['sqlstate']}  {r['message']}")
    sb.close()