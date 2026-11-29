from sql_agent.rules.rule_engine import detect_error_type
from sql_agent.sandbox.db import Sandbox


class Verifier:
    """Re-runs queries in the sandbox to check that fixes work and errors repeat."""

    def __init__(self, sandbox=None):
        self.sb = sandbox or Sandbox()
        self.cache = {}

    def fix_works(self, schema, fixed_sql):
        key = (schema, fixed_sql)
        if key not in self.cache:
            self.cache[key] = self.sb.run(schema, fixed_sql)["ok"]
        return self.cache[key]

    def error_reproduces(self, schema, bad_sql, expected_type):
        res = self.sb.run(schema, bad_sql)
        if res["ok"]:
            return False
        return detect_error_type(res["sqlstate"], res["message"]) == expected_type

    def close(self):
        self.sb.close()