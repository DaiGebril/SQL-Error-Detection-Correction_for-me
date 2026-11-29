import random
import unittest

import sqlglot

from sql_agent.generation.mutations import (EXPECTED, apply_join, column_variants, generate,
                       group_variants, join_variants, syntax_variants,
                       table_variants, type_category)
from sql_agent.rules.rule_engine import detect_error_type

CATALOG = {"s": {"student": {"id": "numeric", "name": "text"},
                 "city": {"cid": "numeric", "title": "text"}}}
SIMPLE = 'SELECT "name" FROM "student" WHERE "id" > 1'
JOIN_Q = ('SELECT "t1"."name" FROM "student" AS "t1" '
          'JOIN "city" AS "t2" ON "t1"."id" = "t2"."cid"')
GROUP_Q = 'SELECT "name", COUNT(*) FROM "student" GROUP BY "name"'
FULL_Q = ('SELECT "t1"."name", COUNT(*) FROM "student" AS "t1" '
          'JOIN "city" AS "t2" ON "t1"."id" = "t2"."cid" GROUP BY "t1"."name"')


def parse(sql):
    return sqlglot.parse_one(sql, read="postgres")


class SyntaxMutationTests(unittest.TestCase):
    def test_syntax_variants_change_the_query(self):
        for sql in (SIMPLE, JOIN_Q, GROUP_Q):
            variants = syntax_variants(sql, random.Random(1), 5)
            self.assertTrue(variants)
            for new_sql, detail in variants:
                self.assertNotEqual(new_sql, sql)
                self.assertTrue(detail)

    def test_misspelled_keyword_is_one_of_the_variants(self):
        variants = syntax_variants(SIMPLE, random.Random(1), 20)
        self.assertIn(SIMPLE.replace("FROM", "FORM", 1), [v[0] for v in variants])


class ColumnAndTableMutationTests(unittest.TestCase):
    def test_column_variants_rename_a_column(self):
        out = column_variants(parse(SIMPLE), random.Random(1), 3)
        self.assertTrue(out)
        for sql, detail in out:
            self.assertNotEqual(sql, SIMPLE)
            self.assertTrue(detail.startswith("column"))

    def test_table_variants_rename_the_table(self):
        out = table_variants(parse(SIMPLE), random.Random(1), 3)
        self.assertTrue(out)
        for sql, detail in out:
            self.assertNotIn('FROM "student"', sql)
            self.assertTrue(detail.startswith("table"))


class JoinMutationTests(unittest.TestCase):
    def apply(self, candidate):
        tree = parse(JOIN_Q).copy()
        detail = apply_join(tree, candidate, random.Random(1), CATALOG, "s")
        return detail, tree.sql(dialect="postgres")

    def test_missing_on_removes_the_condition(self):
        detail, sql = self.apply(("missing_on", 0))
        self.assertTrue(detail)
        self.assertNotIn(" ON ", sql)

    def test_ambiguous_removes_the_table_qualifier(self):
        detail, sql = self.apply(("ambiguous", 0, 0, 0))
        self.assertTrue(detail)
        self.assertNotIn('"t1"."id"', sql)

    def test_wrong_alias_points_to_a_missing_table(self):
        detail, sql = self.apply(("wrong_alias", 0, 0, 0))
        self.assertTrue(detail)
        self.assertIn("t9", sql)

    def test_type_mismatch_uses_a_column_of_another_type(self):
        detail, sql = self.apply(("type_mismatch", 0, 0, 0))
        self.assertTrue(detail)
        self.assertIn('"t1"."name" = "t2"."cid"', sql)

    def test_join_variants_differ_from_the_original(self):
        out = join_variants(parse(JOIN_Q), random.Random(1), 4, CATALOG, "s")
        self.assertTrue(out)
        for sql, _ in out:
            self.assertNotEqual(sql, JOIN_Q)

    def test_query_without_join_gives_no_join_variants(self):
        self.assertEqual(join_variants(parse(SIMPLE), random.Random(1), 4, CATALOG, "s"), [])


class GroupByMutationTests(unittest.TestCase):
    def test_group_variants_change_the_query(self):
        out = group_variants(parse(GROUP_Q), random.Random(1), 4, CATALOG, "s")
        self.assertTrue(out)
        for sql, _ in out:
            self.assertNotEqual(sql, GROUP_Q)
        self.assertTrue(any("GROUP BY" not in sql for sql, _ in out))

    def test_query_without_group_by_gives_no_variants(self):
        self.assertEqual(group_variants(parse(SIMPLE), random.Random(1), 4, CATALOG, "s"), [])


class GenerateTests(unittest.TestCase):
    def test_generate_produces_all_five_error_types(self):
        out = generate(FULL_Q, random.Random(1), 6, CATALOG, "s")
        self.assertEqual({etype for etype, _, _ in out}, set(EXPECTED))

    def test_generate_never_returns_the_original_query(self):
        for etype, sql, _ in generate(FULL_Q, random.Random(2), 6, CATALOG, "s"):
            self.assertNotEqual(sql, FULL_Q)

    def test_same_seed_gives_the_same_samples(self):
        a = generate(FULL_Q, random.Random(7), 3, CATALOG, "s")
        b = generate(FULL_Q, random.Random(7), 3, CATALOG, "s")
        self.assertEqual(a, b)


class RuleEngineTests(unittest.TestCase):
    def test_each_error_type_is_detected_from_real_postgres_errors(self):
        cases = [
            ("42601", 'syntax error at or near "FORM"', "syntax_error"),
            ("42703", 'column "x" does not exist', "invalid_column"),
            ("42P01", 'relation "x" does not exist', "invalid_table"),
            ("42P01", 'missing FROM-clause entry for table "t9"', "wrong_join"),
            ("42P01", 'invalid reference to FROM-clause entry for table "t1"', "wrong_join"),
            ("42702", 'column reference "id" is ambiguous', "wrong_join"),
            ("42883", "operator does not exist: integer = text", "wrong_join"),
            ("42803", 'column "a" must appear in the GROUP BY clause', "missing_group_by"),
        ]
        for code, message, expected in cases:
            self.assertEqual(detect_error_type(code, message), expected, message)

    def test_falls_back_to_the_message_when_the_code_is_unknown(self):
        self.assertEqual(detect_error_type("", 'syntax error at or near "x"'), "syntax_error")
        self.assertEqual(detect_error_type("", "something unrelated"), "unknown")


class HelperTests(unittest.TestCase):
    def test_type_category(self):
        self.assertEqual(type_category("integer"), "numeric")
        self.assertEqual(type_category("character varying"), "text")
        self.assertEqual(type_category("timestamp without time zone"), "date")
        self.assertEqual(type_category("boolean"), "other")


if __name__ == "__main__":
    unittest.main()