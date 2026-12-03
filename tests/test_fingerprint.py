import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from sql_agent.pipeline.silver.fingerprint import fingerprint, mask_sql  # noqa: E402


def test_mask_sql_hides_strings_and_numbers():
    masked = mask_sql("SELECT * FROM users WHERE name = 'ali' AND age = 30")
    assert "ali" not in masked
    assert "30" not in masked


def test_mask_sql_handles_escaped_quote():
    masked = mask_sql("SELECT * FROM t WHERE n = 'O''Brien'")
    assert "Brien" not in masked
    assert masked.endswith("'?'")


def test_same_shape_same_fingerprint():
    first, _ = fingerprint("SELECT * FROM users WHERE id = 1")
    second, _ = fingerprint("SELECT * FROM users WHERE id = 999")
    assert first == second


def test_different_shape_different_fingerprint():
    first, _ = fingerprint("SELECT * FROM users WHERE id = 1")
    second, _ = fingerprint("SELECT * FROM orders WHERE id = 1")
    assert first != second


def test_fingerprint_is_stable():
    sql = "SELECT a FROM t WHERE b = 5"
    assert fingerprint(sql) == fingerprint(sql)


def test_valid_sql_is_parsed():
    _, parsed = fingerprint("SELECT a FROM t WHERE b = 5")
    assert parsed is True


def test_broken_sql_still_gets_fingerprint():
    value, parsed = fingerprint("SELECT * FROM t WHERE (")
    assert parsed is False
    assert len(value) == 16


if __name__ == "__main__":
    for name, func in list(globals().items()):
        if name.startswith("test_"):
            func()
            print("ok", name)