import re

# SQLSTATE codes that mean a value has the wrong type.
DATA_TYPE_SQLSTATES = {
    "42804",  # datatype_mismatch
    "42846",  # cannot_coerce
    "22P02",  # invalid_text_representation, e.g. integer = 'abc'
    "22007",  # invalid_datetime_format
    "22008",  # datetime_field_overflow
    "22003",  # numeric_value_out_of_range
}
# Built-in functions: "function sum(character) does not exist" means a wrong argument type.
TYPED_FUNCTIONS = {
    "sum", "avg", "min", "max", "count", "round", "abs", "lower", "upper",
    "length", "substring", "date_part", "extract", "to_char", "coalesce",
}


def is_data_type_error(sqlstate, message):
    """True for type mismatches. Shared by the agent and the ML/Gold labels."""
    code = (sqlstate or "").strip()
    text = (message or "").lower()
    if code in DATA_TYPE_SQLSTATES:
        return True
    if "operator does not exist" in text or "invalid input syntax for type" in text:
        return True
    m = re.search(r"function (\w+)\(", text)
    return bool(m and "does not exist" in text and m.group(1) in TYPED_FUNCTIONS)


def detect_error_type(sqlstate, message):
    """Rule-based classifier: uses the real SQLSTATE and the error message."""
    code = (sqlstate or "").strip()
    text = (message or "").lower()
    if code == "42601":
        return "syntax_error"
    if code == "42703":
        return "invalid_column"
    if code == "42P01":
        if "from-clause entry" in text:
            return "wrong_join"
        return "invalid_table"
    if code in ("42702", "42883"):
        return "wrong_join"
    if code == "42803":
        return "missing_group_by"
    # fallback when the SQLSTATE is unknown: use the message text
    if "syntax error" in text:
        return "syntax_error"
    if "group by" in text:
        return "missing_group_by"
    if "is ambiguous" in text or "operator does not exist" in text:
        return "wrong_join"
    if "column" in text and "does not exist" in text:
        return "invalid_column"
    if "relation" in text and "does not exist" in text:
        return "invalid_table"
    return "unknown"