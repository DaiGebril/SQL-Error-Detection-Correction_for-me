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