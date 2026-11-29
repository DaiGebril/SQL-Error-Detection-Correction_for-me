"""Ready-made explanations per error category. Used when the LLM is off or fails.

Owner: member 6. Fallback described in the plan: "if time is short, replace the LLM with templates".
"""

TEMPLATES = {
    "SYNTAX_ERROR": "The SQL text is not valid. Check punctuation, keywords, and that every clause is complete.",
    "INVALID_TABLE": "The table '{name}' does not exist in the schema. {hint}",
    "INVALID_COLUMN": "The column '{name}' does not exist in the tables used by the query. {hint}",
    "JOIN_ERROR": "A JOIN has no ON condition, so each row pairs with every row of the other table.",
    "GROUP_BY_ERROR": "A column is selected next to an aggregate but is not listed in GROUP BY.",
    "DATA_TYPE_ERROR": "A value is compared with a type it cannot be converted to. Check the column type.",
    "CONSTRAINT_VIOLATION": "The database rejected the change because it breaks a key or constraint.",
    "LOGICAL_SUSPECTED": "The query runs but the result may not match what you intended.",
    "EXECUTION_ERROR": "The database reported an error while running the query: {name}",
}


def explain(category: str, name: str = "", hint: str = "") -> str:
    """Return a beginner-friendly explanation for an error category."""
    template = TEMPLATES.get(category, "The database reported an error: {name}")
    return template.format(name=name, hint=hint).strip()
