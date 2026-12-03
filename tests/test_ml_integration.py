
from unittest.mock import patch

from src.sql_agent.agent import classify, classify_postgres_error


def test_known_sqlstate_uses_rule_engine():
    with patch(
        "src.sql_agent.agent.predict_with_codebert"
    ) as mock_predict:

        error = classify_postgres_error(
            sql="SELECT * FROM employees;",
            message='column "salaryy" does not exist',
            sqlstate="42703",
        )

    assert error.category == "INVALID_COLUMN"
    assert error.detection_method == "rule_engine"
    assert error.model_confidence is None
    mock_predict.assert_not_called()


def test_unknown_sqlstate_uses_codebert():
    prediction = {
        "predicted_label": "wrong_join",
        "error_category": "JOIN_ERROR",
        "confidence": 0.95,
        "model": "codebert",
        "database": "postgresql",
    }

    with patch(
        "src.sql_agent.agent.predict_with_codebert",
        return_value=prediction,
    ) as mock_predict:

        error = classify_postgres_error(
            sql="SELECT orders.id FROM customers;",
            message='missing FROM-clause entry for table "orders"',
            sqlstate="99999",
        )

    assert error.category == "JOIN_ERROR"
    assert error.detection_method == "codebert"
    assert error.model_confidence == 0.95

    mock_predict.assert_called_once_with(
        "SELECT orders.id FROM customers;",
        'missing FROM-clause entry for table "orders"',
    )


def test_sqlite_error_does_not_use_codebert():
    state = {
        "original_sql": "SELECT * FROM unknown_table;",
        "errors": [],
        "db_error_message": None,
        "db_engine": None,
        "schema": {},
        "db_result": {
            "ok": False,
            "error": "no such table: unknown_table",
            "sqlstate": None,
            "database": "sqlite",
        },
    }

    with patch(
        "src.sql_agent.agent.predict_with_codebert"
    ) as mock_predict:

        result = classify(state)

    assert len(result["errors"]) == 1
    assert result["errors"][0].category == "INVALID_TABLE"
    assert result["errors"][0].detection_method == "db_execution"

    mock_predict.assert_not_called()



def test_codebert_failure_uses_regex_fallback():
    with patch(
        "src.sql_agent.agent.predict_with_codebert",
        return_value=None,
    ) as mock_predict:

        error = classify_postgres_error(
            sql="INSERT INTO employees (id) VALUES (1);",
            message=(
                'duplicate key value violates unique constraint '
                '"employees_pkey"'
            ),
            sqlstate="99999",
        )

    assert error.category == "CONSTRAINT_VIOLATION"
    assert error.detection_method == "db_execution"
    assert error.model_confidence is None

    mock_predict.assert_called_once()
