
from unittest.mock import patch

from sql_agent.agent import classify, classify_postgres_error


def test_known_sqlstate_uses_rule_engine():
    with patch(
        "sql_agent.agent.predict_with_codebert"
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


def test_message_without_sqlstate_uses_codebert():
    prediction = {
        "predicted_label": "wrong_join",
        "error_category": "JOIN_ERROR",
        "confidence": 0.95,
        "model": "codebert",
        "database": "postgresql",
    }

    with patch(
        "sql_agent.agent.predict_with_codebert",
        return_value=prediction,
    ) as mock_predict:

        error = classify_postgres_error(
            sql="SELECT orders.id FROM customers;",
            message='missing FROM-clause entry for table "orders"',
            sqlstate=None,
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
        "sql_agent.agent.predict_with_codebert"
    ) as mock_predict:

        result = classify(state)

    assert len(result["errors"]) == 1
    assert result["errors"][0].category == "INVALID_TABLE"
    assert result["errors"][0].detection_method == "db_execution"

    mock_predict.assert_not_called()



def test_codebert_failure_uses_regex_fallback():
    with patch(
        "sql_agent.agent.predict_with_codebert",
        return_value=None,
    ) as mock_predict:

        error = classify_postgres_error(
            sql="INSERT INTO employees (id) VALUES (1);",
            message=(
                'duplicate key value violates unique constraint '
                '"employees_pkey"'
            ),
            sqlstate=None,
        )

    assert error.category == "CONSTRAINT_VIOLATION"
    assert error.detection_method == "db_execution"
    assert error.model_confidence is None

    mock_predict.assert_called_once()


def test_unknown_sqlstate_does_not_use_codebert():
    # CodeBERT only knows five classes: a real SQLSTATE outside them goes to the regex fallback.
    with patch("sql_agent.agent.predict_with_codebert") as mock_predict:
        error = classify_postgres_error(
            sql="INSERT INTO employees (id) VALUES (1);",
            message='duplicate key value violates unique constraint "employees_pkey"',
            sqlstate="23505",
        )

    assert error.category == "CONSTRAINT_VIOLATION"
    mock_predict.assert_not_called()


def test_low_confidence_codebert_prediction_is_ignored():
    prediction = {
        "predicted_label": "wrong_join",
        "error_category": "JOIN_ERROR",
        "confidence": 0.4,
        "model": "codebert",
        "database": "postgresql",
    }
    with patch("sql_agent.agent.predict_with_codebert", return_value=prediction):
        error = classify_postgres_error(
            sql="SELECT 1;",
            message="something unexpected happened",
            sqlstate=None,
        )

    assert error.detection_method != "codebert"


def test_type_mismatch_is_a_data_type_error_not_a_join_error():
    with patch("sql_agent.agent.predict_with_codebert") as mock_predict:
        error = classify_postgres_error(
            sql='SELECT * FROM trip t1 JOIN weather t2 ON t1.zip_code = t2.mean_temperature_f',
            message="operator does not exist: character varying = double precision",
            sqlstate="42883",
        )

    assert error.category == "DATA_TYPE_ERROR"
    mock_predict.assert_not_called()


def test_invalid_input_for_type_is_a_data_type_error():
    error = classify_postgres_error(
        sql="SELECT * FROM employees WHERE salary > 'high'",
        message='invalid input syntax for type numeric: "high"',
        sqlstate="22P02",
    )
    assert error.category == "DATA_TYPE_ERROR"
