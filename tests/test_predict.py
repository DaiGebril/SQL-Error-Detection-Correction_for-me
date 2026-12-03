import pytest

pytest.importorskip("torch")  # the ML extra is optional: pip install -e ".[ml]"

from sql_agent.ml.predict import (
    CodeBERTClassifier,
    DEFAULT_MODEL_DIR,
    LABEL_TO_CATEGORY,
)


MODEL_AVAILABLE = DEFAULT_MODEL_DIR.is_dir()


@pytest.fixture(scope="module")
def classifier():
    if not MODEL_AVAILABLE:
        pytest.skip("Local CodeBERT model is not available.")

    return CodeBERTClassifier(device="cpu")


def test_label_mapping_contains_five_categories():
    assert len(LABEL_TO_CATEGORY) == 5
    assert LABEL_TO_CATEGORY["syntax_error"] == "SYNTAX_ERROR"
    assert LABEL_TO_CATEGORY["invalid_table"] == "INVALID_TABLE"
    assert LABEL_TO_CATEGORY["invalid_column"] == "INVALID_COLUMN"
    assert LABEL_TO_CATEGORY["wrong_join"] == "JOIN_ERROR"
    assert LABEL_TO_CATEGORY["missing_group_by"] == "GROUP_BY_ERROR"


def test_codebert_predicts_invalid_table(classifier):
    result = classifier.predict(
        sql="SELECT * FROM unknown_table;",
        error_message='relation "unknown_table" does not exist',
    )

    assert result["predicted_label"] == "invalid_table"
    assert result["error_category"] == "INVALID_TABLE"
    assert result["model"] == "codebert"
    assert result["database"] == "postgresql"


def test_prediction_probabilities_are_valid(classifier):
    result = classifier.predict(
        sql="SELECT * FROM unknown_table;",
        error_message='relation "unknown_table" does not exist',
    )

    probabilities = result["probabilities"]

    assert len(probabilities) == 5
    assert all(0 <= value <= 1 for value in probabilities.values())
    assert sum(probabilities.values()) == pytest.approx(1.0, abs=1e-5)
    assert result["confidence"] == pytest.approx(
        max(probabilities.values())
    )


def test_predict_rejects_empty_sql(classifier):
    with pytest.raises(ValueError, match="sql must be a non-empty string"):
        classifier.predict(
            sql="   ",
            error_message="some PostgreSQL error",
        )


def test_predict_rejects_empty_error_message(classifier):
    with pytest.raises(
        ValueError,
        match="error_message must be a non-empty string",
    ):
        classifier.predict(
            sql="SELECT * FROM users;",
            error_message="   ",
        )
