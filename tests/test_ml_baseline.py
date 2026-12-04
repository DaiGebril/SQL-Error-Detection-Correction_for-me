"""TF-IDF baseline (member 5): features, split and a small training run."""
import pandas as pd
import pytest

pytest.importorskip("sklearn")

from sql_agent.ml import features, train_classifier  # noqa: E402


def test_masking_matches_silver():
    assert features.mask_sql("SELECT a FROM t WHERE c = 'Cairo' AND id = 7") == \
        "SELECT a FROM t WHERE c = '?' AND id = ?"
    assert "abc" not in features.mask_message('invalid input syntax for type integer: "abc"')


def test_keyword_profile_flags_structural_slips():
    profile = features.keyword_profile("SELECT COUNT(*) FROM a JOIN b WHERE (x = 1")
    for flag in ("kw_select", "kw_join", "join_without_on", "aggregate_without_group_by",
                 "unbalanced_parentheses"):
        assert flag in profile


@pytest.mark.parametrize("sqlstate, message, label", [
    ("42601", "syntax error at or near \"FORM\"", "SYNTAX_ERROR"),
    ("42P01", "relation \"x\" does not exist", "INVALID_TABLE"),
    ("42703", "column \"nme\" does not exist", "INVALID_COLUMN"),
    ("42803", "must appear in the GROUP BY clause", "GROUP_BY_ERROR"),
    ("42883", "operator does not exist: integer = text", "DATA_TYPE_ERROR"),
    ("23505", "duplicate key value", "CONSTRAINT_VIOLATION"),
])
def test_label_from_real_sqlstate(sqlstate, message, label):
    assert features.category_from_sqlstate(sqlstate, message) == label


def _toy_dataset(n_db=10):
    rows = []
    for d in range(n_db):
        db = f"db{d}"
        for i in range(6):
            rows += [
                (f"s{d}{i}", db, f"SELEC name{i} FROM t{d}", "", "SYNTAX_ERROR"),
                (f"c{d}{i}", db, f"SELECT nme{i}_x FROM t{d}", "", "INVALID_COLUMN"),
                (f"j{d}{i}", db, f"SELECT a FROM t{d} JOIN u{i} WHERE a = ?", "", "JOIN_ERROR"),
            ]
    df = pd.DataFrame(rows, columns=["sample_id", "database", "sql_masked", "error_message_masked", "label"])
    df["sql_dialect"] = "postgres"
    df["keyword_profile"] = df["sql_masked"].map(features.keyword_profile)
    return df


def test_split_keeps_each_database_on_one_side():
    train, test = train_classifier.split_by_database(_toy_dataset())
    assert not set(train["database"]) & set(test["database"])
    assert len(train) + len(test) == len(_toy_dataset())


def test_training_runs_and_saves_models(tmp_path, monkeypatch):
    monkeypatch.setattr(train_classifier, "make_pipeline", _small_pipeline)
    results, meta = train_classifier.train(_toy_dataset(), model_dir=tmp_path, write_report=False)
    assert (tmp_path / "sql_only.joblib").exists() and (tmp_path / "metadata.json").exists()
    assert results["sql_only"]["accuracy"] > 0.9
    assert meta["test_databases"] >= 1


def _small_pipeline(cols):
    from sklearn.compose import ColumnTransformer
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline

    return Pipeline([
        ("features", ColumnTransformer([
            ("sql", TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 3)), "sql_masked"),
            ("kw", TfidfVectorizer(token_pattern=r"\S+"), "keyword_profile"),
        ])),
        ("clf", LogisticRegression(max_iter=500)),
    ])


def test_saved_sql_only_model_predicts_a_typo_as_syntax_error():
    import joblib

    path = train_classifier.MODEL_DIR / "sql_only.joblib"
    if not path.exists():
        pytest.skip("model not trained")
    model = joblib.load(path)
    sql = "SELEC name FROM customers"
    X = pd.DataFrame([{"sql_masked": features.mask_sql(sql), "keyword_profile": features.keyword_profile(sql)}])
    assert model.predict(X)[0] == "SYNTAX_ERROR"
