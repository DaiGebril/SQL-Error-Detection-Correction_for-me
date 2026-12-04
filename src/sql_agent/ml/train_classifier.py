"""Trains a TF-IDF and Logistic Regression classifier.

Owner: member 5

Two models are trained on ml_training_dataset:
- sql_only:          input = masked SQL + keyword profile. Works BEFORE the query runs,
                     and on databases that give no SQLSTATE (SQLite).
- sql_and_message:   input = the same + the masked error message.

The split is by database (GroupShuffleSplit, fixed seed): test databases are never seen in
training, so the score says how well the model works on a new database.

Run:  python -m sql_agent.ml.train_classifier
Saves models/error_classifier/{sql_only,sql_and_message}.joblib, metadata.json,
and writes the evaluation to docs/reports/ml_evaluation.md (see evaluate.py).
"""
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from sql_agent.ml.features import build_from_dataset

PROJECT_ROOT = Path(__file__).resolve().parents[3]
MODEL_DIR = PROJECT_ROOT / "models" / "error_classifier"
SEED = 42
TEST_SIZE = 0.2

FEATURE_SETS = {
    "sql_only": ["sql_masked", "keyword_profile"],
    "sql_and_message": ["sql_masked", "keyword_profile", "error_message_masked"],
}


def make_pipeline(features):
    from sklearn.compose import ColumnTransformer
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import Pipeline

    transformers = [
        # character n-grams catch typos (SELEC, FORM, custumers) and punctuation slips
        ("sql_chars", TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), min_df=3,
                                      max_features=60000, sublinear_tf=True, lowercase=True),
         "sql_masked"),
        # word tokens keep quoted identifiers and keywords
        ("sql_words", TfidfVectorizer(token_pattern=r"[A-Za-z_][A-Za-z0-9_]*|[(),.*=<>]",
                                      ngram_range=(1, 2), min_df=3, max_features=40000,
                                      sublinear_tf=True), "sql_masked"),
        ("keywords", TfidfVectorizer(token_pattern=r"\S+"), "keyword_profile"),
    ]
    if "error_message_masked" in features:
        transformers.append(
            ("message", TfidfVectorizer(ngram_range=(1, 2), min_df=2, max_features=20000,
                                        sublinear_tf=True), "error_message_masked")
        )
    return Pipeline([
        ("features", ColumnTransformer(transformers)),
        ("clf", LogisticRegression(max_iter=3000, C=4.0, class_weight="balanced")),
    ])


def split_by_database(df, seed=SEED, test_size=TEST_SIZE):
    from sklearn.model_selection import GroupShuffleSplit

    splitter = GroupShuffleSplit(n_splits=1, test_size=test_size, random_state=seed)
    train_idx, test_idx = next(splitter.split(df, df["label"], groups=df["database"]))
    return df.iloc[train_idx].reset_index(drop=True), df.iloc[test_idx].reset_index(drop=True)


def train(df=None, model_dir=MODEL_DIR, write_report=True):
    import joblib

    from sql_agent.ml.evaluate import evaluate, write_report as write_md

    df = build_from_dataset() if df is None else df
    train_df, test_df = split_by_database(df)
    assert not set(train_df["database"]) & set(test_df["database"]), "database leaked across splits"

    model_dir.mkdir(parents=True, exist_ok=True)
    results = {}
    for name, features in FEATURE_SETS.items():
        start = time.time()
        model = make_pipeline(features)
        model.fit(train_df[features], train_df["label"])
        seconds = round(time.time() - start, 1)
        results[name] = evaluate(model, test_df[features], test_df["label"])
        results[name]["train_seconds"] = seconds
        results[name]["features"] = features
        joblib.dump(model, model_dir / f"{name}.joblib", compress=3)
        print(f"{name}: accuracy={results[name]['accuracy']:.4f} "
              f"macro_f1={results[name]['macro_f1']:.4f} ({seconds}s)")

    metadata = {
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "data": "data/datasets/error_dataset_verified.csv (via sql_agent.ml.features)",
        "rows": len(df), "train_rows": len(train_df), "test_rows": len(test_df),
        "train_databases": int(train_df["database"].nunique()),
        "test_databases": int(test_df["database"].nunique()),
        "split": f"GroupShuffleSplit by database, test_size={TEST_SIZE}, seed={SEED}",
        "labels": sorted(df["label"].unique()),
        "models": {name: {k: v for k, v in r.items() if k in
                          ("accuracy", "macro_precision", "macro_recall", "macro_f1",
                           "train_seconds", "features")}
                   for name, r in results.items()},
    }
    (model_dir / "metadata.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    if write_report:
        write_md(results, metadata)
    return results, metadata


def main():
    train()


if __name__ == "__main__":
    main()
