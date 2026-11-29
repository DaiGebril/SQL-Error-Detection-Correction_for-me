# Member 5: Sessions, mining and ML

## Goal
Find sessions and error-to-fix pairs in the data, and train a classifier for error types.

## Your folders and files
- `src/sql_agent/pipeline/sessions.py`, `mining.py`, `mining_quality.py`
- `src/sql_agent/ml/`: features, training, evaluation
- `models/error_classifier/`: saved model
- `airflow/dags/sessions_mining_dag.py`
- `docs/reports/mining_manual_check.md` and `docs/reports/ml_evaluation.md`

## Start here
1. Write `sessions.py` with window functions.
2. Write `mining.py`: match failed queries to similar successful ones. Start with the fingerprint, then Levenshtein.
3. Build `features.py`, then train the TF-IDF and Logistic Regression model.

## Deliverables
- Sessions table
- Error-to-fix pairs
- `ml_training_dataset`
- Error classification model
- Evaluation report

## Definition of done
Check 100 pairs by hand and report the precision. Report accuracy, precision, recall and F1 for the model.
