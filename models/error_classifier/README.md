# Error classifier models

Owner: member 5.

| File | What it is |
|---|---|
| `sql_only.joblib` | TF-IDF + Logistic Regression. Input: masked SQL and keyword flags. Predicts the error category before the query runs. |
| `sql_and_message.joblib` | Same, plus the masked PostgreSQL error message. |
| `metadata.json` | Training date, data, split, labels and scores. |
| `codebert/` | CodeBERT model (not in Git, too large; see `docs/reports/ml_integration.md`). |

Re-train (about 30 seconds): `python -m sql_agent.ml.train_classifier`.
Results: `docs/reports/ml_evaluation.md`.

```python
import joblib, pandas as pd
from sql_agent.ml.features import keyword_profile, mask_sql

model = joblib.load("models/error_classifier/sql_only.joblib")
sql = "SELEC name FROM customers"
X = pd.DataFrame([{"sql_masked": mask_sql(sql), "keyword_profile": keyword_profile(sql)}])
print(model.predict(X)[0])   # SYNTAX_ERROR
```
