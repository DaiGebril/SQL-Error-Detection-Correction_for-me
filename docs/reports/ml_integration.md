

# ML Integration Report



**Owner:** Member 5

**Component:** CodeBERT Inference and Agent Integration

**Status:** Implemented and tested



## Method



### 1. Local Model Inference



A local inference module was implemented in:



`src/sql_agent/ml/predict.py`



It provides the `CodeBERTClassifier` class.



Responsibilities include:



- Loading the locally trained CodeBERT model.

- Loading the tokenizer and label mapping.

- Running inference using PyTorch.

- Selecting CPU or CUDA automatically.

- Returning the predicted label, mapped error category, confidence, and class probabilities.

- Loading model files locally without requiring an online model download.



The model input follows the same format used during training:



```text

SQL Query: <bad_sql>

Error Message: <error_message>

```



### 2. Agent Integration



The classifier was integrated into:



`src/sql_agent/agent.py`



The integration preserves the existing SQLGlot, schema inspection, AST rules, and database error classification stages.



The PostgreSQL classification flow is:



1\. Use PostgreSQL SQLSTATE with the existing Rule Engine.

2\. If the Rule Engine cannot classify the error, attempt CodeBERT inference.

3\. If CodeBERT is unavailable or inference fails, use the existing regex-based classifier.



### 3. Database-Specific Handling



The model was trained using PostgreSQL errors only.



Therefore:



- PostgreSQL errors can use the Rule Engine and CodeBERT.

- SQLite errors continue using the existing regex-based classifier.

- SQLite errors are not passed to the PostgreSQL-trained model.



The database dialect and SQLSTATE are preserved in the result returned by `execute_readonly()`.



### 4. Error Metadata



The `DetectedError` model was extended to support:



- `rule_engine` as a detection method.

- `codebert` as a detection method.

- `model_confidence` as an optional field.



Model confidence is kept separate from the final report's verification confidence.



### 5. Model Loading and Fallback



The CodeBERT classifier is loaded lazily and cached for reuse.



If model loading or prediction fails, the Agent continues with the existing regex-based fallback instead of stopping the workflow.



The model weights are kept locally and excluded from ordinary Git commits because of their large size.



### 6. Dependencies



ML dependencies are available through the optional `ml` dependency group in `pyproject.toml`.



Install the project dependencies using:



```powershell

python -m pip install -e ".[ml,dev]"

```



### 7. Automated Tests



Two test modules cover the model and its integration:



- `tests/test_predict.py`

- `tests/test_ml_integration.py`



The integration tests verify:



1\. Known PostgreSQL SQLSTATE values use the Rule Engine.

2\. Unknown SQLSTATE values can trigger CodeBERT.

3\. SQLite errors do not invoke CodeBERT.

4\. CodeBERT failure activates the regex fallback.



## Results



### Manual Inference



A local CodeBERT inference test successfully predicted:



```text

Predicted label: invalid_table

Error category: INVALID_TABLE

Confidence: 0.9999322891235352

Model: codebert

Database: postgresql

```



### Integration Test



An unknown SQLSTATE test successfully triggered CodeBERT:



```text

Category: JOIN_ERROR

Detection method: codebert

Model confidence: 0.9998401403427124

```



### Automated Test Results



The four dedicated ML integration tests passed.



The complete project test suite also passed:



```text

60 passed

```



## Conclusion



The locally trained CodeBERT classifier is integrated into the SQL error detection workflow.



The integration preserves existing deterministic detection and database-specific handling while providing ML classification as an additional fallback for PostgreSQL errors.



The implementation is covered by automated tests.



The model's confidence score represents its softmax output and must not be interpreted as a guarantee of real-world correctness.



Further PostgreSQL testing with independently collected errors is required before relying on the classifier in production.
