

# ML Evaluation Report



**Owner:** Member 5

**Component:** SQL Error Classification

**Model:** Microsoft CodeBERT (`microsoft/codebert-base`)

**Status:** Implemented and evaluated



## Method



### Dataset



The model was trained on a PostgreSQL SQL-error dataset containing 62,153 verified samples.



- All samples had `fix_verified=True`.

- The dataset contains incorrect SQL queries paired with PostgreSQL error messages.

- SQLSTATE was excluded from the model input to avoid direct label leakage through database error codes.

- The dataset is licensed under CC BY-SA 4.0.



### Error Categories



The classifier supports five error labels:



| Label | Samples |

|---|---:|

| syntax_error | 18,979 |

| invalid_table | 18,412 |

| invalid_column | 18,171 |

| wrong_join | 4,874 |

| missing_group_by | 1,717 |

| **Total** | **62,153** |



### Input Format



The model receives the SQL query and its corresponding database error message:



```text

SQL Query: <bad_sql>

Error Message: <error_message>

```



### Data Splitting



The dataset was divided by `source_id` to prevent samples from the same source from appearing in multiple splits.



| Split | Samples |

|---|---:|

| Training | 49,450 |

| Validation | 5,434 |

| Test | 7,269 |

| **Total** | **62,153** |



No shared source IDs were found between the three splits.



### Model Configuration



- Base model: `microsoft/codebert-base`

- Maximum sequence length: 256

- Effective batch size: 16

- Training epochs: 3

- Learning rate: 2e-5

- Weight decay: 0.01

- Warmup ratio: 0.1

- Loss: Class-weighted Cross-Entropy

- Precision: FP16 during training

- Training hardware: NVIDIA Tesla T4



## Results



The trained model achieved 100% accuracy and F1 scores on both the validation and test splits.



However, an additional shortcut-learning audit was conducted to investigate whether the model learned SQL structure or relied heavily on database error messages.



### Shortcut-Learning Audit



The audit revealed:



- There were 12,448 unique error messages.

- Every observed error message was associated with exactly one label.

- A TF-IDF + Logistic Regression baseline using only error messages achieved 100% accuracy and F1.

- An SQL-only baseline achieved 0.6552 accuracy and 0.5805 macro F1.

- Exact SQL-and-error-message duplicates were found across the training and test inputs.

- After removing exact duplicate inputs from the test set, 7,187 test samples remained, and performance was still 100%.



### Interpretation



These findings indicate that the dataset contains strong label-identifying patterns in PostgreSQL error messages.



Therefore, the model's perfect evaluation scores do not establish that it independently understands SQL structure or generalizes to unseen real-world PostgreSQL errors.



The results should be interpreted as performance on this dataset rather than a guarantee of production accuracy.



## Conclusion



A CodeBERT-based SQL error classifier was successfully trained and evaluated for five PostgreSQL error categories.



The model is integrated as an additional classification component, with SQLSTATE-based rules taking priority when available.



Further evaluation is required using independently collected PostgreSQL errors, normalized error messages, and datasets designed to reduce message-label shortcuts.



The current model is PostgreSQL-specific and should not be used to classify SQLite errors.
