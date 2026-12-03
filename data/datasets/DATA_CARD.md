# Data Card: SQL Error Dataset (PostgreSQL)

Generated on 2026-11-29 by step9_make_docs.py. All numbers below are computed from `error_dataset_verified.csv`.

## 1. Summary

A dataset of **62,153 SQL queries that fail on PostgreSQL**, each paired with the query that fixes it.
Every error is a real PostgreSQL error: the broken query was executed in a sandbox and the
real SQLSTATE code and error message were recorded.

Each sample has: the broken query, the fixed (valid) query, the error type, the SQLSTATE,
the error message, the database name, and the natural-language question the query answers.

## 2. Source and license

- **Source data:** the SpiderMan dataset by Cloudera (a plain-text version of Spider 1.0),
  https://github.com/cloudera/spiderman. We used all 157 databases and the train/test query files
  (4,663 train and 682 test queries, written for MySQL).
- **License:** the SpiderMan dataset is CC BY-SA 4.0. This derived dataset is therefore also
  released under **CC BY-SA 4.0** (attribution and share-alike). Please credit Cloudera SpiderMan
  and the original Spider authors.
- WikiSQL was **not** used.

## 3. How it was created

1. **Load databases:** the 157 Spider databases were converted from MySQL to PostgreSQL with SQLGlot
   and loaded, one PostgreSQL schema per database (PostgreSQL 19.0).
   Names were converted to lower case, because MySQL names are case-insensitive and PostgreSQL
   quoted names are not. When the CSV values did not fit the declared column types, the loader
   widened the column (INT to DOUBLE PRECISION, VARCHAR to TEXT), dropped NOT NULL, or normalised
   values such as 1.0 to 1.
2. **Valid queries:** the Spider queries were translated to PostgreSQL and executed in a sandbox.
   Only queries that run successfully were kept (duplicates removed).
3. **Mutation engine:** each valid query was broken in up to 5 ways (section 5).
4. **Execution:** every broken query was executed in the sandbox. A sample was kept only if
   PostgreSQL returned an error whose SQLSTATE matches the intended error type.
5. **Verification:** the fixed query of every sample was executed again and had to succeed.

The sandbox is read-only, has a 5 second statement timeout, and rolls back after every query.
The mutation engine uses a fixed random seed (42), so the dataset can be regenerated.

## 4. Columns

| column | meaning |
|---|---|
| sample_id | unique id of the sample |
| source_id | id of the original Spider query (unique only inside one split) |
| split | train or test (the original Spider split, which separates databases) |
| database | original Spider database name |
| schema | PostgreSQL schema name (lower case) where the query runs |
| question | natural-language question the query answers (describes the intent, not the mistake) |
| error_type | syntax_error, invalid_column, invalid_table, wrong_join or missing_group_by |
| sqlstate | real PostgreSQL SQLSTATE code returned by the sandbox |
| error_message | real PostgreSQL error message |
| bad_sql | the broken query (PostgreSQL syntax) |
| fixed_sql | the original valid query (the correct fix) |
| mutation_detail | what was changed to break the query |
| fix_verified | True if the fixed query was executed successfully |

## 5. Error types

| error type | samples | share | how it is created |
|---|---|---|---|
| syntax_error | 18,979 | 30.5% | misspelled keyword, missing parenthesis, unterminated string, ... |
| invalid_table | 18,412 | 29.6% | a table name is replaced by a name that does not exist |
| invalid_column | 18,171 | 29.2% | a column name is replaced by a name that does not exist |
| wrong_join | 4,874 | 7.8% | ON condition removed, ambiguous or mistyped join column, wrong alias |
| missing_group_by | 1,717 | 2.8% | GROUP BY removed, or a plain column added that is not grouped |

Real SQLSTATE codes per type:

| error type | SQLSTATE: count |
|---|---|
| syntax_error | 42601: 18,979 |
| invalid_table | 42P01: 18,412 |
| invalid_column | 42703: 18,171 |
| wrong_join | 42702: 1,438, 42883: 1,559, 42P01: 1,877 |
| missing_group_by | 42803: 1,717 |

Note: wrong_join can return 42P01, the same SQLSTATE as invalid_table. They are separated by the
error message ("missing FROM-clause entry" means a wrong join).

## 6. Statistics

- Samples: **62,153** from **3,224** distinct valid source queries and **157** databases
  (about 19 samples per source query).
- Class balance: the largest class is **11.1 times** bigger than the smallest one.

| error type | train | test |
|---|---|---|
| syntax_error | 16,742 | 2,237 |
| invalid_table | 16,242 | 2,170 |
| invalid_column | 16,049 | 2,122 |
| wrong_join | 4,322 | 552 |
| missing_group_by | 1,529 | 188 |

The file `error_dataset_balanced.csv` (made by step6_report.py) keeps at most 5,000 samples per type.

## 7. Quality checks

- Rule-based detector (`rule_engine.py`): accuracy **100.00%** on all samples and
  **100.00%** on the test split. This only shows that the labels are consistent with the
  real PostgreSQL errors, because the labels come from the same SQLSTATE codes. It is not a hard benchmark.
- Verifier (`verifier.py`): every sample in this file has fix_verified = True. In a random re-run of 2,000 broken queries,
  2,000 produced the same error type again.
- Unit tests: `test_mutations.py` and `test_event_simulator.py`.

## 8. Intended use

Training and evaluating models that detect, classify and fix SQL errors, and feeding the
streaming data pipeline of this project.

## 9. Limitations (please read)

- **Errors are synthetic.** They are made by rules, not written by real users, so the mix of
  mistakes is not the real-world mix.
- **Imbalanced classes** (section 6). Use the balanced file or class weights when training.
- **Many samples share one source query.** Do not split randomly by sample. Use the provided
  train/test split, which separates databases.
- **Only PostgreSQL and mostly small Spider databases.** Results may not transfer to other dialects or to large schemas.
- 25 source queries did not run on PostgreSQL and were left out (SQLSTATE counts: 42883: 25). They are listed with their real error messages in source_failures.csv.
- Some column types were widened when loading (section 3), so a few tables differ slightly from the original schema.
- The question describes what the query should do, not what is wrong with it.
