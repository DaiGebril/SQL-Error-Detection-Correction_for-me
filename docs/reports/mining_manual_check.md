# Mining check (100 pairs)

Owner: member 5. Status: automatic check done; the 100-pair sheet is ready for a human check.

## Method

- **Data:** 20,000 events from the event simulator (`scripts/run_local_pipeline.py`, seed 42), run through
  the real Bronze parsing and quality, Silver cleaning, sessions (30-minute gap) and mining code.
  The simulator sends failed queries with their real PostgreSQL SQLSTATE and message.
- **Mining rule** (`src/sql_agent/pipeline/mining.py`): a failed query is paired with a later successful
  query of the same user, in the same session and database, within 30 minutes, when the fingerprint is the
  same or the masked SQL similarity (1 - Levenshtein / longer length) is at least 0.6. The best candidate
  wins (fingerprint, then highest similarity, then earliest).
- **Ground truth:** in the simulator, a failed query and its fix share the same client `session_id`
  (the `error_then_fix` scenario). The mining code does not use that id, so it can be used to check the result.
  - precision = pairs whose two events share the client session / all pairs
  - recall = failed queries that have a later fix in their client session and were paired with it
- **Sample for a human check:** 100 random pairs in `mining_manual_check_sample.csv`
  (masked SQL only). Columns `human_check` and `notes` are empty for the team to fill in.

## Results

| Metric | Value |
|---|---:|
| Events / Silver rows | 20,000 / 18,597 |
| Sessions | 200 |
| Failed queries | 8,713 |
| Pairs found | 5,620 (5,351 Levenshtein, 269 fingerprint) |
| Pairs quarantined by quality rules | 0 |
| **Precision (automatic)** | **98.6%** (5,544 / 5,620) |
| **Recall (automatic)** | **99.9%** (5,544 / 5,550) |

Failed queries without a pair (about 3,100) are mostly the simulator's `error_only` scenario: the user never
fixed the query, so no pair is the right answer.

In the 100-pair sample, the automatic check marks 96 as correct and 4 as wrong (rows 7, 21, 82, 99).
Reading those 4:
- Rows 21, 82 and 99 are real fixes (`SELECT SELECT` -> `SELECT`, `name_x` -> `name`, a typo in a column).
  The same user ran the same broken query in two scenarios, so the fix came from the other client
  session. The automatic check counts them wrong, but they are correct.
- Row 7 is a real mistake: a query with the typo `alary` was paired with a different query on the same
  table (similarity 0.88), because the user's real fix was not in the session.

So the sample has about 99 correct pairs out of 100. The automatic precision (98.6%) slightly
underestimates the real one. Most real mistakes have a low similarity: the 76 flagged pairs have
an average similarity of 0.79, against more than 0.9 for typical fixes.

## Conclusion

- The rule is precise on this data. Raising `MINING_MIN_SIMILARITY` to 0.8 would remove most of the
  remaining wrong pairs, but it would also lose fixes that change more of the query.
- These numbers come from simulated users, who fix their query within seconds and run one query
  at a time. Real users mix tasks inside one session, so expect lower precision on real traffic.
  The team should fill in `human_check` for the 100 rows and report the human precision.
