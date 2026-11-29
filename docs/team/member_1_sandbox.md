# Member 1: Data sources and sandbox

## Goal
Create the data the whole project depends on: mutated SQL errors, a safe sandbox database, and a simulator of user events.

## Your folders
- `src/sql_agent/generation/`: mutations, error capture, dataset builder, loaders, event simulator
- `src/sql_agent/sandbox/`: safe database connection and Faker seed
- `src/sql_agent/rules/`: rule engine and verifier (move from `agent.py`)
- `scripts/init_test_db.sql`: test schema and data
- `data/datasets/DATA_CARD.md`: data card

## Start here
1. Read `src/sql_agent/evaluation/synthetic.py`. The mutations already exist there; move them to `generation/mutations.py` and extend them.
2. Build `sandbox/db.py` first, because error capture depends on it.
3. Then `error_capture.py`, `dataset_builder.py`, and the rest.

## Deliverables
- Historical dataset (50k+ rows) with a data card
- SQL error generator (mutations)
- Event simulator (10 to 1000 events/s)
- Sandbox database (read-only, timeout, rollback)
- Rule engine and verifier

## Definition of done
- Unit tests for every mutation and for the malformed-event generator pass with `pytest`.
- The dataset report shows how many samples each error type has.
