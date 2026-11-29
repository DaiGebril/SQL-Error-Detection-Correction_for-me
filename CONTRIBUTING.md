# Contributing

## Branches and pull requests
1. Pull the latest `main`.
2. Create a branch named after your part, for example `feature/silver`.
3. Commit small changes with clear messages.
4. Open a pull request into `main`. One teammate reviews it before merge.

## Shared files
`pyproject.toml`, `requirements.txt`, `docker-compose.yml`, and `schemas/query_event.schema.json` are owned by member 2. Ask them before changing these.

## Before you push
```bash
pip install -e ".[dev]"
pytest -q
```

## Never commit
- `.env` (secrets)
- `.venv/` (local environment)
- Generated data in `data/` (the folders stay, the files are ignored)
