"""Run the Silver job twice and check that the result does not change.

Owner: member 4
Status: DONE

This check needs Spark and MinIO, so it is a script and not a CI test.
Run it from the project root with Docker running:

    python tests/integration/check_silver_idempotency.py
"""