# Bronze Delta Time Travel & Compaction Demo

Owner: member 3

## Goal
Demonstrate Delta Lake Time Travel (`VERSION AS OF` / `DESCRIBE HISTORY`) and `OPTIMIZE` + `VACUUM` file compaction on `s3a://bronze/events`.

## Steps to Run (requires Docker + Spark)
1. Inspect Delta history:
   ```python
   from delta.tables import DeltaTable
   from sql_agent.pipeline.bronze.spark_session import build_spark_session
   from sql_agent.pipeline.bronze import settings

   spark = build_spark_session("time-travel-demo")
   dt = DeltaTable.forPath(spark, settings.BRONZE_TABLE_PATH)
   dt.history().select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
   ```
2. Query an earlier snapshot:
   ```python
   v0 = spark.read.format("delta").option("versionAsOf", 0).load(settings.BRONZE_TABLE_PATH)
   print("Version 0 count:", v0.count())
   ```
3. Run compaction and vacuum:
   ```bash
   python -m sql_agent.pipeline.bronze.maintenance
   ```

## Status & Observed Results (2026-12-02)
- **Passed** on local Docker stack (`s3a://bronze/events`):
  - Delta `history()` showed versions `0` and `1` (`WRITE`) before maintenance.
  - Compaction via `python3 -m sql_agent.pipeline.bronze.maintenance`:
    - **Before `OPTIMIZE`:** `12` files, `1,130,479` bytes
    - **After `OPTIMIZE`:** `1` file, `983,789` bytes (~13.0% size reduction)
    - **After `VACUUM` (168h retention):** `1` file, `983,789` bytes
