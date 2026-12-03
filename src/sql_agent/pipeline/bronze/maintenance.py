"""Delta maintenance: OPTIMIZE (compaction) and VACUUM with file size metrics.

Owner: member 3
"""
from __future__ import annotations

import logging

from sql_agent.pipeline.bronze import settings
from sql_agent.pipeline.bronze.spark_session import build_spark_session

log = logging.getLogger(__name__)


def _table_stats(delta_table) -> dict[str, int]:
    """Return file count and total size in bytes from Delta table detail."""
    row = delta_table.detail().select("numFiles", "sizeInBytes").collect()[0]
    return {"num_files": int(row["numFiles"]), "size_bytes": int(row["sizeInBytes"])}


def run_maintenance(
    table_path: str | None = None,
    retention_hours: int | None = None,
) -> dict[str, dict[str, int]]:
    """Run Delta OPTIMIZE and VACUUM on the Bronze table and return before/after file stats."""
    from delta.tables import DeltaTable

    target = table_path or settings.BRONZE_TABLE_PATH
    hours = settings.VACUUM_RETENTION_HOURS if retention_hours is None else retention_hours

    spark = build_spark_session("sql-agent-bronze-maintenance")
    spark.sparkContext.setLogLevel("WARN")

    dt = DeltaTable.forPath(spark, target)
    before = _table_stats(dt)
    dt.optimize().executeCompaction()
    after_optimize = _table_stats(dt)
    dt.vacuum(hours)
    after_vacuum = _table_stats(dt)

    result = {
        "before": before,
        "after_optimize": after_optimize,
        "after_vacuum": after_vacuum,
    }
    log.info("Bronze maintenance on %s: %s", target, result)
    return result


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    run_maintenance()
