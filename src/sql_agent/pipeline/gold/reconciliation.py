"""Reconciliation: compares Gold totals with a manual calculation.

Owner: member 6

For every day in the fact DataFrame, the totals computed in Spark from Silver (total queries,
failed queries, fixed queries) must equal the same totals read back from PostgreSQL
(view gold_daily_summary). Any difference is listed.
"""


def reconcile(fact_df, dsn):
    from sql_agent.pipeline.gold.aggregations import daily_totals
    from sql_agent.pipeline.gold.load_postgres import connect

    expected = {
        r["full_date"]: (r["total_queries"], r["failed_queries"], r["fixed_queries"])
        for r in daily_totals(fact_df).collect()
    }
    if not expected:
        return {"ok": True, "days_checked": 0, "mismatches": []}

    with connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT full_date, total_queries, failed_queries, fixed_queries "
            "FROM gold_daily_summary WHERE full_date = ANY(%s)",
            (list(expected),),
        )
        actual = {row[0]: tuple(int(v) for v in row[1:]) for row in cur.fetchall()}

    mismatches = [
        {"date": str(day), "silver": exp, "postgres": actual.get(day)}
        for day, exp in sorted(expected.items())
        if actual.get(day) != tuple(int(v) for v in exp)
    ]
    return {"ok": not mismatches, "days_checked": len(expected), "mismatches": mismatches}


def main():
    """Re-check the last Gold load: python -m sql_agent.pipeline.gold.reconciliation"""
    from sql_agent.pipeline.gold.aggregations import GOLD_FACT_PATH, PG_DSN
    from sql_agent.pipeline.silver.clean_job import create_spark

    spark = create_spark()
    result = reconcile(spark.read.format("delta").load(GOLD_FACT_PATH), PG_DSN)
    print(result)
    spark.stop()
    if not result["ok"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
