"""Data quality on the mined pairs. Failing pairs go to quarantine.

Owner: member 5

A pair is rejected (with a reason) when:
- fix_before_error: the fix happened before the error
- same_sql: the "fix" is the same text as the failed query
- bad_similarity: similarity is missing or outside 0..1
- missing_sql: one of the two SQL texts is empty
- duplicate_error: the same failed query has more than one pair
"""


def split_pair_quality(pairs):
    """Returns (good_pairs, quarantined_pairs_with_reason)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    per_error = Window.partitionBy("error_event_id").orderBy(
        F.col("fix_ts").asc_nulls_last(), F.col("fix_event_id").asc_nulls_last()
    )
    annotated = pairs.withColumn("_n", F.row_number().over(per_error))
    reason = (
        F.when(
            F.coalesce(F.trim("error_sql_masked"), F.lit("")).eqNullSafe("")
            | F.coalesce(F.trim("fix_sql_masked"), F.lit("")).eqNullSafe(""),
            "missing_sql",
        )
        .when(F.col("fix_ts") < F.col("error_ts"), "fix_before_error")
        .when(F.col("error_sql_masked") == F.col("fix_sql_masked"), "same_sql")
        .when(F.col("similarity").isNull() | (F.col("similarity") < 0) | (F.col("similarity") > 1),
              "bad_similarity")
        .when(F.col("_n") > 1, "duplicate_error")
    )
    annotated = annotated.withColumn("quarantine_reason", reason).drop("_n")
    good = annotated.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")
    bad = annotated.filter(F.col("quarantine_reason").isNotNull())
    return good, bad
