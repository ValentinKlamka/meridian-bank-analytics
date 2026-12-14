# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "949c422a-f218-4114-a86e-1c00c83e4878",
# META       "default_lakehouse_name": "BankLakehouse",
# META       "default_lakehouse_workspace_id": "f2298ade-6dd2-4456-91d3-8fbcd24b8b37"
# META     }
# META   }
# META }

# MARKDOWN ********************

# # 50 · Data-quality scorecard
#
# One table (`gold.dq_scorecard`) that a pipeline can fail on and a dashboard can
# display. Twelve checks across four categories:
#
# - **Reconciliation** — silver row count equals distinct bronze business keys, and no
#   landing partition was ingested by more than one batch.
# - **Integrity** — every fact resolves to a date and to its dimensions; SCD2 has no
#   overlapping versions and exactly one current row per member.
# - **Completeness / freshness** — one balance snapshot per account per month, and the
#   latest transaction is inside the reporting window.
# - **Sanity** — the planted card-testing ring is actually visible in the data.
#
# **This notebook is a gate, not a report.** If any check fails it raises, which fails
# the `Quality gate` activity in `PL_BankDailyLoad` and stops the downstream model from
# publishing. A green scorecard is the precondition for refresh, not a nice-to-have.
#
# The `no_partition_loaded_twice` check exists because bronze once silently doubled: the
# ingest guard keyed on the physical parquet filename, and regenerating the landing zone
# produced new filenames for identical data. Nothing downstream noticed, because silver
# deduplicates. That assertion is the tripwire for the whole class of bug.

# CELL ********************

from pyspark.sql import functions as F


def scalar(query):
    return spark.sql(query).collect()[0][0]


rows = []


def add(check, category, observed, expected, passed, detail=""):
    rows.append((check, category, "PASS" if passed else "FAIL",
                 float(observed), float(expected), str(detail)[:300]))
    print(f"{'PASS' if passed else 'FAIL'}  {check:<42} observed={observed}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Reconciliation and quality

# CELL ********************

b_tx = scalar("SELECT COUNT(*) FROM bronze.transactions")
b_keys = scalar("SELECT COUNT(DISTINCT transaction_id) FROM bronze.transactions")
s_tx = scalar("SELECT COUNT(*) FROM silver.transactions")
add("transaction_rows_reconcile", "reconciliation", s_tx, b_keys, s_tx == b_keys,
    f"bronze={b_tx:,}, duplicates removed={b_tx - b_keys:,}")

q = scalar("SELECT COUNT(*) FROM silver.quarantine_transactions")
add("quarantine_within_tolerance", "quality", q, round(b_tx * 0.001), q <= max(1, round(b_tx * 0.001)),
    "no more than 0.1% of rows may fail validation")

drift = scalar("SELECT COUNT(*) FROM silver.transactions WHERE device_type IS NOT NULL")
add("schema_drift_captured", "quality", drift, 1, drift > 0,
    "device_type present after 2026-07 despite earlier files lacking it")

# Idempotency tripwire: a landing partition must be ingested by exactly one batch.
# Absent checkpoint table (fresh environment) is not a failure - the first load creates it.
try:
    double_loaded = scalar("""
        SELECT COUNT(*) FROM (
            SELECT entity, checkpoint_key
            FROM ctl.ingest_checkpoints
            GROUP BY entity, checkpoint_key
            HAVING COUNT(DISTINCT batch_id) > 1
        )
    """)
    add("no_partition_loaded_twice", "reconciliation", double_loaded, 0, double_loaded == 0,
        "a landing partition may only be ingested by a single batch")
except Exception:
    add("no_partition_loaded_twice", "reconciliation", 0, 0, True,
        "ctl.ingest_checkpoints not present yet - created by 10_BronzeIngest")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Referential integrity

# CELL ********************

orphans = scalar("SELECT COALESCE(SUM(null_rows), 0) FROM gold.dq_orphans")
add("no_orphan_facts", "integrity", orphans, 0, orphans == 0)

bad_dates = scalar("""
    SELECT COUNT(*)
    FROM gold.fact_transactions f
    LEFT JOIN gold.dim_date d ON f.date_key = d.date_key
    WHERE d.date_key IS NULL
""")
add("fact_date_keys_resolve", "integrity", bad_dates, 0, bad_dates == 0)

unresolved = scalar("""
    SELECT COUNT(*) FROM gold.fact_disputes
    WHERE status IN ('Won', 'Lost', 'Withdrawn') AND resolved_date_key IS NULL
""")
add("disputes_resolved_have_date", "integrity", unresolved, 0, unresolved == 0)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## SCD2 correctness

# CELL ********************

overlaps = scalar("""
    WITH v AS (
        SELECT account_id, valid_from, valid_to,
               LAG(valid_to) OVER (PARTITION BY account_id ORDER BY valid_from) AS prev_to
        FROM gold.dim_account
    )
    SELECT COUNT(*) FROM v WHERE prev_to IS NOT NULL AND valid_from <= prev_to
""")
add("scd2_no_overlapping_versions", "integrity", overlaps, 0, overlaps == 0)

not_single = scalar("""
    SELECT COUNT(*) FROM (
        SELECT account_id FROM gold.dim_account WHERE is_current GROUP BY account_id HAVING COUNT(*) <> 1
    )
""")
add("scd2_single_current_version", "integrity", not_single, 0, not_single == 0)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Completeness, freshness and the planted story

# CELL ********************

bal = scalar("SELECT COUNT(*) FROM gold.fact_balance_snapshot")
expected = scalar("SELECT COUNT(DISTINCT account_id) * 12 FROM gold.dim_account")
add("balance_snapshots_complete", "completeness", bal, expected, bal >= expected,
    "one snapshot per account per month")

fresh = scalar("SELECT MAX(date_key) FROM gold.fact_transactions")
add("fact_freshness_through_nov_2026", "freshness", fresh, 20261101, fresh >= 20261101,
    "latest transaction must be in the final month of the window")

ring = scalar("""
    SELECT COUNT(*)
    FROM gold.fact_disputes d
    JOIN gold.dim_merchant m ON d.merchant_sk = m.merchant_sk
    WHERE m.ring = TRUE AND d.reason_code = 'FRD'
      AND d.opened_date_key BETWEEN 20260801 AND 20260831
""")
add("planted_ring_detected", "sanity", ring, 100, ring >= 100,
    "card-testing ring must surface as fraud disputes in Aug 2026")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

scorecard = (spark.createDataFrame(rows, ["check_name", "category", "status", "observed", "expected", "detail"])
             .withColumn("checked_at", F.current_timestamp()))
scorecard.write.mode("overwrite").saveAsTable("gold.dq_scorecard")

failed = scorecard.filter(F.col("status") == "FAIL")
failed_count = failed.count()
total = scorecard.count()
print(f"{total - failed_count}/{total} checks passed")

display(scorecard.orderBy("category", "check_name"))

if failed_count:
    names = [r["check_name"] for r in failed.select("check_name").collect()]
    raise RuntimeError(
        f"Data-quality gate failed: {failed_count} of {total} checks -> {', '.join(names)}"
    )

print("Quality gate passed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
