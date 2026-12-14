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
# display. The checks that matter for this design:
#
# - **Reconciliation** — silver row count equals distinct business keys in bronze.
# - **Integrity** — every fact resolves to a date and to its dimensions.
# - **SCD2 correctness** — no overlapping versions, exactly one current row per member.
# - **Completeness** — one balance snapshot per account per month.
# - **Sanity** — the planted card-testing ring is actually visible in the data.
#
# Wire `PASS/FAIL` into a pipeline activity so bad loads stop before they reach the
# semantic model.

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

failed = scorecard.filter(F.col("status") == "FAIL").count()
print(f"{scorecard.count() - failed}/{scorecard.count()} checks passed")
display(scorecard.orderBy("category", "check_name"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
