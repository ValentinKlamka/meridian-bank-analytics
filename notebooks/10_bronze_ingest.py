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

# # 10 · Bronze ingestion
#
# Append-only ingest of the landing zone into `bronze.*`.
#
# **Idempotency:** each row carries `_source_file`. Files already present in the target
# table are skipped, so re-running the notebook never double-loads — except the
# deliberately re-sent files, which are *new files* and therefore legitimately land
# again (silver deduplicates them).
#
# **Schema drift:** the transaction extract gains `device_type` from 2026-07.
# `mergeSchema` keeps the pipeline green and back-fills `null` for earlier files.
#
# **Audit:** every run writes to `ctl.ingest_log`.

# CELL ********************

import uuid

from pyspark.sql import functions as F

LANDING = "Files/landing"
for schema in ["bronze", "silver", "gold", "ctl"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

batch_id = str(uuid.uuid4())
print("batch:", batch_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Ingest helpers
# `_source_file` is stored relative to the landing zone so the key is stable and readable.

# CELL ********************

def source_file_col():
    return F.regexp_extract(F.input_file_name(), r"Files/landing/(.*)$", 1)


def ingest(entity, path, cast=None):
    target = f"bronze.{entity}"
    df = (spark.read.option("mergeSchema", "true").parquet(path)
          .withColumn("_source_file", source_file_col()))
    if cast:
        df = cast(df)
    if spark.catalog.tableExists(target):
        seen = [r[0] for r in spark.table(target).select("_source_file").distinct().collect()]
        df = df.filter(~F.col("_source_file").isin(seen))
    df = df.withColumn("_ingest_ts", F.current_timestamp()).withColumn("_batch_id", F.lit(batch_id))
    rows = df.count()
    if rows:
        df.write.mode("append").option("mergeSchema", "true").saveAsTable(target)
    print(f"{entity:<26} +{rows:>8,} rows")
    return rows


entities = [
    ("customers", f"{LANDING}/customers"),
    ("accounts", f"{LANDING}/accounts"),
    ("cards", f"{LANDING}/cards"),
    ("merchants", f"{LANDING}/merchants"),
    ("disputes", f"{LANDING}/disputes"),
    ("balances", f"{LANDING}/balances"),
    ("transactions", f"{LANDING}/transactions"),
]

loaded = {entity: ingest(entity, path) for entity, path in entities}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Corrections feed
# The issuer sends restated amounts as **text** in European notation (`1.234,56`).
# Bronze keeps the raw string and adds a parsed decimal — the parse happens once, at
# the edge, instead of being repeated by every downstream consumer.

# CELL ********************

def cast_corrections(df):
    return (df
            .withColumn("amount_raw", F.col("amount"))
            .withColumn("amount", F.regexp_replace(F.regexp_replace(F.col("amount"), r"\.", ""), ",", ".").cast("double")))


loaded["transactions_corrections"] = ingest("transactions_corrections", f"{LANDING}/transactions_corrections", cast=cast_corrections)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Audit log
# One row per entity per run — the source of truth for freshness and volume checks.

# CELL ********************

log_rows = [(entity, batch_id, rows) for entity, rows in loaded.items()]
(spark.createDataFrame(log_rows, ["entity", "batch_id", "rows_loaded"])
      .withColumn("logged_at", F.current_timestamp())
      .write.mode("append").saveAsTable("ctl.ingest_log"))

display(spark.table("ctl.ingest_log").orderBy(F.desc("logged_at")).limit(20))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
