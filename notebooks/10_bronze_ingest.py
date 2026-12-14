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
# Append-only ingest of the landing zone into `bronze.*`, checkpointed at **partition
# granularity**.
#
# ## Why the checkpoint is a partition, not a file
#
# The first version keyed the checkpoint on `_source_file` — the physical parquet name.
# That looks correct and is not. Spark writes `part-00000-<uuid>.c000.snappy.parquet`,
# so **rewriting the landing zone produces entirely new names for identical data**. After
# the source was re-generated, the anti-join matched nothing, every file looked new, and
# bronze quietly doubled:
#
# ```
# bronze.transactions  981,374 rows  vs  486,413 distinct transaction_id
# bronze.accounts       60,888 rows  for 16 landing partitions
# ```
#
# Every downstream check stayed green, because silver deduplicates on the business key.
# That is the dangerous shape: an idempotency guard that fails *open*, hidden by a
# self-healing layer below it.
#
# The stable unit of ingestion is the **partition** (`extract_date`), because that is the
# business meaning of a landing extract. "Have I loaded the 2026-09-30 account snapshot?"
# survives any number of physical rewrites. `ctl.ingest_checkpoints` records it.
#
# ## Self-healing
#
# If bronze holds more than one generation for a partition, the notebook keeps the newest
# and rewrites the table, so re-running this notebook repairs the damage rather than
# preserving it.
#
# ## Other behaviour
#
# - **Schema drift:** the transaction extract gains `device_type` from 2026-07.
#   `mergeSchema` keeps the pipeline green and back-fills `null` for earlier files.
# - **Audit:** every run writes to `ctl.ingest_log`.
# - `50_QualityScorecard` asserts the invariant, so a regression turns the pipeline red.

# CELL ********************

import uuid

from pyspark.sql import Window
from pyspark.sql import functions as F

LANDING = "Files/landing"
STATIC = "(static)"

for schema in ["bronze", "silver", "gold", "ctl"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

batch_id = str(uuid.uuid4())

spark.sql("""
CREATE TABLE IF NOT EXISTS ctl.ingest_checkpoints (
    entity         STRING,
    checkpoint_key STRING,
    rows_loaded    BIGINT,
    batch_id       STRING,
    loaded_at      TIMESTAMP
) USING DELTA
""")

print("batch:", batch_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Helpers

# CELL ********************

def source_file_col():
    return F.regexp_extract(F.input_file_name(), r"Files/landing/(.*)$", 1)


def existing_table(name):
    """Return the table, or None if it does not exist (avoids catalog introspection)."""
    try:
        df = spark.table(name)
        df.limit(1).collect()
        return df
    except Exception:
        return None


def loaded_keys(entity):
    return {r[0] for r in spark.table("ctl.ingest_checkpoints")
                          .filter(F.col("entity") == entity)
                          .select("checkpoint_key").collect()}


def record(entity, per_key):
    if not per_key:
        return
    (spark.createDataFrame(
        [(entity, k, int(n), batch_id) for k, n in per_key.items()],
        ["entity", "checkpoint_key", "rows_loaded", "batch_id"])
     .withColumn("loaded_at", F.current_timestamp())
     .write.mode("append").saveAsTable("ctl.ingest_checkpoints"))


def key_expr(df):
    """Partitioned extracts checkpoint per extract_date; reference data checkpoints once."""
    return F.col("extract_date").cast("string") if "extract_date" in df.columns else F.lit(STATIC)


def repair_generations(current, key_col):
    """Keep only the newest ingestion generation per partition."""
    generations = (current.select(key_col.alias("_k"), "_ingest_ts")
                          .distinct()
                          .groupBy("_k").count()
                          .filter("count > 1").count())
    if not generations:
        return current, 0
    window = Window.partitionBy(key_col)
    repaired = (current.withColumn("_newest", F.max("_ingest_ts").over(window))
                       .filter(F.col("_ingest_ts") == F.col("_newest"))
                       .drop("_newest"))
    return repaired, generations


def bootstrap(entity, current, key_col):
    if loaded_keys(entity):
        return 0
    keys = [r[0] for r in current.select(key_col.alias("_k")).distinct().collect()]
    record(entity, {k: 0 for k in keys})
    return len(keys)


def ingest(entity, path, cast=None):
    target = f"bronze.{entity}"
    landing = (spark.read.option("mergeSchema", "true").parquet(path)
               .withColumn("_source_file", source_file_col()))
    if cast:
        landing = cast(landing)

    current = existing_table(target)
    if current is not None:
        repaired_df, generations = repair_generations(current, key_expr(current))
        if generations:
            repaired_df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
            print(f"{entity:<26} repaired {generations} partitions with multiple generations")
            current = spark.table(target)
        seeded = bootstrap(entity, current, key_expr(current))
        if seeded:
            print(f"{entity:<26} checkpoint seeded with {seeded} existing partitions")

    done = loaded_keys(entity)
    if done:
        landing = landing.filter(~key_expr(landing).isin(list(done)))

    landing = (landing.withColumn("_ingest_ts", F.current_timestamp())
                      .withColumn("_batch_id", F.lit(batch_id)))

    per_key = {r[0]: int(r[1]) for r in landing.groupBy(key_expr(landing).alias("_k")).count().collect()}
    rows = sum(per_key.values())
    if rows:
        landing.write.mode("append").option("mergeSchema", "true").saveAsTable(target)
        record(entity, per_key)
    print(f"{entity:<26} +{rows:>8,} rows across {len(per_key)} partitions")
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
# Bronze keeps the raw string and adds a parsed decimal — the parse happens once, at the
# edge, instead of being repeated by every downstream consumer.

# CELL ********************

def cast_corrections(df):
    return (df
            .withColumn("amount_raw", F.col("amount"))
            .withColumn("amount", F.regexp_replace(F.regexp_replace(F.col("amount"), r"\.", ""), ",", ".").cast("double")))


loaded["transactions_corrections"] = ingest(
    "transactions_corrections", f"{LANDING}/transactions_corrections", cast=cast_corrections)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Audit log and checkpoint state

# CELL ********************

log_rows = [(entity, batch_id, rows) for entity, rows in loaded.items()]
(spark.createDataFrame(log_rows, ["entity", "batch_id", "rows_loaded"])
      .withColumn("logged_at", F.current_timestamp())
      .write.mode("append").saveAsTable("ctl.ingest_log"))

display(spark.table("ctl.ingest_log").orderBy(F.desc("logged_at")).limit(20))
display(spark.sql("""
    SELECT entity, COUNT(*) AS partitions_tracked
    FROM ctl.ingest_checkpoints
    GROUP BY entity
    ORDER BY entity
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
