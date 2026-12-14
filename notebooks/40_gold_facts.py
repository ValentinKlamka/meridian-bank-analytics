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

# # 40 · Gold facts
#
# Fact tables joined to dimensions **as of the event date** — the detail that matters
# once dimensions are historised. A January transaction is attributed to the customer
# segment *that applied in January*, not today's.
#
# Three fact types:
# - `fact_transactions` — transaction grain, degenerate keys kept for traceability
# - `fact_disputes` — dispute grain resolved to the transaction's dimensions
# - `fact_balance_snapshot` — periodic snapshot, account-month grain
#
# Unresolvable dimension joins are counted into `gold.dq_orphans` rather than dropped.

# CELL ********************

from pyspark.sql import functions as F

SENTINEL_END = F.lit("9999-12-31").cast("date")

acc_w = (spark.table("gold.dim_account")
         .select("account_sk", "account_id",
                 F.col("customer_id").alias("acct_customer_id"),
                 F.col("valid_from").alias("acct_from"),
                 F.col("valid_to").alias("acct_to")))
cust_w = (spark.table("gold.dim_customer")
          .select("customer_sk", "customer_id",
                  F.col("valid_from").alias("cust_from"),
                  F.col("valid_to").alias("cust_to")))
mer_w = spark.table("gold.dim_merchant").select("merchant_sk", "merchant_id")

orphans = []


def write_fact(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:<30} {df.count():>9,} rows")


def orphan_check(fact, df, column):
    n = df.filter(F.col(column).isNull()).count()
    orphans.append((fact, column, int(n)))
    print(f"  orphan {column:<12} {int(n):>7,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## fact_transactions

# CELL ********************

t = (spark.table("silver.transactions")
     .withColumn("transaction_date", F.to_date("transaction_ts"))
     .alias("t"))

joined = (t
    .join(acc_w, (F.col("t.account_id") == acc_w["account_id"])
                 & (F.col("t.transaction_date") >= acc_w["acct_from"])
                 & (F.col("t.transaction_date") <= F.coalesce(acc_w["acct_to"], SENTINEL_END)), "left")
    .join(cust_w, (F.col("acct_customer_id") == cust_w["customer_id"])
                  & (F.col("t.transaction_date") >= cust_w["cust_from"])
                  & (F.col("t.transaction_date") <= F.coalesce(cust_w["cust_to"], SENTINEL_END)), "left")
    .join(mer_w, F.col("t.merchant_id") == mer_w["merchant_id"], "left"))

fact_transactions = joined.select(
    F.col("t.transaction_id").alias("transaction_id"),
    F.date_format(F.col("t.transaction_date"), "yyyyMMdd").cast("int").alias("date_key"),
    "account_sk", "customer_sk", "merchant_sk",
    F.col("t.account_id").alias("account_id"),
    F.col("acct_customer_id").alias("customer_id"),
    F.col("t.merchant_id").alias("merchant_id"),
    F.col("t.amount").alias("amount"),
    F.col("t.currency").alias("currency"),
    F.col("t.direction").alias("direction"),
    F.col("t.channel").alias("channel"),
    F.col("t.auth_result").alias("auth_result"),
    F.col("t.is_approved").alias("is_approved"),
    F.col("t.decline_reason").alias("decline_reason"),
    F.col("t.device_type").alias("device_type"))

write_fact(fact_transactions, "gold.fact_transactions")
orphan_check("fact_transactions", fact_transactions, "account_sk")
orphan_check("fact_transactions", fact_transactions, "customer_sk")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## fact_disputes

# CELL ********************

tx_keys = fact_transactions.select("transaction_id", "account_sk", "customer_sk", "merchant_sk")

fact_disputes = (spark.table("silver.disputes")
    .join(tx_keys, "transaction_id", "left")
    .select(
        "dispute_id", "transaction_id",
        F.date_format("opened_date", "yyyyMMdd").cast("int").alias("opened_date_key"),
        F.date_format("resolved_date", "yyyyMMdd").cast("int").alias("resolved_date_key"),
        "reason_code", "status", "disputed_amount", "chargeback_amount",
        "account_sk", "customer_sk", "merchant_sk",
        (F.col("status") == "Won").alias("is_won"),
        F.datediff("resolved_date", "opened_date").alias("days_to_resolve")))

write_fact(fact_disputes, "gold.fact_disputes")
orphan_check("fact_disputes", fact_disputes, "account_sk")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## fact_balance_snapshot

# CELL ********************

b = spark.table("silver.balances").alias("b")

fact_balances = (b
    .join(acc_w, (F.col("b.account_id") == acc_w["account_id"])
                 & (F.col("b.snapshot_date") >= acc_w["acct_from"])
                 & (F.col("b.snapshot_date") <= F.coalesce(acc_w["acct_to"], SENTINEL_END)), "left")
    .join(cust_w, (F.col("acct_customer_id") == cust_w["customer_id"])
                  & (F.col("b.snapshot_date") >= cust_w["cust_from"])
                  & (F.col("b.snapshot_date") <= F.coalesce(cust_w["cust_to"], SENTINEL_END)), "left")
    .select(
        F.date_format(F.col("b.snapshot_date"), "yyyyMMdd").cast("int").alias("date_key"),
        "account_sk", "customer_sk",
        F.col("b.account_id").alias("account_id"),
        F.col("b.ledger_balance").alias("ledger_balance"),
        F.col("b.available_balance").alias("available_balance")))

write_fact(fact_balances, "gold.fact_balance_snapshot")
orphan_check("fact_balance_snapshot", fact_balances, "account_sk")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Orphan report

# CELL ********************

(spark.createDataFrame(orphans, ["fact", "dimension_key", "null_rows"])
      .withColumn("checked_at", F.current_timestamp())
      .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold.dq_orphans"))

display(spark.table("gold.dq_orphans"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
