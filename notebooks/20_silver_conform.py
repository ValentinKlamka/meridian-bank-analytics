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

# # 20 · Silver conformance
#
# Turns raw bronze into typed, deduplicated, PII-safe tables.
#
# - **Dedupe:** business key, latest ingest wins. The re-sent files land twice in
#   bronze and collapse here.
# - **Corrections:** restated amounts are joined in and override the original value.
# - **PII:** names are masked, email/phone are hashed — nothing identifying leaves
#   silver.
# - **Quarantine:** rows with no account, no timestamp or non-positive amounts are
#   isolated with a reason instead of silently dropped.
# - **Recompute:** silver is rebuilt from bronze on every run. Bronze is the
#   replayable source of truth; see `docs/decisions.md` for the trade-off.

# CELL ********************

from pyspark.sql import Window
from pyspark.sql import functions as F


def dedupe(df, keys):
    w = Window.partitionBy(*keys).orderBy(F.col("_ingest_ts").desc(), F.col("_source_file").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def overwrite(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:<28} {df.count():>9,} rows")


dq = []


def check(name, entity, failed, severity="error"):
    dq.append((name, entity, int(failed), severity))
    print(f"dq {name:<38} {int(failed):>7,} failures ({severity})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Customers and accounts

# CELL ********************

bronze_cust = spark.table("bronze.customers")
check("duplicate_customer_snapshot", "customers",
      bronze_cust.groupBy("customer_id", "extract_date").count().filter("count > 1").count(), "warn")

cust = dedupe(bronze_cust, ["customer_id", "extract_date"])
silver_customers = (cust
    .withColumn("customer_display_name", F.concat(F.substring("first_name", 1, 1), F.lit("*** "), F.col("last_name")))
    .withColumn("email_hash", F.sha2(F.col("email"), 256))
    .withColumn("phone_hash", F.sha2(F.col("phone"), 256))
    .withColumn("birth_year", F.year(F.col("date_of_birth")))
    .select("customer_id", "customer_display_name", "email_hash", "phone_hash", "birth_year",
            "region", "country", "city", "segment", "risk_rating", "kyc_status",
            F.col("annual_income").cast("double").alias("annual_income"),
            "branch_code", "onboarding_date", "extract_date"))
overwrite(silver_customers, "silver.customers")
check("customer_missing_region", "customers", silver_customers.filter(F.col("region").isNull()).count())

bronze_acct = spark.table("bronze.accounts")
acct = dedupe(bronze_acct, ["account_id", "extract_date"])
silver_accounts = (acct
    .select("account_id", "customer_id", "product", "currency", "branch_code", "status",
            F.col("opened_date").cast("date").alias("opened_date"),
            F.col("interest_rate").cast("double").alias("interest_rate"),
            F.col("credit_limit").cast("double").alias("credit_limit"),
            F.col("overdraft_limit").cast("double").alias("overdraft_limit"),
            F.col("monthly_fee").cast("double").alias("monthly_fee"),
            "extract_date"))
overwrite(silver_accounts, "silver.accounts")
check("account_unknown_customer", "accounts",
      silver_accounts.join(silver_customers.select("customer_id").distinct(), "customer_id", "left_anti").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Cards, merchants, balances

# CELL ********************

cards = dedupe(spark.table("bronze.cards"), ["card_id", "extract_date"])
silver_cards = cards.select(
    "card_id", "account_id", "card_type", "network",
    F.col("issue_date").cast("date").alias("issue_date"),
    F.col("expiry_date").cast("date").alias("expiry_date"),
    "status", F.col("contactless").cast("boolean").alias("contactless"), "extract_date")
overwrite(silver_cards, "silver.cards")

merchants = dedupe(spark.table("bronze.merchants"), ["merchant_id"])
silver_merchants = merchants.select(
    "merchant_id", F.trim("merchant_name").alias("merchant_name"), "mcc",
    "mcc_description", "category", "country", "city",
    F.col("onboarding_date").cast("date").alias("onboarding_date"),
    F.col("ring").cast("boolean").alias("ring"))
overwrite(silver_merchants, "silver.merchants")
check("merchant_missing_mcc", "merchants", silver_merchants.filter(F.col("mcc").isNull()).count(), "warn")

balances = dedupe(spark.table("bronze.balances"), ["account_id", "snapshot_date"])
silver_balances = balances.select(
    "account_id", F.col("snapshot_date").cast("date").alias("snapshot_date"),
    F.col("ledger_balance").cast("double").alias("ledger_balance"),
    F.col("available_balance").cast("double").alias("available_balance"), "currency")
overwrite(silver_balances, "silver.balances")
check("balance_unknown_account", "balances",
      silver_balances.join(silver_accounts.select("account_id").distinct(), "account_id", "left_anti").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Transactions
# Duplicate file rows collapse on `transaction_id`; issuer corrections override the
# amount; invalid rows are quarantined with a reason.

# CELL ********************

bronze_tx = spark.table("bronze.transactions")
dupe_keys = bronze_tx.groupBy("transaction_id").count().filter("count > 1").count()
check("duplicate_transaction_rows", "transactions", dupe_keys, "warn")

tx = dedupe(bronze_tx, ["transaction_id"])
corr = spark.table("bronze.transactions_corrections").select("transaction_id", F.col("amount").alias("amount_corr"))
tx = (tx.join(corr, "transaction_id", "left")
        .withColumn("amount", F.coalesce(F.col("amount_corr"), F.col("amount").cast("double")))
        .drop("amount_corr")
        .withColumn("transaction_ts", F.col("transaction_ts").cast("timestamp"))
        .withColumn("transaction_date", F.to_date("transaction_ts"))
        .withColumn("channel", F.upper(F.trim("channel")))
        .withColumn("is_approved", F.col("auth_result") == "Approved"))

bad_condition = ((F.col("amount").isNull()) | (F.col("amount") <= 0)
                 | F.col("account_id").isNull() | F.col("transaction_ts").isNull())
quarantine = (tx.filter(bad_condition)
                .withColumn("quarantine_reason",
                            F.when(F.col("account_id").isNull(), "missing account")
                             .when(F.col("transaction_ts").isNull(), "missing timestamp")
                             .otherwise("invalid amount")))
overwrite(quarantine, "silver.quarantine_transactions")
check("quarantined_transactions", "transactions", quarantine.count())

silver_transactions = tx.filter(~bad_condition).select(
    "transaction_id", "account_id", "card_id", "merchant_id", "transaction_ts", "transaction_date",
    "amount", "currency", "direction", "channel", "auth_result", "decline_reason",
    "device_type", "is_approved", "extract_date")
overwrite(silver_transactions, "silver.transactions")
check("orphan_transactions", "transactions",
      silver_transactions.join(silver_accounts.select("account_id").distinct(), "account_id", "left_anti").count())
check("transactions_missing_device_info", "transactions",
      silver_transactions.filter(F.col("device_type").isNull()).count(), "info")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Disputes and data-quality results

# CELL ********************

disputes = dedupe(spark.table("bronze.disputes"), ["dispute_id"])
silver_disputes = disputes.select(
    "dispute_id", "transaction_id",
    F.col("opened_date").cast("date").alias("opened_date"),
    "reason_code", "status",
    F.col("resolved_date").cast("date").alias("resolved_date"),
    F.col("disputed_amount").cast("double").alias("disputed_amount"),
    F.col("chargeback_amount").cast("double").alias("chargeback_amount"),
    F.col("extract_date").cast("date").alias("extract_date"))
overwrite(silver_disputes, "silver.disputes")
check("orphan_disputes", "disputes",
      silver_disputes.join(silver_transactions.select("transaction_id"), "transaction_id", "left_anti").count())
check("dispute_missing_outcome_date", "disputes",
      silver_disputes.filter((F.col("status").isin("Won", "Lost", "Withdrawn")) & F.col("resolved_date").isNull()).count(),
      "warn")

(spark.createDataFrame(dq, ["check_name", "entity", "failed_rows", "severity"])
      .withColumn("checked_at", F.current_timestamp())
      .write.mode("overwrite").saveAsTable("silver.dq_results"))

display(spark.table("silver.dq_results").orderBy(F.desc("failed_rows")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
