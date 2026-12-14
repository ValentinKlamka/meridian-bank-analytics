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

# # 30 · Gold dimensions
#
# Star-schema dimensions with surrogate keys.
#
# - `dim_customer` and `dim_account` are **slowly changing dimensions (type 2)** built
#   from the monthly snapshots: a change in any tracked attribute opens a new version,
#   and the previous version closes the day before.
# - The first version of each member is back-dated to 1900-01-01 so transactions
#   before the first extract still resolve to a member.
# - Versions are cut with `row_number()` over (key, version) instead of a `groupBy`
#   aggregate, so every carried attribute comes along without an explicit list.
# - `dim_date` is a calendar table; `dim_merchant` carries MCC category and the
#   planted ring flag.

# CELL ********************

from pyspark.sql import Window
from pyspark.sql import functions as F

ONE = F.lit(1)


def scd2(df, key, tracked):
    """Collapse monthly snapshots into type-2 versions.

    `tracked` attributes open a new version when they change; everything else is
    carried on the first row of the version.
    """
    w = Window.partitionBy(key).orderBy("snapshot_date")
    change = None
    for c in tracked:
        cond = F.lag(F.col(c)).over(w) != F.col(c)
        change = cond if change is None else (change | cond)

    v = (df
         .withColumn("_changed", F.coalesce(change, F.lit(False)) | F.lag(F.col(key)).over(w).isNull())
         .withColumn("_version", F.sum(F.col("_changed").cast("int")).over(w)))

    w_first = Window.partitionBy(key, "_version").orderBy("snapshot_date")
    v = v.withColumn("_rn", F.row_number().over(w_first)).filter("_rn = 1").drop("_rn")

    w2 = Window.partitionBy(key).orderBy("_version")
    return (v
            .withColumn("valid_to", F.date_sub(F.lead("snapshot_date").over(w2), 1))
            .withColumn("valid_from",
                        F.when(F.col("_version") == 1, F.lit("1900-01-01").cast("date"))
                         .otherwise(F.col("snapshot_date")))
            .withColumn("is_current", F.col("valid_to").isNull()))


def add_sk(df, key, sk_name):
    """Deterministic surrogate key: ordered by natural key, then version."""
    return df.withColumn(sk_name, F.row_number().over(Window.partitionBy(ONE).orderBy(key, "_version")))


def write_dim(df, name):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(name)
    print(f"{name:<22} {df.count():>8,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_date

# CELL ********************

dim_date = spark.sql("""
    SELECT CAST(date_format(d, 'yyyyMMdd') AS INT) AS date_key,
           d                                        AS date,
           date_format(d, 'EEEE')                   AS day_name,
           dayofweek(d)                             AS day_of_week,
           month(d)                                 AS month,
           date_format(d, 'MMMM')                   AS month_name,
           quarter(d)                               AS quarter,
           year(d)                                  AS year,
           CASE WHEN dayofweek(d) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend
    FROM (SELECT explode(sequence(to_date('2025-01-01'), to_date('2026-12-31'), interval 1 day)) AS d)
""")
write_dim(dim_date, "gold.dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_customer — SCD2

# CELL ********************

cust_snap = spark.table("silver.customers").withColumn("snapshot_date", F.to_date("extract_date"))

v = scd2(cust_snap, "customer_id",
         ["segment", "risk_rating", "country", "city", "region", "kyc_status"])
v = add_sk(v, "customer_id", "customer_sk")

dim_customer = v.select(
    "customer_sk", "customer_id", "customer_display_name", "region", "country", "city",
    "segment", "risk_rating", "kyc_status", "annual_income", "branch_code", "onboarding_date",
    "valid_from", "valid_to", "is_current", F.col("_version").alias("version"))
write_dim(dim_customer, "gold.dim_customer")
print(f"  {dim_customer.select('customer_id').distinct().count():,} distinct customers")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_account — SCD2

# CELL ********************

acct_snap = spark.table("silver.accounts").withColumn("snapshot_date", F.to_date("extract_date"))

a = scd2(acct_snap, "account_id",
         ["status", "credit_limit", "interest_rate", "overdraft_limit", "branch_code"])
a = add_sk(a, "account_id", "account_sk")

dim_account = a.select(
    "account_sk", "account_id", "customer_id", "product", "currency", "branch_code", "status",
    "interest_rate", "credit_limit", "overdraft_limit", "monthly_fee", "opened_date",
    "valid_from", "valid_to", "is_current", F.col("_version").alias("version"))
write_dim(dim_account, "gold.dim_account")
print(f"  {dim_account.select('account_id').distinct().count():,} distinct accounts")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## dim_merchant

# CELL ********************

m = spark.table("silver.merchants")
dim_merchant = (m
    .withColumn("merchant_sk", F.row_number().over(Window.partitionBy(ONE).orderBy("merchant_id")))
    .select("merchant_sk", "merchant_id", "merchant_name", "mcc", "mcc_description", "category",
            "country", "city", "onboarding_date", "ring"))
write_dim(dim_merchant, "gold.dim_merchant")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
