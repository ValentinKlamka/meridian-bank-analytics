# dbt project — silver and gold as SQL

This is the **transformation layer implemented in dbt**, as an alternative to the
PySpark notebooks `20_SilverConform` / `30_GoldDimensions` / `40_GoldFacts`.

The point is not that one is better. It is that **the contracts are the same**, so the
tool is an implementation detail:

| Contract | PySpark | dbt |
|---|---|---|
| Dedupe on business key | `row_number()` over `_ingest_ts` | `row_number()` over `_ingest_ts` |
| SCD2 validity windows | window functions | window functions |
| Facts join dimensions **as of the event date** | range join on `valid_from`/`valid_to` | same |
| Quality is a gate, not a report | notebook raises | `dbt test` fails the job |

## Division of labour

```
bronze        PySpark notebook 10        (ingestion needs Spark: file discovery,
                                          schema drift, mergeSchema)
   |
silver        dbt staging models          (set-based SQL, tested, documented)
gold          dbt mart models             (star schema, tested, documented)
```

Ingestion stays in Spark because it deals with files and schema evolution.
Transformation moves to dbt because it is relational and benefits from lineage,
tests and docs.

## Status — read this before running

**Authored, not yet executed.** dbt needs a write target, and there is no credentials
path in this environment:

1. A **Fabric Warehouse** item in the workspace (the Lakehouse SQL analytics endpoint
   is **read-only**, so dbt cannot build there).
2. A **service principal** with Contributor on the workspace — `dbt-fabric` authenticates
   with `ActiveDirectoryServicePrincipal`.

Neither exists here. The models are therefore written against the documented Fabric
Warehouse behaviour and have **not** been through `dbt run` yet. Treat this as a
reference implementation, not a green build.

Once those exist:

```bash
pip install dbt-fabric
export FABRIC_SQL_SERVER="<workspace-id>.datawarehouse.fabric.microsoft.com"
export FABRIC_WAREHOUSE="BankWarehouse"
export AZURE_TENANT_ID=... AZURE_CLIENT_ID=... AZURE_CLIENT_SECRET=...

cp profiles.example.yml profiles.yml
dbt debug          # verify the connection before anything else
dbt run --select staging
dbt test
dbt run --select marts
dbt test
dbt docs generate && dbt docs serve
```

## Cross-database reads

Staging models read bronze straight from the lakehouse using Fabric's cross-database
queries within a workspace:

```sql
select * from BankLakehouse.bronze.transactions
```

That is why `_sources.yml` declares `database: BankLakehouse` and `schema: bronze`.

## What is included

| File | Purpose |
|---|---|
| `models/staging/_sources.yml` | bronze sources + freshness expectations |
| `models/staging/stg_transactions.sql` | dedupe, type repair, issuer corrections |
| `models/marts/dim_customer.sql` | SCD2 dimension, back-dated first version |
| `models/marts/fact_disputes.sql` | dispute grain, as-of customer attribution |
| `models/marts/_marts.yml` | tests: unique, not null, accepted values, relationships |
| `tests/assert_scd2_no_overlap.sql` | the check that matters — overlapping versions |

The remaining marts (`dim_account`, `dim_merchant`, `dim_date`,
`fact_transactions`, `fact_balance_snapshot`) follow exactly the same patterns and are
deliberately not duplicated here.

## Why the tests are the interesting part

`schema.yml` tests are declarative contracts. The two that catch real SCD2 rot:

```yaml
- name: customer_sk
  tests: [unique, not_null]
```

and `tests/assert_scd2_no_overlap.sql`, which fails the build when two versions of the
same customer claim the same day. Those are the same two assertions
`50_QualityScorecard` makes in Spark — which is the point: the contract outlives the tool.
