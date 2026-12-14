# Meridian Bank Analytics

Retail-banking transaction and dispute analytics built end-to-end in Microsoft Fabric,
prepared so that **Copilot can answer real analyst questions** about the model.

> Synthetic data, deterministic generator, planted fraud story. No real customer data.

## Architecture

```
core-banking extracts
  Files/landing/<entity>/extract_date=YYYY-MM-DD/*.parquet
        |
  01  generator     12 months of messy extracts (snapshots, drift, dupes, corrections)
        |
  10  bronze        append-only, partition-checkpointed, schema evolution
        |
  20  silver        dedupe - type repair - PII hashing - quarantine - DQ
        |
  30  gold dims     SCD2 customer/account, merchant, date
  40  gold facts    transactions, disputes, balance snapshots
        |
  50  scorecard     12 PASS/FAIL checks - raises on failure, so it is a gate
        |
  Direct Lake semantic model  ->  Copilot

  PL_BankDailyLoad  orchestrates 10 -> 20 -> 30 -> 40 -> 50, retry 2 per activity
```

| Layer | Tables |
|---|---|
| bronze | customers, accounts, cards, merchants, transactions, disputes, balances, transactions_corrections |
| silver | the same, plus `quarantine_transactions` and `dq_results` |
| gold | dim_customer, dim_account, dim_merchant, dim_date, fact_transactions, fact_disputes, fact_balance_snapshot, dq_orphans, dq_scorecard |
| ctl | ingest_log, ingest_checkpoints |

## What the pipeline handles

| Problem | Handling | Evidence |
|---|---|---|
| Re-running the loader | partition checkpoint in `ctl.ingest_checkpoints` | second run loads 0 rows |
| Re-sent files | duplicates land in bronze, collapse in silver | 4,274 duplicate transactions removed |
| Landing re-generated | checkpoint is the partition, not the file name; self-heals | repair run logged 0 rows |
| Schema drift | `device_type` only appears from 2026-07 | `mergeSchema`, earlier rows back-filled with null |
| Text numerics | corrections arrive as `1.234,56` | parsed once at the bronze edge, raw string retained |
| PII | names masked, email/phone hashed | `email_hash`, `phone_hash` in silver |
| History | SCD2 customer/account; facts joined **as of the event date** | `valid_from`/`valid_to`, one current row per member |
| Bad rows | quarantined with a reason | 0 quarantined, 0 orphan facts |

## Data model

Star schema with surrogate keys:

- `dim_customer` (SCD2), `dim_account` (SCD2), `dim_merchant`, `dim_date`
- `fact_transactions` — transaction grain, degenerate keys kept for traceability
- `fact_disputes` — dispute grain with resolution funnel and chargeback outcome
- `fact_balance_snapshot` — periodic snapshot, account-month grain

## The planted story

Twelve shell merchants onboard on MCC 5816 in late July 2026, run ~250 small
authorisations plus ~25 larger hits per day for twelve days, then stop. Disputes
arrive 1-3 days late with reason `FRD`. The signal is genuinely in the data:

```sql
SELECT m.category, COUNT(*) AS fraud_disputes, SUM(d.disputed_amount) AS disputed
FROM gold.fact_disputes d
JOIN gold.dim_merchant m ON m.merchant_sk = d.merchant_sk
WHERE d.reason_code = 'FRD' AND d.opened_date_key BETWEEN 20260801 AND 20260831
GROUP BY m.category
ORDER BY 2 DESC;
```

Expected: **Digital Services** dominates August 2026.

## Data quality

`gold.dq_scorecard` runs twelve checks and writes PASS/FAIL:

- reconciliation of silver against distinct bronze business keys
- **no landing partition ingested by more than one batch** (`no_partition_loaded_twice`)
- quarantine tolerance (<= 0.1% of rows)
- schema drift captured
- no orphan facts; every fact date resolves to `dim_date`
- SCD2: no overlapping versions, exactly one current row per member
- balance snapshot completeness (one per account per month)
- dispute integrity (resolved status implies a resolved date)
- freshness and the planted ring visible

The notebook **raises** when any check fails, which fails the `Quality gate` activity
and stops the model from being refreshed. A green scorecard is a precondition, not a
report.

## Orchestration

`PL_BankDailyLoad` is a Fabric Data Pipeline — five notebook activities chained by
`Succeeded` dependencies, `retry: 2` each. A data-quality failure is deterministic and
still fails; a transient Fabric session rejection is absorbed by the retry.

See [docs/orchestration.md](docs/orchestration.md) for the design, the incrementality
model, and the postmortem of the idempotency bug that let bronze double silently.

## dbt

`dbt/` contains the same silver/gold contracts implemented in dbt against a Fabric
Warehouse — staging models, an SCD2 mart, a fact, and schema tests. It is an
**alternative** transformation layer to the PySpark notebooks, not a dependency of
them. See [dbt/README.md](dbt/README.md) for status and how to run it.

## Performance

Measured at ~486k transactions on a trial F4 capacity:

| Step | Runtime |
|---|---|
| Bronze ingest | 74-90s |
| Silver conform | 90-91s |
| Gold dimensions | 51-82s |
| Gold facts | 62-67s |
| Quality gate | 57-60s |
| **Pipeline wall clock** | **~10 min** |

Roughly 45% of wall clock is session startup and queueing between activities. The
expensive operation in gold is the **as-of range join** in the facts — it cannot hash,
so it degrades with partitions rather than rows. At 100x volume that is the first
thing to change: pre-resolve the version key per event date so facts equi-join.

## Copilot readiness

- one business grain per fact, conformed dimensions
- surrogate keys hidden from the report view
- measures named the way an analyst would ask for them
- `dim_date` marked as the date table so "last month" resolves correctly

### Question catalog

| Question | Answers from |
|---|---|
| What was total transaction value in the last 3 months? | `Total Transaction Amount` |
| Which merchant category had the highest fraud loss in August 2026? | `Fraud Amount` by `dim_merchant[category]` |
| How has the dispute win rate changed quarter over quarter? | `Dispute Win Rate` |
| Which customer segment drives the most declined transactions? | `Declined Transaction Count` by `segment` |
| What is the average time to resolve a dispute by reason code? | `Avg Days to Resolve` |
| Which region has the highest chargeback rate? | `Chargeback Rate` by `region` |
| What is the latest ledger balance for Premier customers? | `Latest Ledger Balance` |
| Which channel handles the most transaction value? | `Total Transaction Amount` by `channel` |

## Measures to add (DAX)

```dax
Total Transaction Amount = SUM ( fact_transactions[amount] )

Transaction Count = COUNTROWS ( fact_transactions )

Approved Transaction Amount =
    CALCULATE ( [Total Transaction Amount], fact_transactions[is_approved] = TRUE )

Declined Transaction Count =
    CALCULATE ( [Transaction Count], fact_transactions[is_approved] = FALSE )

Disputed Amount = SUM ( fact_disputes[disputed_amount] )

Fraud Disputes =
    CALCULATE ( COUNTROWS ( fact_disputes ), fact_disputes[reason_code] = "FRD" )

Fraud Amount =
    CALCULATE ( SUM ( fact_disputes[disputed_amount] ), fact_disputes[reason_code] = "FRD" )

Fraud Rate % = DIVIDE ( [Fraud Disputes], [Transaction Count] )

Chargeback Loss = SUM ( fact_disputes[chargeback_amount] )

Chargeback Rate % = DIVIDE ( [Disputed Amount], [Total Transaction Amount] )

Dispute Win Rate % =
    DIVIDE (
        CALCULATE ( COUNTROWS ( fact_disputes ), fact_disputes[is_won] = TRUE ),
        COUNTROWS ( fact_disputes )
    )

Avg Days to Resolve = AVERAGE ( fact_disputes[days_to_resolve] )

Latest Ledger Balance =
    CALCULATE (
        SUM ( fact_balance_snapshot[ledger_balance] ),
        LASTNONBLANK ( dim_date[date], SUM ( fact_balance_snapshot[ledger_balance] ) )
    )
```

## Model setup (5 minutes, one-time)

1. Open `BankAnalytics` -> **Manage relationships -> Autodetect** (adds the seven
   star-schema relationships from the `*_sk` columns).
2. Mark `dim_date` as the date table on `dim_date[date]`.
3. Hide every `*_sk` column and the degenerate IDs from the report view.
4. Add the measures above.
5. Add table/column descriptions — that is what turns a model into a Copilot-ready model.

## Rebuild

Run `PL_BankDailyLoad`. Every step is idempotent, so a re-run is safe.

To rebuild by hand, run the notebooks in order:

1. `01_GenerateExtracts` (simulates the source; not part of the pipeline)
2. `10_BronzeIngest`
3. `20_SilverConform`
4. `30_GoldDimensions`
5. `40_GoldFacts`
6. `50_QualityScorecard`

## Trade-offs (deliberate, documented)

- **Silver is recomputed, not incremental.** Bronze is replayable and the volume is
  small (~490k rows). Recompute is idempotent and removes a class of merge bugs; at
  100x volume this becomes a `MERGE` on business keys.
- **Surrogate keys via `row_number()`.** Deterministic for a rebuild; a persisted
  identity column would survive partial reloads.
- **First SCD2 version is back-dated to 1900-01-01** so activity before the first
  extract still resolves to a member.
- **Snapshot facts are not additive across time.** Balance measures must select a
  period; the model exposes a latest-month measure for that reason.

See [docs/decisions.md](docs/decisions.md) for the full ADR set.
