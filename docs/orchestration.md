# Orchestration

## The pipeline

`PL_BankDailyLoad` is a Fabric **Data Pipeline**, not a cron job. Cron can start
something; it cannot know that step 3 failed, retry step 3 without redoing 1 and 2, or
stop a second run starting on top of the first.

```
PL_BankDailyLoad
├── Bronze ingest      TridentNotebook -> 10_BronzeIngest      retry 1, timeout 2h
├── Silver conform     TridentNotebook -> 20_SilverConform     retry 1   (on success)
├── Gold dimensions    TridentNotebook -> 30_GoldDimensions    retry 1   (on success)
├── Gold facts         TridentNotebook -> 40_GoldFacts         retry 1   (on success)
└── Quality gate       TridentNotebook -> 50_QualityScorecard  retry 0   (on success)
```

Dependencies are `Succeeded` conditions, so a failure stops the chain rather than letting
downstream steps rebuild on broken input. `retry: 1` on the four load steps is safe
**only because they are idempotent** - that is the whole reason orchestration works.

### The gate

`50_QualityScorecard` raises a `RuntimeError` naming the failing checks when any of the
eleven assertions fails. The pipeline therefore goes red *before* the semantic model
serves wrong numbers. Three exits: green run, red gate, red load. There is no path where
bad data silently publishes.

### Why the generator is not in the pipeline

`01_GenerateExtracts` simulates the source system. It is setup for a demo, not a
production step, so it is excluded. A real deployment would have this step be the
core-banking extract landing in `Files/landing`.

## Incremental design

The notebook checkpoints at **partition granularity** in `ctl.ingest_checkpoints`:

| entity | checkpoint key |
|---|---|
| customers, accounts, cards, balances, disputes, transactions | `extract_date` |
| merchants, transactions_corrections | `(static)` - loaded once |

"It has been loaded" means *this partition has been ingested*, not *this file has been
ingested*. That distinction is the subject of the next section.

## Postmortem: the idempotency guard that failed open

**Symptom.** The first pipeline run completed bronze and silver, then failed on gold
dimensions. Reading `ctl.ingest_log` showed every entity had loaded its **full** row
count a second time:

```
transactions   490,687 rows on 2026-12-11
transactions   490,687 rows on 2026-12-14   <- should have been 0
```

Bronze held 981,374 transaction rows against 486,413 distinct ids, and 60,888 account
rows for 16 landing partitions.

**Diagnosis.** The original guard keyed on `_source_file` - the physical parquet
filename. Spark names files `part-00000-<uuid>.c000.snappy.parquet`, so regenerating the
landing zone produced entirely new names for identical data. The diagnostic showed two
different filenames for the same `extract_date`:

```
accounts/extract_date=2026-09-30/part-00006-39ab3dc8-....parquet   <- generation 1
accounts/extract_date=2026-09-30/part-00006-785b7d31-....parquet   <- generation 2
```

The anti-join matched nothing, so every file looked new.

**Why nothing caught it.** Both `50_QualityScorecard` and the silver layer were doing
their jobs:

- silver deduplicates on business key, so the duplicate rows disappeared silently
- `transaction_rows_reconcile` compares silver against *distinct* bronze ids, which was
  unchanged
- `quarantine_within_tolerance` is a percentage, so a larger denominator passes more easily

That is the lesson worth keeping: **a guard that fails open is worse than no guard,
because the layer beneath it absorbs the evidence.**

**Fix.**

1. Checkpoint on the partition (`extract_date`), which is the business unit of an
   extract and survives any physical rewrite.
2. The notebook self-heals: if a partition has more than one ingestion generation, it
   keeps the newest and rewrites the table.
3. Bootstrap from existing history so a fresh checkpoint does not re-load.
4. Assert the invariant downstream - `no_partition_loaded_twice` on
   `ctl.ingest_checkpoints` - so a regression fails the gate instead of hiding.

**What I would change earlier.** I trusted the file name because it *is* unique per
file. It is not stable per *content*, and only stability per content makes a checkpoint
meaningful. Test an idempotency guard by re-running after the source changes, not by
re-running against the same source.

## Backfill

Backfill is a pipeline parameter, not a code edit. Because every step is idempotent and
partition-keyed, re-processing a date range means deleting the affected checkpoints and
re-running:

```sql
DELETE FROM ctl.ingest_checkpoints
WHERE entity = 'transactions' AND checkpoint_key BETWEEN '2026-08-01' AND '2026-08-31';
```

The next run re-ingests those partitions and the downstream layers rebuild from them.

## Scheduling

The trigger is a schedule (daily, off-peak). The stronger pattern - and what I would do
next - is an **event trigger** on file arrival, with the clock only as a safety net:

- a clock trigger re-runs when there is nothing new (wasted compute)
- a clock trigger stays stale when the extract is late, and nothing alarms

Data-triggered is later than time-triggered, and it is the difference between a schedule
and a service.
