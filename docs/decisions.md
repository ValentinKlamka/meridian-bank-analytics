# Design decisions

Each record states the decision, the reasoning, and the point at which it would flip.
A trade-off you can name is a trade-off you chose.

## ADR-001 - Silver is recomputed from bronze, not merged

**Decision.** `20_SilverConform` rebuilds every silver table from bronze on each run.

**Reasoning.** At roughly 490k transactions the rebuild costs seconds. It is idempotent
by construction, which removes a whole class of defects: partial writes, duplicate rows
on retry, late-arriving updates, and out-of-order merges. Bronze stays replayable, so
nothing is lost by discarding silver.

**When this flips.** Around 100x volume, or once bronze spans several years. The
replacement is a `MERGE` on the business key with a high-water mark on `_ingest_ts`.

## ADR-002 - Surrogate keys from row_number()

**Decision.** Dimension surrogate keys are assigned with `row_number()` over the
natural key inside the gold build.

**Reasoning.** Deterministic for a full rebuild, needs no extra infrastructure, and
keeps the pipeline reproducible from code alone.

**Known weakness.** A partial reload renumbers keys, so anything else holding a key
breaks. Persisted identity columns or a stable key-mapping table would fix it. This is
the first thing I would change, and it is worth saying out loud before someone else
finds it.

## ADR-003 - First SCD2 version is back-dated to 1900-01-01

**Decision.** The earliest version of each customer and account starts at 1900-01-01
rather than at the first extract date.

**Reasoning.** Activity can precede the first snapshot we hold. Back-dating means the
as-of join always resolves a member instead of dropping the row into the orphan report.

**Cost.** "Customer since" style questions must ignore the sentinel. Documented so that
nobody mistakes 1900 for real data.

## ADR-004 - PII is hashed at silver, not masked at the report

**Decision.** Names are masked and email/phone are SHA-256 hashed in silver. Gold never
receives identifying values.

**Reasoning.** A column that never reaches gold cannot leak through a report, an
export, or a Copilot prompt. Hashing rather than removing keeps joins working, because
the hash is deterministic.

**Limitation.** A deterministic hash over a low-entropy value (a phone number) is
reversible with a rainbow table. A keyed HMAC with the key in Key Vault is the correct
production answer; this dataset is synthetic.

## ADR-005 - Facts join dimensions as of the event date

**Decision.** `fact_transactions` and `fact_balance_snapshot` join to the dimension
version whose validity window contains the event date, not to the current row.

**Reasoning.** Dimensions are historised precisely so attribution stays true. A
January transaction belongs to January's segment; otherwise every trend is retroactively
rewritten each time a customer changes tier.

**Cost.** The join is a non-equi join on a date range, which is harder on the optimizer
than an equi-join on a current-row key. At this volume it is not measurable.

## ADR-006 - Batch only, no streaming

**Decision.** The pipeline is batch, driven by daily and monthly extracts.

**Reasoning.** The portfolio goal was a demonstrably correct pipeline, not a demo of
latency. Fraud detection in production is a streaming problem, and adding a real-time
path here would have added a simulator, an event schema, and windowing without
improving the part being assessed.

**When this flips.** The moment "we need to see this in minutes" becomes a requirement.
The silver/gold contract would not change; only the bronze ingest would.

## ADR-007 - Quarantine rather than drop

**Decision.** Rows failing validation are written to `silver.quarantine_transactions`
with a reason. The load continues.

**Reasoning.** Dropping bad rows silently makes the reconciliation check meaningless -
you cannot tell "clean" from "quietly discarded". Quarantine keeps the count honest and
hands the failing rows to whoever owns the source.

**Guardrail.** `gold.dq_scorecard` asserts quarantine stays under 0.1% of rows, so a
broken source cannot quietly become normal.
