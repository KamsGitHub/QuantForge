# ADR-0003: Landing zone + Bronze/Silver Delta tables with idempotent MERGEs

* Status: accepted (Milestone 1)

## Context

Provider calls are slow, rate-limited, and sometimes fail. Vendors revise history
(Yahoo re-applies split adjustments). Pipelines are re-run after failures, and must
not duplicate rows, lose rows, or overwrite newer data with older data.

## Decision

1. **Landing** (not Delta): raw JSONL per symbol per run, written atomically, with a
   manifest and a `_SUCCESS` marker. Fetching needs no Spark.
2. **Bronze**: an append-only Delta table (`delta.appendOnly=true`) holding every
   landed record. Loaded with an insert-only MERGE on `(ingest_date, run_id,
   record_hash)`. Bronze reads only the files listed in each manifest and reconciles
   the row counts per run, failing the job on any mismatch.
3. **Silver**: one row per `(provider, symbol, timeframe, bar_start_utc)`. Invalid
   rows go to a quarantine table with every reason. Within a batch the most
   recently fetched version wins (ties: `run_id`, then `record_hash`). A MERGE
   updates a silver row only when the content differs **and** the incoming version
   is newer.
4. **Provider is part of the silver key.** Choosing between vendors is a gold-layer
   decision, made explicitly.

## Alternatives considered

* *Write straight from the provider into Delta*: simpler, but couples network
  failures to table commits and loses the replayable raw artefact.
* *`mode("overwrite")` on silver*: simple and idempotent, but rewrites the whole table
  on every run and cannot protect against a stale batch replacing newer data.
* *Delta idempotent writes (`txnAppId`/`txnVersion`)*: need monotonically increasing
  versions per writer, which doesn't fit ad-hoc re-runs of older runs.

## Consequences

* Re-running any stage is safe (tested).
* Silver is "latest known". Point-in-time questions ("what did we know on date D?")
  are answered from bronze, which M2 relies on.
* An identical re-download does not rewrite silver files. Its lineage columns
  (`source_run_id`, `source_fetched_at`) point at the first fetch of that content.
* Discovered during M1: Hadoop file listing silently skips files whose names start
  with `_` or `.`. A symbol like `^GSPC` once produced `_GSPC.jsonl` and its rows
  vanished without an error. The manifest-driven read and the row-count
  reconciliation exist because of this.
