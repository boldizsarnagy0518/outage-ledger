# Data model

Layers: raw files → bronze (records as received) → silver (judged, ordered) → gold (answers).
Every row down to `notice_claim` keeps `source_file` and `source_row`, so any answer can be traced to one stored API response. All timestamps are UTC.

## Tables

| Table | One row is | Key |
|---|---|---|
| `raw_response` | one stored API response | `source_file` |
| `bronze_remit`, `bronze_b1610` | one record as received, as JSON text | `source_file, source_row` |
| `quarantine` | one rejected record, with all reasons and its JSON | `source_file, source_row` |
| `duplicate_record` | one repeated record, with the address of the kept one | `source_file, source_row` |
| `load_audit` | one file: received = accepted + quarantined + duplicates | `source_file` |
| `bm_unit` | one generating unit (today's list, no history) | `bm_unit` |
| `notice_publication` | one published version of a notice, with `known_from`, `known_to`, `claim_use` | `publication_id` |
| `notice_claim` | one MW step that a publication declares | `publication_id, event_from` |
| `notice_change` | what a publication changed against the one before | `publication_id` |
| `revision_gap` | one range of revision numbers the source does not hold | `mrid, first_missing` |
| `metered_output` | one half-hour value of one settlement run; `is_best` marks the one to use | `bm_unit, settlement_date, settlement_period, run_type, publish_time` |
| `declared_availability` | one rectangle: a stretch of event time × a stretch of known time with one answer | `bm_unit, event_from, known_from` |
| `outage_vs_output` | one unit and half-hour: declared a day ahead, at the start, at the end; and generated | `bm_unit, start_utc` |

## The central idea

`declared_availability` cuts the plane *event time × known time* into rectangles. Inside one, the answer to "how much of this unit was declared available?" does not change. "As of T" is then a filter, not a computation:

```sql
WHERE known_from <= T AND (known_to IS NULL OR T < known_to)
```

Rectangles of one unit never overlap. Overlapping notices are resolved when the table is built (lowest MW wins, all notices listed).

## How a load works

Each step computes the new content of the slice it is responsible for, compares it with the table, and merges only rows that differ. Loading the same files again commits nothing. For one publish day the slices are: that day's files → the notices in them (all their revisions) → the units those notices name, before or after.

## Moving to Databricks Free Edition

Not done and not tested. What it would take:

1. **Session**: nothing. `session.py` returns the active session if there is one.
2. **Tables**: `Tables` uses paths. Replace `path`, `exists`, `read` and the two write calls with Unity Catalog names, and point `stage` at a Volume. Everything else goes through this class.
3. **Raw files**: upload `data/raw` to a Volume and set `LEDGER_RAW`. Outbound internet is restricted there, so keep downloading locally.
4. **Compute**: serverless only. The code uses the DataFrame API and no RDDs, `cache()` or JVM access, as Spark Connect requires. Run the test suite there first.
5. **Orchestration**: Dagster stays local, or the asset functions become Databricks job tasks. They only call `Ledger` methods.
6. **Settings**: `spark.master`, driver memory and Delta extensions are set by the platform; `config.py` paths come from environment variables.
