# Incubyte Data Engineering Assessment — SkyPoints

A reference implementation for ingesting country-specific member profile files and nested JSON redemption feeds into a
canonical staging layer, validating records, deriving attributes, and maintaining country-specific member targets in
Snowflake.

## Architecture

```text
AUS.xlsx / USA.xlsx / IND.xlsx       redemption JSON
              |                            |
       source adapters                VARIANT landing
              |                            |
        RAW landing  ----------------------+
              |
       canonical STG_MEMBER
              |
     data quality + quarantine
              |
   global current-member resolution
              |
   MEMBER_AU / MEMBER_USA / MEMBER_IND / ...
              |
     flattened REDEMPTION_TXN
              |
       join on MEMBER_ID
```

## Key design decisions and assumptions

1. **Global member key:** The pipeline uses `MEMBER_ID` as the enterprise key, as agreed for this implementation. The
   assessment PDF labels Member Name as the key column, but names are mutable and non-unique; production identity should
   be a globally unique immutable member ID.
2. **Sample collision safety:** The uploaded workbook samples reuse IDs `1`, `2`, and `3` across countries for different
   names. Those rows are quarantined as `GLOBAL_IDENTITY_COLLISION_DIFFERENT_NAMES`. They are not treated as country
   moves. A genuine country move requires the same global ID and same person identity.
3. **Latest record wins:** Prefer a source-provided business-effective `SOURCE_UPDATED_AT` or extract sequence. The
   Python demo falls back to `INGESTED_AT` (latest arrival), with deterministic tie-breakers. Arrival time is not
   equivalent to business recency; the upstream contract should supply an authoritative timestamp.
4. **Source-specific schemas:** Each file is mapped to canonical names. Country is derived from the source file: AU,
   USA, IND. Missing optional fields become NULL; no values are invented.
5. **Dates:** ISO dates, YYYYMMDD, MMDDYYYY, and the USA sample's 7-digit MDDYYYY values are parsed. Invalid dates are
   rejected/quarantined. Ambiguous numeric dates must be confirmed with the source owner.
6. **Age and stale flag:** Age is calculated as of the run date. `STALE_MEMBER = TRUE` only when
   `CURRENT_DATE - FLIGHT_DATE > 90`; missing flight date yields NULL.
7. DOB availability: Missing DOB values are reported separately in data-quality results. They do not automatically reject a member record because DOB is treated as optional in this      	implementation.
8. **Redemptions:** One row is created per nested redemption. Join the flattened fact table to the current profile using
   `MEMBER_ID`.

## Uploaded sample data observations

- `AUS.xlsx`: 3 rows; Mike has no DOB; Jonnathan has invalid enrollment date `2021-13-13`.
- `USA.xlsx`: 3 rows; no DOB field; dates appear as compact numeric strings (e.g. `6152022`).
- `IND.xlsx`: 3 rows; includes `Individual or Corporate`, retained as `MEMBER_TYPE`.
- Across the three samples, IDs 1–3 repeat with different names. The global identity check therefore quarantines these
  sample rows until the source owner confirms the key semantics.

## Repository layout

- `data/` — supplied source workbooks and assessment JSON example
- `sql/01_ddl.sql` — Snowflake raw, staging, country target, redemption and reject tables
- `sql/02_transform_staging.sql` — canonical staging transformation and derived columns
- `sql/03_country_merge.sql` — latest-record resolution, merge and country move handling example
- `sql/04_flatten_redemptions.sql` — Snowflake `LATERAL FLATTEN` JSON transformation
- `sql/05_data_quality.sql` — reusable quality checks
- `src/pipeline.py` — local Python ingestion, normalization, validation and JSON flattening
- `src/run.py` — runnable local demonstration
- `tests/` — unit tests

## Run locally

Python 3.10+ recommended.

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

pip install -r requirements.txt
python src/run.py
python -m pytest -q
```

The demo writes CSV outputs to `output/`:

- `staging_members.csv`
- `rejected_members.csv`
- `validation_results.csv`
- `members_<country>.csv` for eligible target records
- `redemptions_flat.csv`

## Snowflake deployment order

1. Create a stage and file formats for the source feeds.
2. Load source files into raw landing tables, preserving source file, row number, and ingestion metadata.
3. Normalize each country feed into canonical raw JSON keys (or use separate country-specific COPY transformations).
4. Run staging transformation and route invalid rows to `DQ_REJECTS`.
5. Build a single global current-member set using
   `ROW_NUMBER() OVER (PARTITION BY MEMBER_ID ORDER BY SOURCE_UPDATED_AT DESC, INGESTED_AT DESC)`.
6. MERGE current records into country targets and delete moved IDs from prior-country targets in the same transaction.
7. Flatten redemption arrays with `LATERAL FLATTEN`; deduplicate transactions by `TXN_ID` (or partner + transaction ID
   if partner IDs are not globally unique).

## Scaling to billions of records/day

- Use cloud object storage + Snowflake external/internal stages and bulk `COPY INTO`, not row-by-row inserts.
- Partition files by feed date and country; use appropriately sized compressed files and parallel loads.
- Make ingestion idempotent with file manifests, source file checksums, batch IDs, and transaction-level deduplication.
- Keep raw immutable; process only new batches using watermarks/streams/tasks or orchestration.
- Cluster/organize around common access patterns only after query profile evidence; avoid over-clustering small tables.
- Resolve latest members once into a current-member snapshot, then use set-based MERGE/DELETE operations.
- Use separate reject/quarantine paths and publish DQ metrics per batch; fail fast on systemic schema drift.
- Flatten JSON in set-based SQL; retain raw VARIANT for replay and audit.
- Add observability: row counts, freshness, load duration, rejected percentage, duplicate rate, and reconciliation
  totals.
- Use orchestration (e.g. Airflow/dbt/Snowflake Tasks) with retries, backfills, alerting, and environment-specific
  configuration.

## Interview demonstration flow

1. Show the source schema differences and sample anomalies.
2. Run the Python pipeline and inspect staging, rejects, and flattened redemptions.
3. Explain why the repeated sample IDs are quarantined rather than incorrectly merged.
4. Walk through `ROW_NUMBER()` latest-record logic and country move cleanup.
5. Show DQ SQL and unit tests.
6. Discuss production scaling, idempotency, late-arriving data, and source timestamp requirements.

## AI usage

AI was used as an implementation accelerator for drafting the initial project structure, transformations, tests, and
documentation. The engineering decisions, assumptions, validation behavior, and outputs should be reviewed and verified
by the candidate before submission.
