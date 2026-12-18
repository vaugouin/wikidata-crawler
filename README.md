# Wikidata crawler

This repository contains the full dump-based Wikidata pipeline used by the project:

- ETL from the Wikidata JSON dump
- MariaDB schema and staging tables
- bulk load from staging into final tables
- documentation for the current Wikidata V2 data model

This `README.md` is the operational runbook to use when you need to run the whole process again after days or weeks and want one place that explains what to do.

## Current status

The V2 schema is the production data model. A full end-to-end run of `wikidata_crawler.py` (steps `101` → `115`) populates:

- `T_WC_WIKIDATA_MOVIE` / `T_WC_WIKIDATA_SERIE` / `T_WC_WIKIDATA_PERSON` / `T_WC_WIKIDATA_ITEM` / `T_WC_WIKIDATA_SEASON` / `T_WC_WIKIDATA_EPISODE` / `T_WC_WIKIDATA_CHARACTER`
- `T_WC_WIKIDATA_PROPERTY_METADATA` and `T_WC_WIKIDATA_SUBCLASS`
- `T_WC_WIKIDATA_STATEMENT` and all seven main typed value tables
- `T_WC_WIKIDATA_STATEMENT_QUALIFIER` and all seven qualifier typed value tables
- the three `T_WC_WIKIDATA_MEDIA_RESOURCE*` tables (step `112`)

The old `T_WC_WIKIDATA_ITEM_PROPERTY` table (V1, item-valued only) is no longer authoritative. Front-end pages should read from the V2 tables.

## Documentation map

Use these documents as the main references:

- `README.md`
  - operational runbook
  - rerun checklist
  - Docker commands
  - rerun strategy: incremental (zero-downtime, the default) vs full reset
- `wikidata_dump_etl_README.md`
  - lower-level ETL details
  - pass1 / pass2 / item_cache behavior
  - manual pass execution examples
- `WIKIDATA.md`
  - conceptual schema documentation
  - statement / typed value / qualifier model
  - award modeling notes
- `doc/mariadb-server-tuning.md`
  - **server installation**: InnoDB buffer pool sizing + bulk-load settings
  - belongs in the server install runbook
- `doc/wikidata-v1-v2-gap-analysis.md`
  - V1→V2 coverage gap, the classifier fix, new entity types, run-time breakdown
- `doc/collation-standardization.md`
  - database-wide charset/collation standardization plan (fixes cross-table `#1267` join errors)
- `doc/sql/wikidata-v1-backfill-target-set.sql`
  - WIKIDATA-CRAWLER-023 : dimensionne le relogement du reliquat V1 et chiffre le plancher
    residuel. Jumeau lisible de `./wikidata-crawler.sh --v1-backfill-report`.
- `doc/sql/wikidata-v2-025-acceptance.sql`
  - WIKIDATA-CRAWLER-025 : recette des aliases. Presence de la colonne, remplissage,
    volume reel, et comparaison de 100 QID contre `PERSON_V1`. A jouer AVANT le run
    aussi : c'est la meme execution qui donne le point de depart du volume.

## Main files

### Python

- `wikidata_crawler.py`
- `wikidata_dump_etl.py`
- `load_staging_jsonl.py`
- `build_v1_backfill_seed.py` : construit la graine du relogement V1 (WIKIDATA-CRAWLER-023),
  consommee par l'etape `106`. Voir "Relogement du reliquat V1 dans le cache V2" plus bas.
- `citizenphil.py`
- `check_new_dump.py` : is a newer dump published? One HEAD request, compared with `strwikidatacrawlerdumpsize`; called by `--check-dump` and `run-if-new-dump.sh`.
- `truncate_staging.py` : `TRUNCATE`s the `STG_*` tables after a successful run (WIKIDATA-CRAWLER-030), called by `run-if-new-dump.sh`.
- `migrations/repair_qualifier_identity.py` : offline renumbering of qualifier ids in an existing `/shared/pass2` output (WIKIDATA-CRAWLER-019).
- `sparql-crawler.py`, `sparql-movies-persons.py`, `tmdb_functions.py` : V1-era legacy copies kept for comparison, not invoked by the V2 pipeline.

### SQL

- `01_create_schema.sql`
- `02_staging_and_triggers.sql`
- `03_bulk_load_from_staging_FULL.sql`
- `04_reset_for_full_rerun.sql` — **not** part of the normal rerun. Wipes staging + targets, which
  leaves the front-end without V2 data for the whole multi-day run. Reserved for the cases listed in
  "When a full reset IS required".
- `05_progress_checks.sql`
- `06_repair_qualifier_tables.sql`: one-off repair, drops and recreates the qualifier tables; safe only while they are empty.
- `07_resolve_media_resources.sql`
- `08_cleanup_old_batches.sql`
- `09_fix_value_type_conflicts.sql` — manual repair for trigger error 1644 (statement/qualifier
  already exists in another child table); deletes stale typed-value siblings left when a
  statement's `VALUE_TYPE` flips between dumps. Same purge is built into
  `03_bulk_load_from_staging_FULL.sql`, so this is only for unblocking an in-flight load.
- `10_clear_staging_batch.sql`: deletes all `STG_*` rows for one `@OLD_BATCH_ID`, keeping every
  other batch; use it to drop one specific batch. Surgical alternative to
  `04_reset_for_full_rerun.sql`.
- `11_bulk_load_qualifiers_only.sql`: section 4B of `03_bulk_load_from_staging_FULL.sql` run on its own, to reload
  only the qualifiers after `migrations/repair_qualifier_identity.py` (WIKIDATA-CRAWLER-019).
- `12_bulk_load_subclass_only.sql`: loads only the P279 subclass graph from a run's `pass1` output
  (WIKIDATA-CRAWLER-020).
- `13_cleanup_staging_old_batches.sql`: hand-runnable twin of step `115`, deletes every `STG_*` row
  older than `@IMPORT_BATCH_ID`, leaving staging with just the batch that finished. The crawler does
  not execute this file (step 115 issues the same deletes in chunks); it is for cleaning a database
  by hand, or catching up runs that predate step 115. Since 2026-09-02 there is nothing to set: the
  cutoff is `MAX(IMPORT_BATCH_ID)` read from staging, and a batch not yet present in
  `T_WC_WIKIDATA_STATEMENT` nulls that cutoff, which disarms every delete. The file prints an
  ARMED/DISARMED verdict before touching anything.
- `apply_to_live_db.sql` — idempotent additive DDL (SEASON/EPISODE/CHARACTER target tables + the
  **full** `STG_T_WC_WIKIDATA_*` staging set); auto-applied by the crawler at steps 108 and 110 so a
  long-lived DB stays in sync with new tables and any staging table that was dropped by hand is
  re-created in place instead of aborting the run. Column definitions mirror
  `02_staging_and_triggers.sql`, which stays canonical — keep the two in sync when adding a column.
  It also carries the `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` statements, currently the 14 that
  add `ALIASES_JSON` to the seven target and seven staging entity tables. A new **column** can only
  reach a live database through those: `CREATE TABLE IF NOT EXISTS` does nothing at all to a table
  that already exists. Add the column in all three places at once (`01_create_schema.sql`,
  `02_staging_and_triggers.sql`, and both DDL sets here), or the run fails on an unknown column at
  step 108, after days of ETL.

### Tests

- `tests/test_etl_smoke.py` — standalone, no-DB/no-network parity check of the ETL classifier and
  emission (subclass-typed detection, new entity types, IMDb gating, item cache). Run:
  `python tests/test_etl_smoke.py`
- `tests/test_entity_prune.py`: no-DB check of the step-114 entity prune guard
  (WIKIDATA-CRAWLER-024). Run: `python tests/test_entity_prune.py`
- `tests/test_stop_request.py`: no-DB check of the stop request read between steps
  (WIKIDATA-CRAWLER-036), on fake steps. Run: `python tests/test_stop_request.py`
- `tests/test_download_stall.py`: no-DB check of the step-101 stall recovery (WIKIDATA-CRAWLER-038),
  against a local server that goes silent mid-transfer. Run: `python tests/test_download_stall.py`

### Documentation and scripts

- `README.md`
- `wikidata_dump_etl_README.md`
- `WIKIDATA.md`
- `doc/mariadb-server-tuning.md` — server-install MariaDB tuning (InnoDB buffer pool + load settings)
- `doc/wikidata-v1-v2-gap-analysis.md` — V1→V2 gap, classifier fix, new entity types, ETL performance
- `doc/collation-standardization.md` — database-wide charset/collation standardization plan
- `wikidata-crawler.sh`
- `run-if-new-dump.sh` : hourly cron, backs up the database after a successful run, purges its work
  files and staging, and launches `wikidata-crawler.sh` only when a new dump is published
- `on.sh` / `off.sh` : write or remove the flag file `CRON_OFF`, which makes `wikidata-crawler.sh` and
  `run-if-new-dump.sh` exit at once
- `crawler-status.sh` (with `crawler_status.py`) : which step is running and what stopping now would cost, read-only
- `stop-at-step-boundary.sh` : stops the run between two steps, or only says when the next step starts;
  see "Stopping a run between two steps"
- `run_etl.sh` : legacy 3-pass driver, superseded by `wikidata_crawler.py`
- `check_network_speed.sh` : measures the host's inbound network speed (useful during the step `101` download)
- `backup-after-run.sh` : sauvegarde de la base declenchee par un run reussi, voir
  "Sauvegarde de la base apres un run" plus bas

## Current architecture summary

The current model is no longer just statement + typed values.

It is now:

- statement layer
- main typed value layer
- qualifier layer

### Statement layer

Main parent table:

```text
T_WC_WIKIDATA_STATEMENT
```

Each row represents one Wikidata statement.

Important fields include:

- `ID_STATEMENT`
- `ID_WIKIDATA`
- `ID_PROPERTY`
- `STATEMENT_GUID`
- `VALUE_TYPE`
- `WIKIDATA_DATATYPE`
- `RANK`

### Main typed value layer

Typed child tables for the statement main value:

```text
T_WC_WIKIDATA_ITEM_VALUE
T_WC_WIKIDATA_STRING_VALUE
T_WC_WIKIDATA_EXTERNAL_ID_VALUE
T_WC_WIKIDATA_MEDIA_VALUE
T_WC_WIKIDATA_TIME_VALUE
T_WC_WIKIDATA_QUANTITY_VALUE
T_WC_WIKIDATA_COORDINATE_VALUE
```

Each statement must have exactly one main typed value row in exactly one of these tables.

### Qualifier layer

Qualifiers are modeled in a parallel parent/typed-value structure:

```text
T_WC_WIKIDATA_STATEMENT_QUALIFIER
T_WC_WIKIDATA_QUALIFIER_ITEM_VALUE
T_WC_WIKIDATA_QUALIFIER_STRING_VALUE
T_WC_WIKIDATA_QUALIFIER_EXTERNAL_ID_VALUE
T_WC_WIKIDATA_QUALIFIER_MEDIA_VALUE
T_WC_WIKIDATA_QUALIFIER_TIME_VALUE
T_WC_WIKIDATA_QUALIFIER_QUANTITY_VALUE
T_WC_WIKIDATA_QUALIFIER_COORDINATE_VALUE
```

Each qualifier belongs to a statement and must have exactly one qualifier typed value row.

### Why qualifiers matter

This is important for awards and similar patterns.

Typical Wikidata award modeling is:

- main statement `P166` = award
- qualifier `P585` = date/year
- qualifier `P1686` = related work

So the model now supports deriving award tables without flattening qualifier columns into the main statement table.

## End-to-end workflow

The orchestrator is `wikidata_crawler.py`.

Its steps are (`--start-step N` skips every step with a code below `N`):

| Step | Label | What it does |
|------|-------|--------------|
| 101 | resolve dump source | Resolve `DUMP_FILE` / `DUMP_URL`; download to `DUMP_FILE` only if it does not already exist. |
| 102 | run ETL pass1 | Classification pass: stream the full dump, emit `T_WC_WIKIDATA_PROPERTY_METADATA`, build the `P279` subclass graph, classify movies/series/persons, produce `class_roots.jsonl`, `core_entity_ids.txt`, `candidate_person_ids.txt`. |
| 103 | validate ETL pass1 | Assert pass1 outputs exist, no parse errors, core entities detected. |
| 104 | run ETL pass2 | Entity/statement pass: emit entity rows + statements + typed values for in-scope movies/series/persons; produce `referenced_item_ids.txt`, `referenced_person_ids.txt`. Requires pass1 outputs. |
| 105 | validate ETL pass2 | Assert `T_WC_WIKIDATA_STATEMENT.jsonl` exists, no parse errors, statements emitted. |
| 106 | run ETL item_cache | Rebuilds the V1 backfill seed from the database first (see "Relogement du reliquat V1" below), then the item-cache pass: emit `T_WC_WIKIDATA_ITEM` rows for referenced items and extra `T_WC_WIKIDATA_PERSON` rows for referenced (no-IMDb) persons, plus their `CACHED_ENTITY_PROPERTIES` claims. Requires pass1 + pass2 outputs **and the dump**. |
| 107 | validate ETL item_cache | Assert `run_summary.json` and item/person outputs exist. |
| 108 | load staging tables | Delete prior rows for this `IMPORT_BATCH_ID`, then load every NDJSON file into its `STG_*` table via `load_staging_jsonl.load_table`. |
| 109 | validate staging data | Assert staged statement rows exist for the batch and none have NULL `IMPORT_BATCH_ID`. |
| 110 | bulk load target tables | Execute `03_bulk_load_from_staging_FULL.sql` statement by statement; idempotent (filters `ROW_STATUS IN ('NEW','VALID')`, flips to `'LOADED'`). |
| 111 | validate target tables | Assert `T_WC_WIKIDATA_STATEMENT` is non-empty and staging rows were marked `LOADED`. |
| 112 | resolve media resources | Execute `07_resolve_media_resources.sql`. Idempotent, fully downstream of V2, safe to run alone via `--start-step 112`. |
| 113 | validate media resources | Assert media-resource tables non-empty; record per-platform counts. |
| 114 | cleanup old import batches | Execute `08_cleanup_old_batches.sql` (target rows of older batches), then prune the seven entity tables by staging membership (WIKIDATA-CRAWLER-024, since 2026-10-17): delete every entity row whose `ID_WIKIDATA` has no row in the paired `STG_*` table for the current batch. Every table is measured first, and one refusal stops the whole prune: no staging row for the batch, or more than 10 % of a table (`ENTITY_PRUNE_MAX_SHARE`). `ITEM` is left out when `V1_BACKFILL_SEED=0`; `ENTITY_PRUNE=0` turns the prune off. Must run before 115. Idempotent; safe to run alone. |
| 115 | cleanup old staging batches | Delete older `STG_*` batches in committed 50 000-row chunks. See "Cleanup of old staging batches (step 115)". |

For a full rerun, start from `101`.

Resuming at a dump-streaming step (102, 104, 106) is safe since 2026-08-17: `run()` executes step 101 first whenever the resume point would skip it and a step in `DUMP_CONSUMING_STEPS` is still due. Resolution stays on demand, so resuming at 108 or 110 never touches the dump. Those three steps stream the **full 102 GB dump**, not the pass1/pass2 NDJSON, so before resuming at one of them check that `latest-all.json.bz2` is still in `/shared` (it is purged after a successful run, and re-downloading costs about 7 h 30), and that it is the same dump the earlier passes consumed (compare its size with `strwikidatacrawlerdumpsize`). If a newer dump comes back, prefer a full run: an item_cache built from this week's dump on top of last week's pools gives a batch whose provenance can no longer be stated.

Measured durations: a full run takes three to four days, each dump pass 20 to 33 h; a replay of step 106 alone took 22 h 45 on the 2026-08 run.

Steps `112` and `113` are fully downstream of V2 and can be re-run on their own with `--start-step 112` — no need to redo the dump ETL or the bulk load. See "Media resolution (steps 112 & 113)" below.

## Rerun strategy: incremental by default (zero downtime)

**Do not clear the target tables before a rerun.** The pipeline is built so a full rerun never leaves the V2 tables empty: the front-end keeps serving the previous run's data throughout the multi-day ETL, and the switch-over happens row by row during the bulk load.

Three properties make this work:

1. **Statement and qualifier IDs are deterministic.** `derive_statement_identity` in `wikidata_dump_etl.py` hashes the Wikidata `STATEMENT_GUID` (SHA-256 truncated to a positive BIGINT), so the same statement gets the same `ID_STATEMENT` in every run. Qualifier IDs hash the parent `ID_STATEMENT` plus the qualifier property and the snak hash (`derive_qualifier_identity`): the snak hash alone covers the value, not the occurrence, and keying on it collapsed every repeated qualifier into one row until 2026-07-31 (WIKIDATA-CRAWLER-019). `migrations/repair_qualifier_identity.py` renumbers an existing `/shared/pass2` output offline (originals kept as `*.jsonl.before-019`), turning a 2-day rerun from step 104 into a ~13 h reload from step 108; `tests/test_etl_smoke.py` pins its copy of the identity formula to the ETL's.
2. **The bulk load (step `110`) is an upsert, not a replace.** Every INSERT in `03_bulk_load_from_staging_FULL.sql` ends with `ON DUPLICATE KEY UPDATE`. Rows that already exist are updated **in place** — value and `IMPORT_BATCH_ID` refreshed — never duplicated.
3. **Step `114` performs the deletion `04_reset` would have done, but afterwards.** `08_cleanup_old_batches.sql` removes every target row whose `IMPORT_BATCH_ID` is strictly older than the current batch — precisely the statements that disappeared from the new dump.

### What the front-end sees during a rerun

| Pipeline stage | State of the V2 target tables |
|---|---|
| Steps `101` → `107` (ETL, several days) | previous run's data, untouched |
| Steps `108` / `109` (staging load + validation) | previous run's data, untouched |
| Step `110` (bulk load, hours) | updated row by row — never empty |
| Steps `112` / `113` (media resolution) | current batch |
| Step `114` (cleanup) | old-batch orphans pruned |
| Step `115` (staging cleanup) | untouched (staging only) |

Time with no Wikidata V2 data in the database: **zero**.

### Trade-offs of the incremental path

- **Disk.** Because IDs are stable, re-loading a statement updates its row instead of adding one, so the tables do not double in size. Only genuinely new statements grow them, plus the old-batch orphans that linger until step `114`. Keep headroom anyway — an InnoDB `DELETE` does not return space to the filesystem.
- **Entity tables are pruned by staging membership, not by batch.** `T_WC_WIKIDATA_MOVIE` / `SERIE` / `PERSON` / `ITEM` / `SEASON` / `EPISODE` / `CHARACTER` have no `IMPORT_BATCH_ID`. Since 2026-10-17 (WIKIDATA-CRAWLER-024) step `114` deletes, after the batch prune, every entity row whose `ID_WIKIDATA` the current batch does not stage in the paired `STG_*` table: an entity out of scope, or one that moved to another table. Guarded per table (staging present, at most 10 % of the table), `ENTITY_PRUNE=0` to disable. `T_WC_WIKIDATA_PROPERTY_METADATA` is still never pruned.
- **`VALUE_TYPE` flips (trigger error 1644)** are the classic hazard of loading on top of existing data — they happen precisely *because* the old batch is still there. Already handled: the purge of stale typed-value siblings is built into `03_bulk_load_from_staging_FULL.sql` (section 3B). Just rebuild the Docker image so the container runs the current SQL.
- **Staging holds two batches for the length of a run.** Step `108` deletes rows for the *current* `IMPORT_BATCH_ID` before loading (which is what makes a `--start-step 108` resume safe) and leaves older batches alone; step `115` removes them at the very end, once the bulk load has succeeded. So staging peaks at two full batches, well over 100 M rows, and comes back down to one when the run finishes. A run that fails before `115` leaves the predecessor behind: clear it with a standalone `--start-step 115` or with `13_cleanup_staging_old_batches.sql`. Staging is not read by the front-end, so the timing is unconstrained.

### When a full reset IS required

Run `04_reset_for_full_rerun.sql` only when one of these applies:

- the ID-derivation logic changed (`derive_statement_identity`, `derive_qualifier_identity`, or `stable_bigint_from_text` in `wikidata_dump_etl.py`) — old rows would no longer be matched by the upsert and would survive as permanent duplicates;
- the target schema changed in a way that makes existing rows meaningless;
- the current data is known to be corrupt and you want a guaranteed-clean rebuild;
- the entity prune of step `114` refuses because more than 10 % of a table would go (a reclassification that large deserves a look first).

In those cases accept that the V2 tables stay empty for the whole run, ETL included. A clean rebuild *without* downtime is not supported out of the box — it would mean loading into a copy of the schema and swapping with `RENAME TABLE`.

## What must be done before a new full run

This section is the most important one for future reruns.

On the VPS, `run-if-new-dump.sh` (hourly cron) does steps 1, 2, 4 and 5 by itself when a new dump is published: it empties the shared volume, writes a new `IMPORT_BATCH_ID` into `.env`, then calls `wikidata-crawler.sh`. The steps below are the manual path.

### 1. Remove the existing `latest-all.json.bz2`

If `.env` contains both:

- `DUMP_URL`
- `DUMP_FILE`

then the pipeline will reuse the local file pointed to by `DUMP_FILE` if it already exists.

That means if you want a fresh latest dump, you must delete the cached file before the run.

Host example:

```bash
rm -f /home/debian/docker/shared_data/wikidata-crawler/latest-all.json.bz2
```

This is required because the workflow is designed to download from `DUMP_URL` into `DUMP_FILE` only when the local file does not already exist.

### 2. Change `IMPORT_BATCH_ID` in `.env`

Always use a new batch id for a new full run.

Example:

```env
IMPORT_BATCH_ID=wikidata_full_20260509_1730
```

Recommended format:

```text
wikidata_full_YYYYMMDD_HHMM
```

This lets you distinguish one full run from another in staging and in validation.

### 3. Leave the target tables alone

**Nothing to do here for a normal rerun.** Do not run `04_reset_for_full_rerun.sql`: the bulk load upserts on top of the existing rows and step `114` prunes what is left over, so the V2 tables stay populated and serviceable from start to finish. See "Rerun strategy: incremental by default (zero downtime)" above for the full rationale, the trade-offs, and the short list of situations that genuinely call for a reset.

Nothing to do about staging either: step `115` clears the previous batch at the end of the run, once the new one is loaded. To reclaim that space *before* the run instead (staging is dead weight, tens of millions of rows, invisible to the front-end), drop one named batch by hand:

```sql
-- set @OLD_BATCH_ID to the batch you want gone, then:
SOURCE 10_clear_staging_batch.sql;
```

If you have determined that a full reset is required, run it now — and expect no V2 data in the database until step `110` completes:

```sql
SOURCE 04_reset_for_full_rerun.sql;
```

The reset script uses ordered `DELETE` statements with `FOREIGN_KEY_CHECKS` disabled, not `TRUNCATE`, because MariaDB/MySQL does not allow truncating a table that is referenced by a foreign key constraint.

### 4. Rebuild the Docker image

If you changed Python or SQL files, rebuild before the run:

```bash
docker build -t wikidata-crawler-python-app .
```

The rebuild also installs `indexed_bzip2` (in `requirements.txt`), which enables multi-core
decompression of the local dump — a significant speedup across all three ETL passes. The ETL falls
back to single-threaded `bz2` if it is unavailable, so the build/run never breaks on its account.
Tune the core count with the `BZ2_PARALLELISM` env var (default: all cores).

### 4b. Tune the MariaDB server (one-time, highly recommended)

Before the first big run, raise the InnoDB buffer pool and apply the load settings — the single
highest-value, lowest-risk performance change, and it benefits every database on the instance. See
`doc/mariadb-server-tuning.md`. The crawler already applies the safe session-scoped load pragmas
itself at step 110; the buffer pool is the one server-side step you set manually. The new
SEASON/EPISODE/CHARACTER tables are created automatically by `apply_to_live_db.sql` during the run —
no manual DDL needed.

### 5. Start the container in detached mode

The recommended mode is detached/background execution.

Use:

```bash
docker run -d --rm --network="host" \
  --name wikidata-crawler \
  --env-file .env \
  -v /home/debian/docker/shared_data/wikidata-crawler:/shared \
  wikidata-crawler-python-app
```

This matches the pattern used in `wikidata-crawler.sh`.

### 6. Follow logs explicitly

After starting the container, inspect the logs:

```bash
docker logs -f wikidata-crawler
```

This is important because a full rebuild can take a long time and you want the logs continuously visible.

`wikidata-crawler.sh` now follows this exact pattern:

- build image
- run container with `docker run -d`
- follow logs with `docker logs -f wikidata-crawler`

Any arguments passed to `wikidata-crawler.sh` are forwarded to `wikidata_crawler.py` inside the container, so the same script handles fresh runs and resumes:

```bash
./wikidata-crawler.sh                       # full run, starts at step 101
./wikidata-crawler.sh --start-step 110      # resume bulk load + final validation only
./wikidata-crawler.sh --start-step 108      # resume from staging load onward
```

One argument is intercepted rather than forwarded, `--check-dump`, so that asking whether
a new dump exists can never start a run. It runs `check_new_dump.py` in a throwaway
container: one HEAD request, no byte of dump transferred, nothing written:

```bash
./wikidata-crawler.sh --check-dump             # newer than the last processed run?
./wikidata-crawler.sh --check-dump --vs-local  # newer than the file on the shared volume?
./wikidata-crawler.sh --check-dump --quiet     # exit code only: 0 new, 1 same, 2 cannot tell
```

A second flag is intercepted the same way, and for the same reason, `--v1-backfill-report`:
it reads the database (not Wikimedia) and prints how much of the French label service still
hangs on V1. Read-only, writes no seed file, starts nothing:

```bash
./wikidata-crawler.sh --v1-backfill-report
```

The two anchors answer different questions. The default one compares against the dump the
last run actually processed (`strwikidatacrawlerdumpsize`), which answers "should I
relaunch"; `--vs-local` compares against the file sitting on the shared volume, which
answers "is my downloaded file stale". They agree after a successful run.

Worth knowing before launching blind: a plain `./wikidata-crawler.sh` does **not**
re-download when the dump is already on the volume, since step 101 reuses an existing
`DUMP_FILE`. What it costs is three to four days of re-ingesting the same data. Deleting
the volume is `run-if-new-dump.sh`'s job, and it checks first.

See the "Resuming after a failure" section below for when to use `--start-step`.

## Full rerun checklist

When restarting everything from scratch, use this checklist in order.

### Host and environment

- confirm `.env` contains the correct MariaDB credentials
- confirm `.env` contains the expected `DUMP_URL`
- confirm `.env` contains the expected `DUMP_FILE`
- change `IMPORT_BATCH_ID`
- remove `/home/debian/docker/shared_data/wikidata-crawler/latest-all.json.bz2`

### Database

- **do not** reset the target tables — the rerun loads on top of them (see "Rerun strategy" above)
- **do not** clear staging either: step `115` drops the previous batch at the end of the run; run `SOURCE 10_clear_staging_batch.sql;` by hand only if you need that disk space *before* the run
- run `SOURCE 04_reset_for_full_rerun.sql;` only in the cases listed under "When a full reset IS required"

### Docker

- rebuild image with `docker build -t wikidata-crawler-python-app .`
- run container in detached mode
- follow logs with `docker logs -f wikidata-crawler`

## Recommended command sequence for a fresh full rerun

### 1. Remove the cached dump

```bash
rm -f /home/debian/docker/shared_data/wikidata-crawler/latest-all.json.bz2
```

### 2. Rebuild the image

```bash
docker build -t wikidata-crawler-python-app .
```

### 3. Skip the database reset

There is deliberately no reset step here. The target tables keep serving the previous run while the new one builds; step `114` prunes the target leftovers at the end and step `115` prunes the staging ones.

Optional housekeeping, drop the previous batch from staging *early*, if you need the disk space before the run rather than after it (set `@OLD_BATCH_ID` first):

```sql
SOURCE 10_clear_staging_batch.sql;
```

### 4. Launch the full pipeline

Easiest path — `wikidata-crawler.sh` builds the image, starts the container detached, and tails the logs:

```bash
./wikidata-crawler.sh
```

Equivalent raw docker command (use this if you need to tweak flags):

```bash
docker run -d --rm --network="host" \
  --name wikidata-crawler \
  --env-file .env \
  -v /home/debian/docker/shared_data/wikidata-crawler:/shared \
  wikidata-crawler-python-app \
  --start-step 101
```

### 5. Watch logs

```bash
docker logs -f wikidata-crawler
```

(`wikidata-crawler.sh` already tails the logs after starting the container, so this is only needed if you used the raw `docker run` form.)

### 6. Check database progress periodically

Use:

```sql
SOURCE 05_progress_checks.sql;
```

Before running it, edit `@IMPORT_BATCH_ID` at the top of the file so it matches the current run.

## Stopping a run between two steps (WIKIDATA-CRAWLER-036)

`docker stop wikidata-crawler` kills the step wherever it is: the process handles no signal, so Docker kills it after 10 s, and a pass (102, 104, 106) then restarts from zero. Since 1.1.33 a run can instead be asked to stop **between two steps**, where nothing is lost.

**Which step is running, and what a stop would cost now** (read-only):

```bash
bash crawler-status.sh
```

It prints the status, the step and how long it has run, the pass progress, any pending stop request, and the cost of killing the step now and resuming at its beginning.

**Ask for a stop at the next boundary:**

```bash
bash stop-at-step-boundary.sh               # stop once the step in progress has finished
bash stop-at-step-boundary.sh --after 107   # stop once step 107 has finished
bash stop-at-step-boundary.sh --notify-only # stop nothing: say (terminal, Discord) when the next step starts
bash stop-at-step-boundary.sh --cancel      # withdraw the request
nohup bash stop-at-step-boundary.sh > /tmp/stop-at-step-boundary.log 2>&1 &   # detached: a step can last a day
```

How it works:

- The request is the file `/shared/STOP_AFTER_STEP` (on the host, `/home/debian/docker/shared_data/wikidata-crawler/STOP_AFTER_STEP`): empty to stop after the step in progress, or a step code to stop once that step has finished. The orchestrator reads it only between two steps. When it obeys, it removes the file, records `strwikidatacrawlerstatus = STOPPED`, `strwikidatacrawlerstoppedafterstep` and `strwikidatacrawlerresumestep`, prints the resume command and exits with code 0 (no failure alert). No success sentinel is written, so there is no backup and no purge of the work files. With a 1.1.33+ image, `touch` on that file is enough; the script adds the wait and the report.
- A container whose image was built before 1.1.33 does not read the file. The script covers it: it watches the run log, and when the line of the next step appears it runs `docker stop` within seconds of that step's start, the cheapest moment to kill one. It marks the run as already reported, so the hourly check sends no failure alert for a stop that was asked for. The status variables then still say `RUNNING` until the resume overwrites them.
- Either way `stopped_run.json` is left on the shared volume. While it is there, `run-if-new-dump.sh` launches nothing: a newer dump would wipe the shared volume, and with it the pass outputs the resume needs. The resume removes it at launch, along with any leftover request. To give the stopped run up, delete the file.

**Resume** with the same `IMPORT_BATCH_ID`, at the step the stop names:

```bash
./wikidata-crawler.sh --start-step 105
```

Cost of killing a step midway instead, for reference: 101 resumes its download (run `bash off.sh` first, the hourly check could otherwise take the dump for a new one); 102, 104 and 106 restart from zero (20 to 33 h each, database untouched); validations cost nothing; 108 restarts from zero and must be resumed at 108, never at 110; 110 is resumable but rolls back its statement in progress and leaves live statements without values until it has rerun; 112 and 115 are resumable; 114 is resumable and must finish before 115.

## Resuming after a failure

If a previous run got partway through and crashed, you can resume from the failed step instead of redoing the whole pipeline (the ETL passes alone can take more than a week).

`wikidata_crawler.py` accepts `--start-step N`, where `N` is one of the step codes listed in the "End-to-end workflow" section. `wikidata-crawler.sh` forwards any arguments straight through to the container.

The bulk load (step `110`) is **idempotent and safe to resume**: every INSERT in `03_bulk_load_from_staging_FULL.sql` filters staging rows on `ROW_STATUS IN ('NEW','VALID')`, and the matching UPDATE flips them to `'LOADED'`. On a re-run, already-loaded rows are filtered out by the SELECT and `ON DUPLICATE KEY UPDATE` covers any partial inserts.

Check the server variable `strwikidatacrawlerbulkloadlaststatement` to see which SQL statement index the previous run committed last. That tells you where to look in `03_bulk_load_from_staging_FULL.sql` for the cause of the failure.

### Common resume scenarios

```bash
./wikidata-crawler.sh --start-step 110      # bulk load + final validation (skips the multi-day ETL)
./wikidata-crawler.sh --start-step 108      # reload staging tables, then bulk load
./wikidata-crawler.sh --start-step 104      # rerun pass2 onward (step 101 runs first to resolve the dump)
```

Before resuming at 102, 104 or 106, read the dump caveats under "End-to-end workflow".

### Before resuming, fix the root cause

Resuming only makes sense once whatever broke the previous run has been corrected. Typical causes:

- **`Unknown column` / `Table doesn't exist`** — the live MariaDB schema has drifted from `01_create_schema.sql`. Run `SHOW CREATE TABLE <name>` and align with an `ALTER TABLE`, or drop and recreate the offending tables. Then resume with `--start-step 110`.
- **`Table 'vaugouindb.STG_T_WC_WIKIDATA_*' doesn't exist` at step `108`** — the staging tables were dropped from the live DB (they hold tens of millions of rows and are often cleared by hand to reclaim disk space). Nothing is lost: staging is rebuilt from the ETL NDJSON, which is still in `/shared`. `apply_to_live_db.sql` now re-creates the full staging set, so **rebuild the image** and resume with `--start-step 108`. To repair without rebuilding, run `SOURCE 02_staging_and_triggers.sql;` on the live DB first (it drops and re-creates every `STG_*` table and re-installs the target-table triggers; it never touches `T_WC_WIKIDATA_*` data).
- **ETL aborted mid-pass** — the partial output in `/shared/pass1` (or `pass2`, `item_cache`) is no longer trustworthy. Re-run from the failing pass, not the bulk load.
- **Staging load failed** — fix the data issue, then resume with `--start-step 108`.
- **`❌ MySQL Error: (2013, 'Lost connection to MySQL server during query')` after an ETL pass** — not fatal, but it means the pass's progress/status never reached `T_WC_SERVER_VARIABLE`. An ETL pass runs for ~20–33 h between two server-variable writes, so MariaDB closes the pooled connection on `wait_timeout` while pymysql still believes it is open. `citizenphil.f_getconnection()` now pings and reconnects before reusing a pooled connection; rebuild the image to pick it up.
- **`403 Forbidden` on `dumps.wikimedia.org` at step `101`** — Wikimedia refuses requests carrying a default library User-Agent. Set `WIKIMEDIA_USER_AGENT` in `.env` to a descriptive value (`ToolName/version (URL; contact-email)`); the download sends it as required. If you rebuilt an old image, rebuild again — the header was missing from step `101` before this fix, even when the variable was set (the ETL passes always sent it, so the failure only showed up on the download).

The step `101` download resumes with an HTTP `Range` request and retries with exponential backoff, writing to `<DUMP_FILE>.part` and renaming only on success: a dropped connection mid-download no longer costs the whole transfer, and never leaves a truncated file that a later run would mistake for a complete cached dump. Since 1.1.48 (WIKIDATA-CRAWLER-038) a connection that stays open without sending a byte for 300 s (`WIKIDATA_DOWNLOAD_READ_TIMEOUT`) counts as stalled and is resumed the same way; before, step 101 could hang for days (2026-12-02: 50 h at 40 GB until a manual `docker stop`). The 20 retries count consecutive failures without progress, so a long download with a few stalls never runs out of them. The log prints a line every 10 GB, so a live download can be told from a stalled one.

## Why the reset is no longer the default

Earlier versions of this runbook recommended clearing staging **and** the target tables before every rerun. That advice predates two changes that removed its justification:

- **deterministic statement/qualifier IDs** (commit `2ec8534`) — the same claim resolves to the same `ID_STATEMENT` across dumps, so the upsert genuinely updates rather than accumulating parallel rows;
- **step `114` old-batch cleanup** and the built-in `VALUE_TYPE`-flip purge (commit `d117de1`) — the two failure modes that made loading on top of existing data unpleasant are now handled by the pipeline itself.

The remaining concerns from that era still hold and are addressed elsewhere:

- staging reloads can duplicate rows if rerun carelessly → step `108` deletes the current batch before loading, and step `115` removes the older ones at the end of the run (`13_cleanup_staging_old_batches.sql` is its manual twin);
- step `104` depends on dump-source initialization from step `101` → handled since 2026-08-17 (`run()` runs 101 first when a dump-streaming step is due), but full reruns still start at `101`;
- statement and qualifier IDs must remain stable across reruns → still true, and it is exactly the condition under which the incremental path is safe. If you change that logic, reset (see "When a full reset IS required").

So the reliable rerun procedure is now:

- clear the cached dump file
- use a fresh batch id
- leave the target tables in place
- rerun from `101`

## SQL files and their roles

- `01_create_schema.sql`
  - creates final target tables
- `02_staging_and_triggers.sql`
  - creates staging tables and validation triggers
- `03_bulk_load_from_staging_FULL.sql`
  - loads staging rows into target tables
- `04_reset_for_full_rerun.sql`
  - clears staging and target tables (including the media-resolution layer) before a fresh full rebuild. **Not part of the normal rerun** — it leaves the front-end with no V2 data for the entire multi-day run. Use only in the cases listed under "When a full reset IS required"; the default path loads on top of the existing tables and lets step `114` prune the leftovers.
- `05_progress_checks.sql`
  - reports staging and target progress counts for a given `IMPORT_BATCH_ID`
- `06_repair_qualifier_tables.sql`
  - one-off repair: drops and recreates the qualifier tables to align them with `01_create_schema.sql`; safe only while they are empty
- `07_resolve_media_resources.sql`
  - executed by step `112`; populates `T_WC_WIKIDATA_MEDIA_RESOURCE` and `T_WC_WIKIDATA_MEDIA_RESOURCE_URL` from V2 statement/value tables using `INSERT ... ON DUPLICATE KEY UPDATE` (idempotent)
- `08_cleanup_old_batches.sql`
  - executed by step `114`; deletes every target row whose `IMPORT_BATCH_ID` is strictly older than the current batch — the stale "orphans" the upsert-only bulk load never overwrites (entities that fell out of scope, claims deleted/edited between dumps). Idempotent; FK checks off. Entity and property-metadata tables have no `IMPORT_BATCH_ID` and are left untouched by the file; step `114` then prunes the entity tables itself, by staging membership (see the trade-offs above). The step is guarded: it refuses to run unless the current batch already has statements loaded.
- `09_fix_value_type_conflicts.sql`
  - manual repair for bulk-load trigger error 1644 (`<TABLE>: statement/qualifier already exists in another child table`). When a statement's (or qualifier's) `VALUE_TYPE` changes between two dumps, the upsert-only bulk load updates the parent type but leaves the earlier batch's value row in the now-wrong sibling table, which the "one statement → one value table" triggers reject. This script deletes, for the current `@IMPORT_BATCH_ID`, every target typed-value row whose statement/qualifier is classified as a different `VALUE_TYPE` in this batch's staging. Idempotent. The same purge is built into `03_bulk_load_from_staging_FULL.sql`, so a fresh run self-heals; run this standalone only to unblock an in-flight load without rebuilding the image (set `@IMPORT_BATCH_ID`, then resume with `--start-step 110`).
- `10_clear_staging_batch.sql`
  - surgical staging cleanup: deletes every `STG_*` row for one `@OLD_BATCH_ID`, leaving every other batch intact. Use it to drop one named batch, typically to reclaim its space *before* a run rather than waiting for step `115` to do it at the end. Set `@OLD_BATCH_ID` to the batch to remove. Lighter than `04_reset_for_full_rerun.sql`, which wipes all staging + targets for a full rebuild.
- `11_bulk_load_qualifiers_only.sql`
  - section 4B of `03_bulk_load_from_staging_FULL.sql` extracted to run alone: reloads only the qualifiers after `migrations/repair_qualifier_identity.py` (WIKIDATA-CRAWLER-019)
- `12_bulk_load_subclass_only.sql`
  - the subclass-graph section of `03_bulk_load_from_staging_FULL.sql` extracted to run alone: backfills `T_WC_WIKIDATA_SUBCLASS` from a run whose `pass1` directory is still on disk
- `13_cleanup_staging_old_batches.sql`
  - hand-runnable twin of step `115`: deletes every `STG_*` row whose `IMPORT_BATCH_ID` is strictly older than `@IMPORT_BATCH_ID`, leaving staging with exactly the batch that just loaded. The crawler does **not** execute this file. Step 115 issues the same deletes in committed 50 000-row chunks, deriving its table list from `TABLE_SPECS` in `load_staging_jsonl.py`. Use it to clean a database by hand, or to catch up a run that predates step 115. Nothing to set since 2026-09-02: the cutoff is read from staging and disarmed when the batch is not yet in `T_WC_WIKIDATA_STATEMENT` (it used to carry a literal batch id, which went stale and silently deleted nothing).

## Relogement du reliquat V1 dans le cache V2 (etape 106)

WIKIDATA-CRAWLER-023, execution de la route A de la decommission V1.

**Le probleme.** Au 2026-09-19, 36,2 % des libelles francais affiches (250 185 sur 691 320,
`test-017-repli-v1-taux.sql`) viennent encore du repli sur `T_WC_WIKIDATA_ITEM_V1` : ces
entites ont une ligne dans V1 et aucune dans `T_WC_WIKIDATA_ITEM`. Chiffrage du meme jour
(`doc/sql/archive/wikidata-v1-backfill-target-set-20260919.txt`) : **167 928 sont importables**,
81 456 relevent du plancher decrit plus bas, et le taux devrait tomber vers **11,9 %**. Supprimer les tables V1
les ferait disparaitre de l'ecran. Or la seule chose qui fabrique une ligne
`T_WC_WIKIDATA_ITEM` est la passe `item_cache`, qui n'emet que pour les entites presentes
dans son filtre d'items references, construit par pass2.

**Le geste.** L'etape `106` commence par relire `T_WC_WIKIDATA_ITEM_V1` et ecrire
`/shared/seed/v1_backfill_item_ids.txt`, qu'elle passe a la passe comme un second fichier
d'entree, distinct de celui de pass2. Ces entites se materialisent alors depuis le dump,
libelles et faits `CACHED_ENTITY_PROPERTIES` compris. Le fichier de pass2 n'est pas modifie,
pour qu'on puisse toujours dire ce que les statements du run ont reellement reference.
Depuis le 2026-11-28, la graine ajoute aussi les Qids de `T_WC_T2S_RECEPTION_LABEL`
(concepts des etiquettes d'accueil critique, que rien ne reference et dont deux manquaient
a V1) : cette source ne depend pas de V1 et survivra a sa suppression.

**La graine est reconstruite a chaque run, et elle est ancree sur V1 seul.** Jamais sur la
difference "dans V1, absent de V2" : cette difference s'auto-efface, puisqu'apres un import
reussi elle rend zero. La graine se viderait, ces items sortiraient du filtre, et l'etape
`114` supprimerait leurs faits des le run suivant, sous un run en succes et sans un mot dans
les journaux. La difference sert a mesurer, l'ancrage V1 sert a semer.

**Ce que la re-injection protege, precisement.** Les libelles aussi, depuis le 2026-10-17 :
l'etape `114` supprime desormais une ligne `ITEM` que le lot courant ne met pas en staging
(WIKIDATA-CRAWLER-024), si bien que sans re-injection ces libelles quitteraient l'ecran au run
suivant. Elle protege en outre (1) les faits `P31/P279/P345/P569/P570/P577` de ces items, qui portent
un lot et que l'etape `114` supprime des qu'ils ne sont plus emis, ce qui recreerait chaque
semaine le symptome de WIKIDATA-CRAWLER-020 (un libelle sans un seul fait), (2) la fraicheur
des libelles, et (3) la reproductibilite apres un `04_reset_for_full_rerun.sql`.

**Mesurer, avant et apres.** Sans rien lancer, depuis l'hote :

```bash
./wikidata-crawler.sh --v1-backfill-report
```

ou, a la main, `doc/sql/wikidata-v1-backfill-target-set.sql`. Apres le run, l'etape `107`
ventile la graine en variables serveur : `strwikidatacrawlerv1backfillseeded` doit egaler
la somme de `...emitted` (mis en cache, c'est le gain), `...diverted` (entites routees vers
`PERSON`), `...skippedcore` (entites du perimetre coeur, qu'`item_cache` refuse d'ecrire
dans `ITEM`) et `...missing` (Q-ids disparus de Wikidata depuis que le crawler SPARQL les a
enregistres).

**Les deux derniers compteurs sont un plancher, pas un defaut.** `f_getwikidatalabel` ne lit
que `T_WC_WIKIDATA_ITEM`, volontairement (TMDB-MOVIE-PREPROCESS-036 : l'elargir ecrivait des
titres de films dans `AWARD_NAME_FR`), et `item_cache` refuse d'ecrire une entite du
perimetre coeur dans `ITEM`. Les Q-ids que V2 detient deja comme film, serie ou personne
resteront donc servis par le repli V1 quoi qu'on seme. Mesure du 2026-09-19 : 81 456
entites, 12,5 % des lignes francaises de V1. Leur libelle n'est pas perdu pour autant,
V2 le detient dans `SERIE` / `EPISODE` / `CHARACTER` / `SEASON` : c'est le lecteur qui ne
l'y cherche pas, donc cela se repare cote `tmdb-movie-preprocess` et non par un run de
plus ici. Le seul residu qui soit vraiment une perte est `...missing`, les Q-ids disparus
de Wikidata.

**Reglages.** `V1_BACKFILL_SEED=0` desactive l'extension ; `V1_BACKFILL_MIN_IDS` (100 000 par
defaut) est le plancher sous lequel l'etape refuse de partir, plutot que de tourner 23 h sans
avoir seme. Le cout de l'extension est negligeable a l'echelle de la passe, qui lit de toute
facon les 120 millions d'entites du dump.

**Chiffrage du 2026-09-19** (`doc/sql/archive/wikidata-v1-backfill-target-set-20260919.txt`) :
696 660 ids semes, dont 167 928 importables (25,8 % des lignes francaises de V1), 402 312 deja
dans `ITEM` et 81 456 au plancher. Les « ~250 k » du ticket etaient trop hauts d'un tiers : ils
comptaient le plancher comme importable. Cout : environ deux claims par item nouvellement mis en
cache, et `T_WC_WIKIDATA_ITEM` passe de 710 556 a au plus 878 484 lignes (+23,6 %). Effet attendu
sur `test-017-repli-v1-taux.sql` : de 36,2 % vers environ 11,9 %, plus ce que `...missing`
revelera.

## Les aliases en V2 : `ALIASES_JSON` (WIKIDATA-CRAWLER-025)

**Ce que c'est.** Les sept tables d'entites portent une colonne `ALIASES_JSON` a cote de
`LABELS_JSON`, remplie depuis `doc["aliases"]` par les deux seules passes qui fabriquent une
ligne d'entite, pass2 (etape `104`) et item_cache (etape `106`). Forme :
`{"fr": ["Bebel", "..."], "en": [...]}`, **francais et anglais seulement** depuis le 2026-09-27
(voir « Langues » plus bas). Une langue sans alias
utilisable est retiree, donc une entite sans alias porte `{}`, comme une entite sans libelle.

**Pourquoi le dump fait mieux que V1 pour moins cher.** V1 interrogeait `skos:altLabel` en
SPARQL, une requete par entite, cinq secondes d'attente entre deux, filtre sur `en` et `fr`,
et un `WHERE ALIASES IS NULL` qui ne repassait jamais : jamais rafraichi. Pour les films et
les personnes, EN et FR finissaient fondus dans une seule chaine tubee, sans langue. Le dump
porte la meme donnee au meme endroit que les libelles, pour zero requete reseau et zero
seconde de plus, le document etant deja lu et parse.

**Quand la colonne se remplit.** Seulement apres une lecture du dump par pass2 et par
item_cache, soit 20 a 33 h chacune. Il n'y a aucune raison de payer ce prix a part : le
pipeline complet tourne de toute facon a chaque nouveau dump. Livrer le code et reconstruire
l'image **avant** que `run-if-new-dump.sh` ne declenche met le cout marginal a zero. Les
tables d'entites ne portant pas d'`IMPORT_BATCH_ID` et n'etant jamais purgees, la colonne se
remplit par mise a jour en place, sans que rien ne disparaisse de l'ecran pendant ce temps.

**L'ordre est contraint, et c'est un piege.** `load_staging_jsonl.py` derive ses colonnes des
cles de la premiere ligne du NDJSON : la cle nouvelle passe toute seule, **a condition que la
colonne de staging existe**. Sinon l'etape `108` echoue sur une colonne inconnue, apres une
passe qui vient de tourner des heures. C'est `apply_to_live_db.sql` qui la pose, et le
crawler l'applique lui-meme au debut des etapes `108` et `110` : rien a faire a la main.

**Langues : `fr` et `en` seulement, depuis la mesure du premier run.** Le run du dump du
2026-09-24 a mesure le volume (`doc/sql/archive/wikidata-v2-025-acceptance-20260927.txt`, section F3) :
toutes langues, environ 510 Mo sur les sept tables, dont 35 Mo seulement pour `fr` + `en`, soit
7 %. Sur `ITEM`, 411 Mo pour 18 Mo, avec 35 langues par entite en moyenne. Aucun consommateur ne
lit une autre langue, le filtre est donc pose a l'emission, dans `extract_aliases`. Reglage :
variable d'environnement `ALIAS_LANGUAGES`, `fr,en` par defaut, `*` pour tout garder. Le run
suivant reecrit la colonne en place a l'etape `110`, mais InnoDB ne rend pas au disque les pages
liberees : passer ensuite `OPTIMIZE TABLE T_WC_WIKIDATA_ITEM, T_WC_WIKIDATA_PERSON;` pour
recuperer la place (hors run, la table est reconstruite).

**Point de depart, mesure du 2026-09-20 avant le run**
(`doc/sql/archive/wikidata-v2-025-acceptance-20260920.txt`). Les sept tables cibles pesent **4 653 Mo**
au total, tres inegalement : `ITEM` 2 367, `PERSON` 1 404, `MOVIE` 458, `SERIE` 231,
`EPISODE` 99, `CHARACTER` 71, `SEASON` 23. C'est a ce total qu'il faudra comparer apres le
run, et c'est la seule mesure qui ait un sens avant, tout ce qui concerne la colonne valant
zero par construction. Relever au passage ce que la migration des alias ne pourra pas couvrir
pour les personnes : sur **172 179** lignes de `PERSON_V1` a `ALIASES` non vide, **151 262**
(87,9 %) existent dans `T_WC_WIKIDATA_PERSON` et **20 917** (12,1 %) n'y sont pas du tout.
Ces 12 % relevent de la couverture des entites, donc de WIKIDATA-CRAWLER-023, pas des alias :
aucun run de celui-ci ne les ramenera.

**Ce que ce depot ne fait pas.** Alimenter les colonnes `ALIASES` de T2S
(`tmdb-movie-preprocess`) et brancher l'affichage (`tmdb-front`) sont les deux etages en aval,
et ni l'un ni l'autre ne peut aboutir avant le run de celui-ci.

**Un blob, pas une table, volontairement.** Meme grain que `LABELS_JSON`, meme lecture
(`JSON_UNQUOTE(JSON_EXTRACT(..., '$.fr'))`), aucune jointure. Une table
`T_WC_WIKIDATA_ALIAS(ID_WIKIDATA, LANG, ALIAS)` n'aurait qu'un argument serieux, rendre la
recherche *par* alias indexable ; le jour ou la resolution d'entites le voudra, elle se derive
du blob par un `INSERT ... SELECT`, sans rejouer le dump. WIKIDATA-CRAWLER-016, close « sans
objet » en aout, a ete rouverte par ce ticket : la recherche de juillet cherchait un
consommateur qui *cherche* par alias, alors que les consommateurs vivants les *affichent*, et
`T_WC_T2S_ITEM` (process 40 de `tmdb-movie-preprocess`) relit `ITEM_V1.ALIASES` a chaque passe.

## V2 extensions: subclass graph, cached-entity facts, coordinates

**The P279 subclass graph is loaded since 2026-08-16.** `collect_subclass_edges` always wrote `/shared/pass1/subclass_edges.jsonl` (5 228 221 edges on a full dump), but nothing loaded it, so the class graph was invisible to SQL. It now lands in `T_WC_WIKIDATA_SUBCLASS` through the ordinary path (`STG_T_WC_WIKIDATA_SUBCLASS`, a `TableSpec`, a section at the end of `03_bulk_load_from_staging_FULL.sql`). The entity pools are derived from that graph at every run (`descendants_of_roots(MOVIE_ROOTS)` and friends), so what counts as a "film" is defined by the P279 edges Wikidata publishes that day; loading them makes that definition auditable. To backfill a run that predates the change, `12_bulk_load_subclass_only.sql` works while that run's `pass1` directory is still on disk. Reference figure, 2026-08-17: the transitive closure under `Q11424` (film) and `Q506240` (television film) holds **842 classes** on batch `wikidata_full_20260807_1043`, against 166 direct subclasses of `Q11424`. A drop in that figure is what an upstream reclassification looks like.

**`item_cache` emits `CACHED_ENTITY_PROPERTIES` since 2026-08-17** (the tuple in `wikidata_dump_etl.py`, rationale in the docstring of `emit_class_claims_for_cached_item`). `P31`/`P279` answer WIKIDATA-CRAWLER-020 track (a): `Q103618` "Academy Award for Best Actress" used to exist by name with zero statements. `P345`, `P569`, `P570`, `P577` serve -015, the decommission of the SPARQL crawlers. `P131`, `P17`, `P50`, `P7937` were added on 2026-10-09 (WIKIDATA-CRAWLER-021: place hierarchy for `tmdb-movie-preprocess` -048, source-work author and form for -055), `P625` on 2026-10-19 (-028), `P361` and `P527` on 2026-11-10 (WIKIDATA-CRAWLER-032: the family of an award category for `tmdb-movie-preprocess` -071, added ahead of a dump so they ride the next regular run; volume to be measured after that load, since they are emitted for every cached entity and not only for awards). `P1448` on 2026-11-14 (WIKIDATA-CRAWLER-035), the official names of a place, Latin script only (`VALUE_TYPE` `string` with `LANG_CODE`, like `P1476`), and the first qualifiers of the cached emitter: `P580` / `P582` (time values only) on `P17`, `P131` and `P1448`. Saint Petersburg then carries Leningrad 1924-1991 (in German, Polish, Romanian...: English official names are rare, so the name is mostly a "renamed since" signal), Chemnitz Karl-Marx-Stadt 1953-1990, Brno its four countries with their dates. Read by `selenium-tmdb` to write a Place of Birth as it was at the birth (SELENIUM-TMDB-019). `P175` (performer) on 2026-12-02 (WIKIDATA-CRAWLER-037): the performer of the song and single items seeded from the Wikipedia music sections, for `tmdb-movie-preprocess` -077 ("films that use a Queen song"); accepted at the cost of one 23 h replay of step 106 at the next monthly run. New `TableSpec` entries load the item_cache string values, qualifiers and qualifier time values, and the smoke test now fails when an item_cache output has no spec. The pass writes `T_WC_WIKIDATA_STATEMENT.jsonl` and value files under `/shared/item_cache`, loaded through matching `TableSpec` entries; no SQL change was needed. Acceptance: `SELECT COUNT(*) FROM T_WC_WIKIDATA_STATEMENT WHERE ID_WIKIDATA='Q103618'` returns non-zero, and Q2/Q3 of `doc/sql/wikidata-v2-awards-queries.sql` return rows. Measured after the first run carrying -021 (2026-10-13 dump, `doc/sql/check-021-cached-place-and-work-properties-20261017.txt`): 658 488 statements on cached items, `P17` 334 963, `P131` 206 198, `P50` 66 247, `P7937` 51 080. A cached place carries its historical parents and countries too (Paris has six `P131` and seven `P17`, France in `preferred`), so a reader of the hierarchy must keep the best rank.

**Coordinates (`globe-coordinate`) are a seventh value type since 2026-10-19 (WIKIDATA-CRAWLER-028, 1.1.0).** Local type `coordinate`, payload from `extract_coordinate_payload`; values in `T_WC_WIKIDATA_COORDINATE_VALUE`, qualifiers in `T_WC_WIKIDATA_QUALIFIER_COORDINATE_VALUE` (a P625 qualifier on a P915 statement is the exact spot of a shoot). Through `P625` in `CACHED_ENTITY_PROPERTIES`, item_cache emits the coordinates of cached places (about 306 000 items carry a P17 or a P131). Field meanings: `WIKIDATA.md`.

**P1476 (title) is read since 2026-11-03 (WIKIDATA-CRAWLER-031, 1.1.14), the only `monolingualtext` property ingested.** Main values only, stored as `VALUE_TYPE` `string` in `T_WC_WIKIDATA_STRING_VALUE`: the text in `VALUE_STRING`, the language in `LANG_CODE`, `WIKIDATA_DATATYPE` `monolingualtext` on the statement; no DDL. Read with `T_WC_WIKIDATA_STATEMENT.ID_PROPERTY = 'P1476'`. Consumer: `tmdb-movie-preprocess`, which builds the movie and series title alias tables from it (TMDB-MOVIE-PREPROCESS-069). Other `monolingualtext` properties (subtitle P1680, slogan, native label) stay out on purpose (`MONOLINGUAL_PROPERTIES`).

**Entity prune (step 114, WIKIDATA-CRAWLER-024).** Before 2026-10-17 the entity tables were never pruned, so an entity that fell out of scope or moved to another table kept its old row: 54 613 such rows, 50 340 entities in two tables (`doc/sql/check-024-entities-in-several-tables-20261017.txt`). `doc/sql/check-024-entity-prune-dry-run.sql` shows what the next run will remove.

## Cleanup of old import batches (step 114)

Step `114` runs at the very end of the pipeline and prunes leftovers from previous runs. Because the bulk load (step 110) is **upsert-only** and filtered to the current `IMPORT_BATCH_ID`, any statement that existed in an earlier run but is no longer emitted (its entity went out of scope, or the claim was deleted/edited in Wikidata) keeps its **old** `IMPORT_BATCH_ID` forever and is never overwritten. Over successive runs these stale "orphan" rows accumulate.

Step `114` deletes every target row whose `IMPORT_BATCH_ID` is **strictly older** than the current batch (the recommended `wikidata_full_YYYYMMDD_HHMM` id format sorts chronologically, so a plain string `<` is a valid "is older than" test). It cascades through the child value/URL/check tables (via a join to their old-batch parent) before deleting the four batch-stamped parents (`T_WC_WIKIDATA_STATEMENT`, `T_WC_WIKIDATA_STATEMENT_QUALIFIER`, `T_WC_WIKIDATA_MEDIA_RESOURCE`, `T_WC_WIKIDATA_MEDIA_RESOURCE_CHECK`).

It records `strwikidatacrawlercleanuprowsdeleted` (total rows removed) and `strwikidatacrawlercleanupbatchid` (the cutoff) as server variables. It is idempotent and safe to run on its own:

```bash
./wikidata-crawler.sh --start-step 114      # prune old batches only
```

**Safety guard.** The step refuses to delete anything unless the current `IMPORT_BATCH_ID` already has statements in `T_WC_WIKIDATA_STATEMENT`. This prevents a misconfigured or not-yet-loaded batch id from wiping every prior batch. It is a lighter, incremental alternative to `04_reset_for_full_rerun.sql`: the reset clears *everything* before a fresh rebuild, whereas step 114 keeps the current batch and removes only what is older.

This is what makes the reset unnecessary: step `114` performs the same deletion, but **after** the new data has landed instead of before. That single reordering is what turns a multi-day outage of the V2 tables into no outage at all. See "Rerun strategy: incremental by default (zero downtime)".

## Cleanup of old staging batches (step 115)

Step `115` is the staging counterpart of step `114`, and the last step of the pipeline. Step `108` deletes only the *current* `IMPORT_BATCH_ID` from the `STG_*` tables before loading it (that is what makes a `--start-step 108` resume safe), so without a final sweep every run leaves its predecessor behind, and staging grows one full batch per run: well over 100 M rows and several GB that nothing reads again.

Step `115` deletes every `STG_*` row whose `IMPORT_BATCH_ID` is **strictly older** than the current batch, using the same chronological-string comparison as step `114`. When it finishes, staging holds exactly one batch: the one that just loaded, still available for a `--start-step 110` re-load.

Two details worth knowing:

- **It deletes in chunks.** A whole previous batch is far more rows than step `114` ever touches, so the step issues `DELETE ... LIMIT 50000` in a loop and commits each chunk, instead of building one enormous undo log on a step whose whole point is to give disk space back. That also makes it interruptible: killing it mid-way loses nothing, and re-running finishes the job.
- **It is guarded twice.** It refuses to run unless the current batch is present in `STG_T_WC_WIKIDATA_STATEMENT` (otherwise a wrong or empty `IMPORT_BATCH_ID` would sort above every real batch and empty staging completely) **and** already present in `T_WC_WIKIDATA_STATEMENT` (older staging is the fallback until the bulk load has succeeded).

It records `strwikidatacrawlerstagingcleanuprowsdeleted`, `strwikidatacrawlerstagingcleanupbatchid` and `strwikidatacrawlerstagingcleanuplasttable` as server variables. Idempotent, and safe to run on its own:

```bash
./wikidata-crawler.sh --start-step 115      # prune old staging batches only
```

The table list comes from `TABLE_SPECS` in `load_staging_jsonl.py`, the same source step `108` uses, so a staging table added to the loader is pruned here automatically. The three `STG_T_WC_WIKIDATA_MEDIA_RESOURCE*` tables are not in that list because the pipeline never writes them (step `112` fills the target tables directly); `13_cleanup_staging_old_batches.sql` covers them anyway.

**InnoDB does not return freed pages to the filesystem.** The rows are gone and the space is reused by the next batch, but the `.ibd` files do not shrink. If you need the disk back on the host, run `OPTIMIZE TABLE` on the large staging tables at a quiet moment.

## Sauvegarde de la base apres un run (`backup-after-run.sh`)

**Since 2026-12-13 (DEPLOYMENT-021): one backup per batch, at the end of the chain.** The full dump is no longer made here. `tools/pv8-refresh-export.sh` makes it, with the Chroma archive, once the crawler, the `tmdb-movie-preprocess` run after it and the `embedding-update` pass after that have all finished; the demo server (ovh-pv8) reloads from that same dump. `backup-after-run.sh` now waits for `shared_data/pv8-refresh/ready.json` to name the batch, then writes the marker `.last-backup-batch` (which gated the purge below until 1.1.65) and sends the Discord message, so the message now means "batch processed end to end, database backed up". The safety net is `--dump`, the former behaviour: `run-if-new-dump.sh` calls it just before launching a new run, and it dumps at once only if the previous batch is still unmarked; if that dump fails, the new run does not start. The weekly Sunday 04:30 T2S backup is gone. What follows describes the dump `--dump` makes.

The end of a run is the right moment for a full database backup: the target tables carry the current batch, step `114` has removed the previous batches' rows and step `115` has cleared their staging. The database is then in the cleanest, smallest state of the week, and nothing will touch it for another three or four days.

That backup cannot be a step `116`. The backup script lives on the host, in `~/docker/tools/backupvaugouindb.sh`, which is not mounted into the crawler's container. The decision therefore stays on the host, where both are reachable.

**How the host knows a run succeeded.** The container runs with `--rm`, so once it exits nothing is left on the host and `/shared` is the only common ground. A successful run drops `/shared/last_successful_run.json` there:

```json
{"status": "SUCCESS", "import_batch_id": "wikidata_full_20260807_1043", "start_step": 101, "steps_executed": "101, 102, ...", "total_runtime": "3 days, 4 hours", "finished_at": "2026-08-10 14:22:07"}
```

`backup-after-run.sh` reads it, compares the batch id with the marker file `.last-backup-batch` in the stack directory, and backs up only when they differ. One run therefore produces exactly one backup, however many times the script is invoked. If the backup fails, the marker is **not** written, so the next hourly tick retries.

**No cron line to add.** `run-if-new-dump.sh` calls it on every hourly tick, before checking the dump. The order matters: if the dump turns out to be new, that same script wipes the shared volume and launches a run that will modify the database for three days, so the backup of the finished state has to go first. A backup failure is reported but does not block the launch.

**Work files purged after a successful run (1.1.6, WIKIDATA-CRAWLER-030; no longer waits for the backup since 1.1.65).** On the next hourly tick after the success, `run-if-new-dump.sh` deletes the dump and the outputs of the three passes from `/home/debian/docker/shared_data/wikidata-crawler` (about 130 GB), keeping only `last_successful_run.json`, which `backup-after-run.sh` reads. It acts only when the sentinel says `SUCCESS`. Until 1.1.65 (2026-12-18) it also waited for the batch to be in `.last-backup-batch`; since the backup became the end-of-chain export of `tools/pv8-refresh-export.sh`, which needs about 60 GB free, that wait locked the disk: on 2026-12-18, at 97 % (20 GB free), the export failed for lack of space while these 130 GB waited for it. The work files are not needed by the backup (it copies the database, `STG_%` excluded); losing the database before the export now costs a full run instead of a rerun of steps 108 to 115. Nothing needs the dump after that: `check_new_dump.py` compares the remote size with the server variable `strwikidatacrawlerdumpsize`, written by step 101 of every run. The cost is that rerunning a step of a finished run means downloading the dump again. Decided by Philippe on 2026-10-24, after the disk-full incident of 2026-10-20.

**Staging truncated after a successful run (1.1.7, WIKIDATA-CRAWLER-030; no longer waits for the backup since 1.1.65).** Under the same guard, `run-if-new-dump.sh` then runs `truncate_staging.py`, which `TRUNCATE`s every non-empty `STG_T_WC_WIKIDATA_*` table: the batch step 115 leaves behind is over 100 M rows that nothing reads (the front-end ignores staging, `backupvaugouindb.sh` excludes `STG_%`, step 108 of the next run reloads it from its own NDJSON). `TRUNCATE`, not `DELETE`, because only a rebuilt `.ibd` gives the space back to the filesystem. The script refuses unless the batch is loaded in `T_WC_WIKIDATA_STATEMENT` and no newer batch is staged; `.last-staging-truncate-batch` records the batch once done, so later hourly ticks skip the database. The structure stays, so step 108 has nothing to recreate, and the next run peaks at one batch of staging instead of two. Same cost as the file purge: resuming a finished run from step 108 or 110 now means rerunning its passes. `./run-if-new-dump.sh --dry-run` lists the tables and their size. Asked by Philippe on 2026-10-24.

By hand:

```bash
./backup-after-run.sh              # marque le lot si sa sauvegarde de fin de chaine existe
./backup-after-run.sh --dump       # dump complet tout de suite (le filet)
./backup-after-run.sh --wait       # attend la fin du conteneur en cours, puis sauvegarde
./backup-after-run.sh --force      # refait la sauvegarde d'un lot deja fait
./backup-after-run.sh --dry-run    # dit ce qu'il ferait, sans rien faire
```

`BACKUP_SCRIPT=/chemin/vers/autre.sh` overrides the script called; `STACK_DIR` and `SHARED_DIR` override the two directories. The backup script is invoked from its own directory (`cd` first), since a stack script usually expects to find its `.env` or `docker-compose.yml` next to it.

### Ce que fait le script appele, et pourquoi on verifie derriere lui

`backupvaugouindb.sh` (source: the `tools` repo since 2026-08-31, `tmdb-front` before that; deployed in `~/docker/tools/` since 2026-08-31, previously in `~/docker/damp-vaugouin-com/`) sources the database stack's `.env`, whose path is set inside the script and overridable with `ENV_FILE`, then runs `mariadb-dump` **inside** the database container via `docker exec`, writing `/backups/<db>-backup-<timestamp>.sql.gz` (a path inside that container).

Until 2026-08-31 its exit code could not be used as a success signal, for two independent reasons: it ended on `if [ $? -eq 0 ] ... else echo "Backup failed!"`, which **printed** the failure but never exited non-zero, so its status was that of the final `echo`, always `0`; and that internal `$?` was `gzip`'s rather than `mariadb-dump`'s, so an interrupted dump gave a truncated `.gz` and a cheerful "Backup successful!".

Both are fixed now, in the `tools` repo the scripts moved to. The five `backupvaugouindb*.sh` scripts share one implementation, `backupvaugouindb-common.sh`, which runs the dump pipeline under `set -o pipefail`, exits non-zero on any failure, refuses to run when a table pattern matches nothing (an empty table list makes `mariadb-dump` dump the *whole* database under a filename promising a subset), passes the password through `MYSQL_PWD` instead of the command line, and verifies both the size of the `.gz` and the presence of mariadb-dump's `-- Dump completed on` marker.

`backup-after-run.sh` nevertheless keeps its own three checks, in order: the exit code, the absence of `Backup failed!` / `Error:` in the output, and the **actual size** of the produced file, read back with `docker exec <container> stat -c %s <file>` from the path the script prints. Two reasons to keep them: the copy deployed on the VPS can lag behind the repo, and the caller of a backup should not depend on the callee's discipline for something that only fails once every few months. The floor is 1 MB (`TAILLE_MINIMALE`). If the confirmation line ever changes shape and the path cannot be parsed, the size check is skipped with a warning rather than failing the chain.

### Deux choses corrigees au passage

**Les tables de staging sont exclues de la sauvegarde complete.** `backupvaugouindb.sh` passe desormais un `--ignore-table` par table `STG_*` (26 aujourd'hui, resolues depuis `information_schema` a chaque execution, donc une nouvelle table de staging est couverte sans rien editer). Apres l'etape `115`, le staging contient encore le lot courant, plus de 100 millions de lignes, et le dump tourne avec `--skip-extended-insert`, un `INSERT` par ligne : les inclure doublait a peu pres la taille et la duree de la sauvegarde, pour des donnees entierement reconstructibles depuis le NDJSON encore present sur `/shared`. Consequence a la restauration : `--ignore-table` saute la structure **et** les donnees, donc une base restauree n'a plus de tables `STG_*`. L'etape `108` les recree (`apply_to_live_db.sql`), ou bien lancer `02_staging_and_triggers.sql` a la main.

**Le dump est maintenant un instantane coherent.** `--lock-tables=false` a ete remplace par `--single-transaction`, qui enveloppe tout le dump dans une transaction REPEATABLE READ ouverte sur un instantane coherent. Il ne verrouille rien (lecteurs et ecrivains continuent, InnoDB sert au dump les anciennes versions des lignes depuis l'undo log) et ne coute pas de temps mesurable. Ce qu'il coute : l'historique undo ne peut pas etre purge tant que la transaction est ouverte, donc un long dump sur une periode d'ecriture soutenue fait grossir l'undo tablespace et laisse du travail de purge derriere lui ; et un DDL sur une table en cours de dump (`ALTER`, `TRUNCATE`, `DROP`) attend le verrou de metadonnees du dump, ou casse le dump. Aucun des deux n'est un souci dans cette fenetre, puisque le crawler a fini quand la sauvegarde demarre. Le gain, lui, est reel : ce schema porte de vraies cles etrangeres entre `T_WC_WIKIDATA_STATEMENT` et ses tables de valeurs typees, et un dump lu table par table pendant plusieurs heures peut tres bien contenir un parent sans ses enfants.

## Media resolution (steps 112 & 113)

Step `112` translates V2 statement rows into the three resolution tables:

- `T_WC_WIKIDATA_MEDIA_RESOURCE`     — one row per `(ID_STATEMENT, source_platform, identifier)`
- `T_WC_WIKIDATA_MEDIA_RESOURCE_URL` — URL variants (page / watch / embed / thumbnail / file)
- `T_WC_WIKIDATA_MEDIA_RESOURCE_CHECK` — left empty (reserved for the optional HTTP-check job)

Sources covered:

| Source           | V2 input table                                              | Property filter | URL variants                |
|------------------|-------------------------------------------------------------|-----------------|-----------------------------|
| Wikimedia Commons | `T_WC_WIKIDATA_MEDIA_VALUE`                                | any             | `page`, `thumbnail`, `file` |
| YouTube          | `T_WC_WIKIDATA_EXTERNAL_ID_VALUE`                          | `P1651`         | `watch`, `embed`, `thumbnail` |
| Internet Archive | `T_WC_WIKIDATA_EXTERNAL_ID_VALUE`                          | `P724`          | `page`, `file`              |

Scope: only statements whose `ID_WIKIDATA` exists in `T_WC_WIKIDATA_MOVIE` / `SERIE` / `PERSON`. Deprecated and deleted statements are skipped.

All URLs are built from deterministic patterns — no network is hit during steps 112 / 113. Re-running step `112` is cheap and safe (`INSERT ... ON DUPLICATE KEY UPDATE`), so it is the right move whenever:

- a new wave of MOVIE / SERIE / PERSON entities is loaded,
- the URL patterns are changed in `07_resolve_media_resources.sql`,
- you want to refresh `LAST_RESOLVED_AT` timestamps with a new `IMPORT_BATCH_ID`.

Common command:

```bash
./wikidata-crawler.sh --start-step 112      # resolver + validation only (skips the dump ETL + bulk load)
```

Step `113` enforces non-zero row counts in `T_WC_WIKIDATA_MEDIA_RESOURCE` and `T_WC_WIKIDATA_MEDIA_RESOURCE_URL` and exposes per-platform counts as server variables (`strwikidatacrawlermediaresourcecommons`, `…youtube`, `…archive`).

A later, separate job is expected to populate `T_WC_WIKIDATA_MEDIA_RESOURCE_CHECK` via HTTP HEAD / GET. That job is deliberately not part of the main pipeline because of its network cost.

## Notes on outputs

The ETL produces NDJSON files in:

```text
/shared/pass1
/shared/pass2
/shared/item_cache
```

Plus one file at the root of the shared volume, `/shared/last_successful_run.json`, written at the end of a successful run and read from the host by `backup-after-run.sh` (see "Sauvegarde de la base apres un run").

Important generated files include:

- `T_WC_WIKIDATA_PROPERTY_METADATA.jsonl`
- `T_WC_WIKIDATA_MOVIE.jsonl`
- `T_WC_WIKIDATA_SERIE.jsonl`
- `T_WC_WIKIDATA_PERSON.jsonl`
- `T_WC_WIKIDATA_ITEM.jsonl`
- `T_WC_WIKIDATA_SEASON.jsonl`
- `T_WC_WIKIDATA_EPISODE.jsonl`
- `T_WC_WIKIDATA_CHARACTER.jsonl`
- `subclass_edges.jsonl` (pass1, the P279 graph loaded into `T_WC_WIKIDATA_SUBCLASS`)
- `T_WC_WIKIDATA_STATEMENT.jsonl`
- `T_WC_WIKIDATA_ITEM_VALUE.jsonl`
- `T_WC_WIKIDATA_STRING_VALUE.jsonl`
- `T_WC_WIKIDATA_EXTERNAL_ID_VALUE.jsonl`
- `T_WC_WIKIDATA_MEDIA_VALUE.jsonl`
- `T_WC_WIKIDATA_TIME_VALUE.jsonl`
- `T_WC_WIKIDATA_QUANTITY_VALUE.jsonl`
- `T_WC_WIKIDATA_COORDINATE_VALUE.jsonl` (also under `item_cache`: P625 on cached places)
- `T_WC_WIKIDATA_STATEMENT_QUALIFIER.jsonl`
- `T_WC_WIKIDATA_QUALIFIER_ITEM_VALUE.jsonl`
- `T_WC_WIKIDATA_QUALIFIER_STRING_VALUE.jsonl`
- `T_WC_WIKIDATA_QUALIFIER_EXTERNAL_ID_VALUE.jsonl`
- `T_WC_WIKIDATA_QUALIFIER_MEDIA_VALUE.jsonl`
- `T_WC_WIKIDATA_QUALIFIER_TIME_VALUE.jsonl`
- `T_WC_WIKIDATA_QUALIFIER_QUANTITY_VALUE.jsonl`
- `T_WC_WIKIDATA_QUALIFIER_COORDINATE_VALUE.jsonl`

## Minimal reminder for future you

Before the next full run:

- delete `latest-all.json.bz2`
- change `IMPORT_BATCH_ID` in `.env`
- **do not** run `04_reset_for_full_rerun.sql` — the target tables stay live and get upserted in place
- **do not** clear staging: step `115` does it at the end of the run
- rebuild Docker image
- run with `docker run -d`
- watch with `docker logs -f wikidata-crawler`
- start from `--start-step 101`
- step `114` auto-prunes target rows from older `IMPORT_BATCH_ID`s, which is what replaces the up-front reset, and it runs only once the new data is in
- step `115` does the same for staging, so the run ends with exactly one batch staged

## Additional references

- use `WIKIDATA.md` for the detailed conceptual model
- use `wikidata_dump_etl_README.md` for lower-level ETL and pass details

## Front-end consumption

The PHP front-end (`tmdb-front`) reads V2 directly:

- `lib/global-light.inc.php` exposes `f_wikidataallpropertiesv2($struilang, $stritemidwikidata, $strsep, $strexcludedproperties)`.
- It joins `T_WC_WIKIDATA_STATEMENT` with the six main typed value tables, attaches qualifiers from `T_WC_WIKIDATA_STATEMENT_QUALIFIER` + qualifier value tables, and resolves item labels against `T_WC_WIKIDATA_MOVIE` / `SERIE` / `PERSON` / `ITEM` (with a `LABELS_JSON` lookup for the UI language and a `LABEL_EN` fallback).
- Helper functions `f_wikidataitemlabel_v2`, `f_wikidataformattimevalue_v2`, and `f_wikidataformatqualifiers_v2` live in the same file.
- It is invoked from every `lib/*.inc.php` companion that renders Wikidata data (movie, serie, person, season, episode, award, death, group, movement, nomination, criterion, technical, list, t2scollection, t2stopic, t2slist, and `wikidata-query.inc.php`).

**V1 fallback.** `f_wikidataallpropertiesv2` probes `T_WC_WIKIDATA_STATEMENT` for the entity first; if no V2 statement exists for that `ID_WIKIDATA`, it transparently delegates to the legacy `f_wikidataallproperties` (which reads V1's `T_WC_WIKIDATA_ITEM_PROPERTY`). This keeps entity types not yet populated in V2 (e.g. some `technical.php` / `movement.php` records) from rendering an empty block.
