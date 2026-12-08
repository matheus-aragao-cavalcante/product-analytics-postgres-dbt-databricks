# Architecture Decision Records (ADRs)

Short records of the key engineering decisions and trade-offs made in `product-analytics-postgres-dbt-databricks`.

---

## ADR-001: External Python extraction + Unity Catalog Volume + `COPY INTO`

- **Context:** Databricks Free Edition does not support CDC Lakeflow Connect connectors and restricts outbound internet access to a limited set of trusted domains, so in practice Lakehouse Federation cannot reach an external PostgreSQL database.
- **Decision:** Run `psycopg 3` incremental extraction outside Databricks (locally or in GitHub Actions), land typed immutable `<batch_id>.parquet` files into a Unity Catalog Volume via the Databricks SDK Files API, and load Bronze Delta tables inside Databricks with idempotent `COPY INTO`.
- **Trade-offs:** Adds an external runner step and cannot capture physical `DELETE` statements. In return, the pipeline runs end-to-end at zero cost, stays 100% reproducible, and cleanly separates extraction credentials from the warehouse. Paid-workspace alternatives (Federation, Lakeflow Connect PostgreSQL) are documented in [architecture.md](architecture.md).

---

## ADR-002: Dual-target dbt Core 1.12 (DuckDB + Databricks) with offline SQL validation

- **Context:** Contributors and GitHub Actions CI need fast, free, repeatable end-to-end tests without requiring Databricks credentials, yet SQL written for DuckDB can silently break on Databricks SQL.
- **Decision:** Pin `dbt-core>=1.12.0,<1.13` (Apache-2.0) with both `dbt-duckdb` (`dev`/`ci`) and `dbt-databricks` (`databricks`). Keep all SQL portable via dbt cross-database macros and adapter-dispatched `stage_landing`. In CI, parse **both** targets with deprecations as errors, run `scripts/dbx_offline_compile.py` (stubbing the Databricks connector with no network calls), and validate every compiled `.sql` file with `sqlglot(read="databricks")` plus a DuckDB-ism denylist (`scripts/check_databricks_sql.py`).
- **Trade-offs:** Slightly restricts adapter-specific SQL sugar in models. The offline gate compiles every model's **full-refresh** SQL only: incremental branches (`is_incremental()` is false without a workspace), post-hooks such as `prune_events`, and run-operation macros such as `databricks__stage_landing` are not rendered offline and are first exercised on a real workspace, together with other runtime behaviors (Delta `merge`, serverless job execution).

---

## ADR-003: In-PostgreSQL salted SHA-256 PII hashing

- **Context:** `public.users.email` is PII and should never land in analytics storage or travel over the network in clear text, yet analytics must still identify and exclude internal QA accounts (`@stridely.test`).
- **Decision:** Hash emails inside PostgreSQL using built-in `sha256()` (PG 11+, no extension needed) with a secret `APP_PII_SALT` (`email_sha256`), and project only the lowercased domain (`email_domain`). Raw `email` is omitted from `USERS_SCHEMA` and enforced by automated tests.
- **Salt guardrail:** A salted hash is only as private as its salt: with a known salt, a dictionary of candidate emails reverses the hash. The public development salt (`DEV_PII_SALT = "trailmint-local-dev-salt"` in `ingestion/config.py`) is therefore used by default only for `synth`, whose data is fictional. `python -m ingestion extract` exits with code 2 when `APP_PII_SALT` is unset or equals the development salt, unless `--allow-dev-salt` is passed (for local throwaway databases only). CI and `pipeline.yml` both supply `APP_PII_SALT`.
- **Trade-offs:** Rotating `APP_PII_SALT` changes future hashes (historical join continuity requires keeping the salt stable per environment). Raw emails cannot be recovered from the lakehouse without the salt, which is intentional.

---

## ADR-004: Keyset `(updated_at, id)` extraction and an `id` high-water mark, both with a 10-minute overlap

- **Context:** Mutable operational tables can commit slightly out of timestamp order (in-flight transactions) and share identical `updated_at` timestamps. `events` is high-volume and append-only, but its `IDENTITY` id is assigned at insert, not at commit: a transaction holding a lower id can commit after a higher id was already read, so a strict `id > hwm` filter would skip that row forever.
- **Decision:** Paginate mutable tables deterministically with `(updated_at, id)` keyset cursors and re-read a 10-minute overlap window before the saved watermark, deduplicating in dbt staging via `QUALIFY row_number() OVER (PARTITION BY id ORDER BY updated_at DESC, _extracted_at DESC, _batch_id DESC) = 1`. Extract `events` with `WHERE (id > hwm OR created_at >= max_created_at - 10 minutes)`, paginated on `id`; the watermark stores both the id high-water mark and `max_created_at`, and staging plus `fct_events` de-duplicate re-read rows on `event_id`. Watermarks never move backwards: events keep the larger id and `created_at`, and mutable tables keep the larger `(updated_at, id)` pair, so a hard-deleted tail row cannot pull the cursor back. Handle user deletions via soft deletes (`users.deleted_at`).
- **Trade-offs:** Every run re-lands the overlap window of every table (cheap, and it keeps the reporting clock aligned across tables). A transaction that stays open longer than the overlap window can still be missed; that bound is the same for events and for the mutable tables, and `EXTRACT_OVERLAP_MINUTES` widens it. Watermark extraction cannot detect hard `DELETE` statements. If physical deletes occur in production, switch to logical-replication CDC (Lakeflow Connect PostgreSQL).

---

## ADR-005: Flatten known `events.properties` JSONB keys at extraction

- **Context:** DuckDB and Databricks SQL use different JSON extraction functions (`json_extract_string` vs `get_json_object` / `:` variant syntax).
- **Decision:** Flatten the four analytics-relevant JSONB keys (`workout_type`, `paywall_variant`, `source_screen`, `plan_id`) during PostgreSQL extraction / PyArrow serialization while preserving the full canonical JSON string in `properties_json`.
- **Trade-offs:** Adding a new top-level analytics property requires updating `ingestion/schemas.py` and `SELECT_COLUMNS_SQL`, but keeps all dbt SQL 100% dialect-portable and strongly typed in Parquet.

---

## ADR-006: New dbt Semantic Layer specification & deprecation-free YAML

- **Context:** dbt Core 1.12 ships the updated Semantic Layer spec (`semantic_model` on models, simple metrics on models, ratio/derived metrics top-level, YAML `time_spine`) and strict YAML conventions (`data_tests:`, `arguments:`, `config:`). Legacy `semantic_models:` / `measures:` emit warnings in dbt v2 (`dbt-oss`).
- **Decision:** Author all YAML deprecation-free from day one using the new semantic-layer spec on `dim_date` as the time spine, enforce `--warn-error-options '{"error": ["Deprecations"]}'` on both `databricks` and `ci` targets in CI, and run `dbt parse --use-v2-parser` as a non-blocking forward-compatibility check.
- **Trade-offs:** Requires `dbt-core 1.12.x` and `dbt-metricflow 0.16.x` (pinned in `requirements.in` / `requirements.txt`).

---

## ADR-007: Reconstructing historical MRR from settled payments and customer-grain movement classification

- **Context:** Operational `subscriptions` stores only current state, and a timestamp snapshot (`snap_subscriptions`) only observes state on dbt run dates — it cannot backfill history that occurred between runs or before the snapshot existed.
- **Decision:** Reconstruct paid coverage periods (`int_subscriptions__paid_periods`) from settled `payments`, current `subscriptions` periods, and cancellation timestamps, bridging renewal gaps up to 7 days and identifying historical plans via distinct catalog list prices. Classify MRR movements (`new`, `expansion`, `contraction`, `churned`, `reactivation`) at **customer grain** before allocating by plan so plan switches reconcile cleanly and `fct_subscription_churn_monthly` measures true logo-level retention.
- **Trade-offs:** Custom discounts or historical list-price changes would require a dedicated invoice-line / price-version table in the operational database.

---

## ADR-008: Incremental `fct_events` with adapter-dispatched strategy and post-hook pruning

- **Context:** `events` is the largest table (~300k rows at default scale) and benefits from incremental builds, yet late-arriving retries or soft-delete updates can remove previously canonical events from `int_events__eligible`.
- **Decision:** Materialize `fct_events` incrementally with `unique_key='event_id'`, switching `incremental_strategy` on `target.type` (`'merge'` on Databricks, `'delete+insert'` on DuckDB), reprocessing changed versions/session links, and running `prune_events()` in a post-hook to delete rows that no longer qualify in `int_events__eligible`.
- **Trade-offs:** The post-hook adds a lightweight anti-join delete on incremental runs, ensuring incremental output matches a full refresh even after late account or retry changes.

---

## ADR-009: Supabase IPv4 shared pooler in session mode (`:5432`)

- **Context:** Supabase direct hosts (`db.<ref>.supabase.co:5432`) are IPv6-only unless a paid add-on is enabled, and GitHub Actions runners lack IPv6 connectivity. Meanwhile, Supabase's transaction pooler on port `6543` disables prepared statements, which breaks `psycopg 3` auto-prepared queries.
- **Decision:** Standardize on the Supabase IPv4 shared pooler in **session mode on port `5432`** with user `analytics_ro.<REF>` and `sslmode=require` (hardening option: `sslmode=verify-full`), and emit clear startup warnings in `ingestion/config.py` if a DSN uses the direct host, port `6543`, or omits `sslmode`.
- **Trade-offs:** Session mode holds one backend slot per open connection, so the `analytics_ro` role enforces `CONNECTION LIMIT 3` and the extractor reads sequentially per table.

---

## ADR-010: Warehouse-mode `dbt_task` bundle without `resources.catalogs` or schedules

- **Context:** On Databricks Free Edition, `resources.catalogs` fails (`Metastore storage root URL does not exist`), development `mode:` prefixes resource names, and daily triggers risk exhausting Free Edition quotas.
- **Decision:** Declare only `resources.schemas.raw`, `resources.volumes.landing`, and a single `resources.jobs.dbt_build` job in `resources/product_analytics.yml` using warehouse-mode `dbt_task` on serverless `environment_version: "5"` with pinned `dbt-core` / `dbt-databricks`. Exclude `dbt/profiles.yml` from bundle sync, include `dbt/dbt_packages/**` (populated by `dbt deps`), exclude `unit_test` from warehouse builds, omit `mode:`, and leave schedules out of the bundle (orchestrated externally via GitHub Actions `pipeline.yml`).
- **Trade-offs:** `dbt deps` must run before `databricks bundle deploy` (handled automatically in `pipeline.yml`), and unit tests execute only in CI/local DuckDB.

---

## ADR-011: Watermark state stored in the Unity Catalog Volume

- **Context:** GitHub Actions caches are evicted after 7 days without use, so a weekly or manual `pipeline.yml` could silently lose its watermarks and re-extract everything.
- **Decision:** Keep the per-table watermark JSON files in the landing Volume at `/Volumes/<catalog>/<schema>_raw/landing/_state/app/`. `pipeline.yml` runs `python -m ingestion state pull` before extracting (no remote state yet means a notice and a full first extract) and `python -m ingestion state push` only after the Parquet upload succeeded. `_state/` is a sibling of `app/`, so the `COPY INTO` paths (`/landing/app/<table>`) never read it.
- **Trade-offs:** State and data live in the same Volume (one place to back up or reset); concurrent pipeline runs must not overlap, which the workflow's `concurrency` group already enforces.
