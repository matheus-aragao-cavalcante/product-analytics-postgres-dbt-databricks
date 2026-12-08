# Architecture

This repository implements an end-to-end Analytics Engineering pipeline for **Trailmint** (a fictional freemium fitness app). The same **dbt Core 1.12 (Apache-2.0)** project runs locally and in CI on **DuckDB** and deploys to **Databricks Free Edition** via **Declarative Automation Bundles (formerly Databricks Asset Bundles)** and **Lakeflow Jobs**.

## End-to-end data flow

```mermaid
flowchart LR
    PG["PostgreSQL / Supabase (public schema)"] --> EX["External Python Extractor (psycopg 3)"]
    SYN["Synthetic Generator (seed 42)"] --> PQ["Immutable Typed Parquet (PyArrow)"]
    EX --> PQ
    PQ --> LOCAL["Local Landing (./data/landing/app)"]
    PQ --> VOL["UC Volume (/Volumes/workspace/product_analytics_raw/landing/app)"]
    LOCAL --> DUCK["Bronze: DuckDB Raw Views (main_raw)"]
    VOL --> DELTA["Bronze: Databricks Raw Delta (COPY INTO)"]
    DUCK --> STG["Silver: 8 Staging Views (cast, CDC dedup, retry filter)"]
    DELTA --> STG
    STG --> INT["Intermediate: 17 Models (eligibility, activity, MRR engine)"]
    INT --> MARTS["Gold: 14 Marts (core, product, revenue)"]
    STG --> SNAP["SCD2 Snapshot (snap_subscriptions)"]
    MARTS --> MF["MetricFlow Semantic Layer (4 semantic models, 13 metrics)"]
    MARTS --> EXP["Exposure: Product Health AI/BI Dashboard"]
```

## Layer responsibilities

### 1. External ingestion (`ingestion/`)
Because Databricks Free Edition does not support CDC Lakeflow Connect connectors and restricts outbound internet access to a limited set of trusted domains (so Lakehouse Federation cannot reach an external PostgreSQL database in practice), extraction runs externally (locally or in GitHub Actions [`.github/workflows/pipeline.yml`](../.github/workflows/pipeline.yml)):

- **PostgreSQL client (`ingestion/postgres_client.py`):** Uses `psycopg 3` with server-side named cursors and `SET TIME ZONE 'UTC'` per connection. Mutable tables (`plans`, `users`, `sessions`, `workouts`, `subscriptions`, `payments`) paginate deterministically via `(updated_at, id)` keyset cursors with a configurable 10-minute overlap window. Append-only `events` advance by an integer `id` high-water mark and also re-read a `created_at` overlap window (`WHERE id > hwm OR created_at >= max_created_at - 10 minutes`, paginated on `id`), because an identity id is assigned at insert and a lower id can commit after a higher one was read. Watermarks never move backwards.
- **In-DB PII boundary:** Raw `public.users.email` never leaves PostgreSQL. The extraction `SELECT` computes `email_sha256` inside PostgreSQL (`encode(sha256(convert_to(%(pii_salt)s || ':' || lower(trim(email)), 'UTF8')), 'hex')`) alongside non-PII `email_domain` so dbt staging can exclude internal QA accounts (`@stridely.test`) without storing emails.
- **JSONB flattening:** Four known `events.properties` keys (`workout_type`, `paywall_variant`, `source_screen`, `plan_id`) are extracted in SQL/Python alongside canonical `properties_json` so downstream dbt models avoid adapter-specific JSON syntax.
- **Landing contract (`ingestion/schemas.py`):** Enforces explicit PyArrow types — naive UTC `timestamp('us')` (never nanoseconds), `decimal128(18, 2)` for USD amounts, `int64`/`string` IDs, and mandatory `_extracted_at` + `_batch_id` audit columns. See [landing_contract.md](landing_contract.md).
- **Immutable batches & upload (`ingestion/landing.py`):** Files are written as `<batch_id>.parquet` locally or uploaded to `/Volumes/<catalog>/<schema>_raw/landing/app/<table>/<batch_id>.parquet` via the Databricks SDK Files API (`files.create_directory` + `files.upload_from(..., overwrite=True)`) with exponential backoff and jitter.
- **Watermark state (`ingestion/state.py`):** One JSON file per table under `STATE_DIR`. In `pipeline.yml` the files live durably in the landing Volume (`/Volumes/<catalog>/<schema>_raw/landing/_state/app/`): `python -m ingestion state pull` runs before the extract and `state push` only after a successful upload. `_state/` is a sibling of `app/`, so `COPY INTO` never reads it.
- **PII salt guardrail:** `extract` exits with code 2 when `APP_PII_SALT` is unset or equals the public development salt, unless `--allow-dev-salt` is passed for a local throwaway database.
- **Known limitation (hard deletes):** Watermark extraction cannot observe physical `DELETE` statements. User account deletion is handled explicitly via `users.deleted_at`.

### 2. Bronze landing (`dbt/macros/stage_landing.sql`)
An adapter-dispatched dbt operation (`dbt run-operation stage_landing`) bridges local Parquet and Databricks Unity Catalog Volumes without changing any downstream SQL:

- **DuckDB (`duckdb__stage_landing`):** Creates `<target.schema>_raw` (`main_raw`) and replaces one view per table over `read_parquet('<LANDING_DIR>/app/<table>/*.parquet', union_by_name = true)`.
- **Databricks (`databricks__stage_landing`):** Executes `CREATE TABLE IF NOT EXISTS <catalog>.<schema>_raw.<table> TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')` (landed naive-UTC timestamps are inferred as `TIMESTAMP_NTZ`) followed by idempotent `COPY INTO` from `/Volumes/<catalog>/<schema>_raw/landing/app/<table>` with `FILEFORMAT = PARQUET`, `FORMAT_OPTIONS ('mergeSchema' = 'true')`, and `COPY_OPTIONS ('mergeSchema' = 'true')`. Because every batch file has a unique immutable name, `COPY INTO` skips already-loaded files automatically.

### 3. Silver staging (`dbt/models/staging/`)
Eight staging views (`stg_app__*` plus `stg_app__extract_clock`) explicitly cast every column to portable SQL types and neutralize source data-quality traps:

- **CDC deduplication:** `QUALIFY row_number() OVER (PARTITION BY id ORDER BY updated_at DESC, _extracted_at DESC, _batch_id DESC) = 1` resolves overlapping windows and late cross-batch updates.
- **SDK retry deduplication (`stg_app__events`):** After exact `event_id` deduplication, adjacent same-user, same-`event_name` events separated by `<= 2 seconds` are grouped into a retry chain; only the first event in each chain is kept.
- **Normalization & QA tagging (`stg_app__users`):** Blank/padded/lowercase `country_code` values are trimmed, uppercased, and nulled when blank; accounts with `email_domain = 'stridely.test'` are flagged `is_internal = true`.
- **Source freshness:** Configured on the `app` source using `loaded_at_field: _extracted_at` (`warn_after: 24h`, `error_after: 48h`).

### 4. Intermediate & Gold marts (`dbt/models/intermediate/`, `dbt/models/marts/`)
- **Intermediate (17 views):** Establishes the UTC observation clock (`int_reporting_bounds`, `int_reporting_months`), filters internal accounts while preserving pre-deletion customer activity and full billing history (`int_users__customers`, `int_*__eligible`), builds daily core activity (`int_user_activity_daily`), computes activation and trial milestones (`int_users__milestones`, `int_trials__outcomes`), and reconstructs monthly MRR balances and movements (`int_subscriptions__paid_periods` → `int_subscriptions__monthly` → `int_mrr__user_plan_balances` / `int_mrr__user_balances` → `int_mrr__movements`).
- **Gold core marts (7 tables):** `dim_date` (generated via `dbt_utils.date_spine`, also serving as the MetricFlow day time spine), `dim_plans`, `dim_users` (enforced contract), `fct_sessions`, `fct_workouts`, `fct_payments`, and incremental `fct_events` (`merge` on Databricks, `delete+insert` on DuckDB, with `prune_events()` post-hook to remove events invalidated by late deduplication or account changes).
- **Gold product & revenue marts (7 tables):** `fct_active_users_daily`, `fct_retention_cohorts` (enforced contract), `fct_activation_funnel`, `fct_user_milestones`, `fct_trials`, `fct_mrr_monthly` (enforced contract), and `fct_subscription_churn_monthly`.
- **SCD2 snapshot (`dbt/snapshots/_snapshots.yml`):** `snap_subscriptions` tracks observed subscription versions using the `timestamp` strategy on `updated_at` with portable `dbt_valid_to_current: "cast('9999-12-31' as timestamp)"`.
- **Semantic Layer & exposure:** Built on the latest dbt Semantic Layer spec (`semantic_model: {enabled: true}` on 4 marts, 10 simple metrics + 3 top-level ratio metrics in `dbt/models/marts/_metrics.yml`), plus the `product_health` dashboard exposure (`dbt/models/_exposures.yml`).

## Schema layout & dual-target portability

| Layer | Local / CI (`duckdb`) | Databricks Free Edition (`databricks`) |
| --- | --- | --- |
| Raw / Bronze | `main_raw` (views over local Parquet) | `workspace.product_analytics_raw` (Delta tables + `landing` Volume) |
| Staging / Silver | `main_staging` (views) | `workspace.product_analytics_staging` (views) |
| Intermediate | `main_intermediate` (views) | `workspace.product_analytics_intermediate` (views) |
| Marts / Gold | `main` (tables / incremental) | `workspace.product_analytics` (Delta tables / incremental) |
| Snapshots | `main_snapshots` | `workspace.product_analytics_snapshots` |

Every SQL model uses portable dbt cross-database macros (`dbt.date_trunc`, `dbt.dateadd`, `dbt.datediff`, `dbt_utils.date_spine`), explicit `cast(x as type)` syntax, and `QUALIFY`. CI checks Databricks SQL compatibility with **no workspace** by running `scripts/dbx_offline_compile.py` followed by `scripts/check_databricks_sql.py` (`sqlglot` with `read="databricks"` plus a denylist of DuckDB-only functions). The offline compile renders every model's **full-refresh** SQL; incremental branches (`is_incremental()` is false without a workspace), post-hooks such as `prune_events`, and run-operation macros such as `databricks__stage_landing` are not rendered offline and are first exercised on a real workspace.

## Least-privilege PostgreSQL role (Supabase / self-hosted)

For real PostgreSQL or Supabase extraction, create a dedicated read-only role and connect through the **Supabase IPv4 shared pooler in session mode on port `5432`** (never the IPv6-only direct host from GitHub runners, and never transaction pooler port `6543`, which breaks `psycopg 3` auto-prepared statements):

```sql
CREATE ROLE analytics_ro LOGIN PASSWORD '<strong-password>';
GRANT USAGE ON SCHEMA public TO analytics_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO analytics_ro;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
    GRANT SELECT ON TABLES TO analytics_ro;
ALTER ROLE analytics_ro CONNECTION LIMIT 3;
```

```text
# Supabase shared pooler DSN (session mode, IPv4, SSL required; use sslmode=verify-full + CA for stricter hardening):
PG_DSN=postgresql://analytics_ro.<PROJECT_REF>:<PASSWORD>@aws-<INDEX>-<REGION>.pooler.supabase.com:5432/postgres?sslmode=require
```

---

## Production alternatives (paid workspace; not runnable on Free Edition)

Databricks Free Edition does not support CDC Lakeflow Connect connectors and restricts outbound internet access to a limited set of trusted domains, so in practice Lakehouse Federation cannot reach an external PostgreSQL database. On a **paid Databricks workspace**, teams typically replace the external Python extractor with one of two Databricks-native ingestion patterns (no federated source is declared in this repo's dbt project so the Free Edition and CI paths remain self-contained):

### 1. Unity Catalog Lakehouse Federation (zero-copy read-only queries)

Lakehouse Federation exposes PostgreSQL tables as a read-only foreign catalog in Unity Catalog, pushing down filters, projections, limits, and aggregates (join pushdown is Preview; window functions execute in Databricks). With **dbt-databricks >= 1.12.1**, foreign catalog tables work directly as dbt sources (`get_columns_in_relation` handles foreign tables). Serverless compute cannot reach IPv6-only hosts, so Supabase requires the IPv4 shared pooler host on port `5432` (or the paid IPv4 add-on).

```sql
CREATE CONNECTION app_pg TYPE postgresql
OPTIONS (
  host '<pooler-host>',
  port '5432',
  user secret('<scope>', '<user-key>'),
  password secret('<scope>', '<pw-key>')
);

CREATE FOREIGN CATALOG IF NOT EXISTS supabase_app
USING CONNECTION app_pg OPTIONS (database 'postgres');

-- Ad-hoc pushdown query (e.g. for custom SQL or in-DB PII hashing before landing):
SELECT * FROM remote_query(
  'app_pg',
  database => 'postgres',
  query => 'SELECT id, updated_at FROM public.users'
);
```

References: [Databricks Lakehouse Federation for PostgreSQL](https://docs.databricks.com/aws/en/query-federation/postgresql) · [Supabase database connections](https://supabase.com/docs/guides/database/connecting-to-postgres).

### 2. Lakeflow Connect for PostgreSQL (managed WAL logical-replication CDC)

For continuous, low-latency ingestion that also captures **hard deletes** (`DELETE` WAL records), Databricks offers **Lakeflow Connect for PostgreSQL**:

- **Gateway architecture (Public Preview, Dec 2026):** Ingestion gateway runs on classic compute; ingestion pipeline writes managed Delta tables in Unity Catalog.
- **Integrated CDC pipeline (Beta as of Nov 2026):** Runs end-to-end on serverless compute without managing a separate classic gateway cluster.
- **PostgreSQL prerequisites:** `wal_level = logical`, a PostgreSQL publication, a `pgoutput` replication slot, and appropriate `REPLICA IDENTITY` on tracked tables.
- **Supabase requirements:** Logical replication is not supported through the shared pooler — it requires the **direct connection**, the **IPv4 add-on** (for serverless/IPv4 egress), and an **XL or larger** Supabase compute instance.

References: [Lakeflow Connect PostgreSQL (gateway)](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/postgresql) · [Lakeflow Connect PostgreSQL (integrated pipeline)](https://docs.databricks.com/aws/en/ingestion/lakeflow-connect/postgresql-integrated-pipeline) · [Supabase manual logical replication setup](https://supabase.com/docs/guides/database/replication/manual-replication-setup).

### 3. Lakebase Change Data Feed (roadmap option)

Databricks Lakebase (managed Postgres OLTP) exists in Free Edition (1 project), but **Lakebase Change Data Feed (CDF)** rejects default-storage Unity Catalog catalogs (the only storage type on Free Edition). On paid workspaces with external/managed cloud storage catalogs, Lakebase CDF provides a native OLTP-to-Lakehouse path without external extractors.

Reference: [Databricks Lakebase Change Data Feed](https://docs.databricks.com/aws/en/oltp/projects/lakebase-cdf).
