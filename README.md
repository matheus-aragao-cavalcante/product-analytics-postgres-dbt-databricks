# Product Analytics — PostgreSQL + dbt + Databricks

<p align="center"><img src="docs/assets/dashboard-hero.svg" alt="Product Analytics animated banner" width="100%"></p>

Turn a fictional fitness app's PostgreSQL database into trusted product and subscription metrics with **dbt Core 1.12**, DuckDB, and Databricks Free Edition.

[![CI](https://github.com/matheus-aragao-cavalcante/product-analytics-postgres-dbt-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/matheus-aragao-cavalcante/product-analytics-postgres-dbt-databricks/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![dbt Core 1.12](https://img.shields.io/badge/dbt%20Core-1.12-FF694B?logo=dbt&logoColor=white)](https://docs.getdbt.com/docs/core-versions)
[![Databricks Free Edition](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)](docs/databricks-free-edition.md)
[![DuckDB](https://img.shields.io/badge/DuckDB-local%20%26%20CI-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)

![Animated project overview: source system, lakehouse pipeline, dbt lineage, tests and KPIs](docs/assets/product-analytics-postgres-dbt-databricks-preview.gif)

[1080p MP4](presentation/product-analytics-postgres-dbt-databricks.mp4) · [Poster PNG](presentation/product-analytics-postgres-dbt-databricks-poster.png) · [Source of the animation](presentation/index.html): a self-contained canvas page that can export itself to MP4 in Edge or Chrome. Every number it shows comes from this repository's own build.

### Dashboard at a glance

<p align="center"><img src="docs/assets/dashboard-kpis.svg" alt="Product Analytics KPI dashboard" width="100%"></p>

<p align="center"><sub>Every number comes from this repository's synthetic data and own build.</sub></p>

**Jump to:** [Questions answered](#what-it-answers) | [KPIs](#sample-kpi-snapshot-synthetic-data) | [Architecture](#architecture) | [Run it](#run-it-locally-in-5-minutes) | [CI gates](#quality-gates-ci)

## Why this project

**Trailmint** is a fictional freemium fitness app (iOS, Android, web) offering a Premium subscription ($9.99/month or $79.99/year with a 7-day free trial) backed by a Supabase-compatible PostgreSQL database. As a product grows, growth, product, and finance teams ask the same core questions — are new users reaching activation, do they return week over week, do trials convert, and what moved MRR this month — yet every ad-hoc query defines "active user", "cohort retention", and "churn" differently.

This repository builds **one governed, tested, and documented source of truth** in **dbt Core 1.12 (Apache-2.0), validated with the dbt v2 parser** (with `dbt-oss` as the Apache-2.0 v2 option). The same SQL models run locally and in CI on **DuckDB** and deploy to **Databricks Free Edition** via Declarative Automation Bundles (formerly Databricks Asset Bundles) and Lakeflow Jobs. Email PII is salted and hashed inside PostgreSQL so raw addresses never leave the operational database.

## What it answers

| Business question | Primary dbt mart(s) | Metric(s) |
| --- | --- | --- |
| How many customers are active daily, weekly, and monthly, and how sticky is the app? | `fct_active_users_daily` | `daily_active_users`, `weekly_active_users`, `monthly_active_users`, `active_user_stickiness` |
| What share of signups reach the "aha" moment (3+ completed workouts within 7 days)? | `fct_user_milestones` | `activated_users`, `eligible_signups`, `activation_rate` |
| Where do users drop off from signup through onboarding, first workout, activation, trial, and paid? | `fct_activation_funnel` | — (cohort × step mart) |
| Do weekly signup cohorts return in weeks 1, 2, 4, and beyond? | `fct_retention_cohorts` | — (signup-week × week-N mart) |
| What share of mature free trials convert to a settled paid subscription? | `fct_trials` | `converted_trials`, `eligible_trials`, `trial_to_paid_rate` |
| What drove monthly recurring revenue (new, expansion, contraction, churn, reactivation) by plan? | `fct_mrr_monthly` | `ending_mrr`, `new_mrr`, `churned_mrr` |
| What are monthly logo churn, gross revenue churn, and net revenue retention (NRR)? | `fct_subscription_churn_monthly` | — (monthly retention mart) |
| How do individual users, sessions, workouts, payments, and events behave? | `dim_users`, `dim_plans`, `dim_date`, `fct_sessions`, `fct_workouts`, `fct_payments`, `fct_events` | — (core star schema) |

## Sample KPI snapshot (synthetic data)

Generated from the deterministic synthetic Trailmint dataset (`--seed 42 --scale 1.0`, ~6,000 users and ~300k events over 18 months; reporting cutoff **November 30, 2026 UTC**). All figures are **fictional and synthetic**.

| Metric | Scope | Value |
| --- | --- | ---: |
| DAU | 2026-11-30 | 222 |
| WAU (trailing 7 days) | 2026-11-30 | 846 |
| MAU (trailing 28 days) | 2026-11-30 | 2,068 |
| Stickiness (DAU / MAU) | 2026-11-30 | 10.7% |
| Seven-day activation | 5,843 eligible signups | 35.9% |
| Trial-to-paid conversion | 416 eligible trials | 43.5% |
| Ending MRR | November 2026 | $1,176.19 |
| New MRR | November 2026 | $136.57 |
| Churned MRR | November 2026 | $56.62 |
| Logo churn | November 2026 | 4.5% |
| Gross revenue churn | November 2026 | 5.7% |
| Net revenue retention (NRR) | November 2026 | 94.3% |

See [docs/sample_results.md](docs/sample_results.md) for the full plan-level MRR bridge and cohort slice, and [docs/metrics.md](docs/metrics.md) for exact definitions, formulas, grains, and caveats.

## Architecture

```mermaid
flowchart LR
    PG["PostgreSQL / Supabase (public schema)"] --> EX["Python Extractor (psycopg 3, in-DB SHA-256 PII hash)"]
    SYN["Deterministic Synthetic Generator"] --> PQ["Immutable Typed Parquet (PyArrow contract)"]
    EX --> PQ
    PQ --> LOCAL["Local Landing (./data/landing)"]
    PQ --> VOL["Unity Catalog Volume (/Volumes/.../landing)"]
    LOCAL --> DUCK["Bronze: DuckDB Raw Views (stage_landing)"]
    VOL --> DELTA["Bronze: Databricks Raw Delta (COPY INTO)"]
    DUCK --> STG["Silver: Staging Views (cast, CDC dedup, retry filter)"]
    DELTA --> STG
    STG --> INT["Intermediate (eligibility, activity, MRR engine)"]
    INT --> GOLD["Gold: Core, Product & Revenue Marts"]
    STG --> SNAP["SCD2 Snapshot (snap_subscriptions)"]
    GOLD --> MF["MetricFlow Semantic Layer (4 models, 13 metrics)"]
    GOLD --> BI["Exposure: Product Health AI/BI Dashboard"]
```

Read [docs/architecture.md](docs/architecture.md) for the full layer breakdown, security boundaries, and **paid-workspace production alternatives** (Unity Catalog Lakehouse Federation, Lakeflow Connect PostgreSQL CDC, and Lakebase CDF). Read [docs/landing_contract.md](docs/landing_contract.md) for the PyArrow schema of every landed table.

## Marts data model (ERD)

```mermaid
erDiagram
    DIM_USERS ||--o{ FCT_SESSIONS : "opens"
    DIM_USERS ||--o{ FCT_EVENTS : "records"
    DIM_USERS ||--o{ FCT_WORKOUTS : "completes"
    DIM_USERS ||--o{ FCT_PAYMENTS : "pays"
    DIM_USERS ||--o| FCT_USER_MILESTONES : "reaches"
    DIM_USERS ||--o{ FCT_TRIALS : "starts"
    FCT_SESSIONS o|--o{ FCT_EVENTS : "groups"
    DIM_PLANS ||--o{ FCT_MRR_MONTHLY : "segments"
    DIM_DATE ||--o| FCT_ACTIVE_USERS_DAILY : "dates"
    DIM_DATE ||--o{ FCT_RETENTION_COHORTS : "cohorts"
    DIM_DATE ||--o{ FCT_ACTIVATION_FUNNEL : "cohorts"
    DIM_DATE ||--o{ FCT_MRR_MONTHLY : "months"
    DIM_DATE ||--o{ FCT_SUBSCRIPTION_CHURN_MONTHLY : "months"
```

## Run it locally in 5 minutes

**Prerequisites:** Python 3.12 and [uv](https://docs.astral.sh/uv/). No PostgreSQL or Databricks account is required to run the full synthetic pipeline on DuckDB.

### PowerShell (Windows)

> **Windows notes:** Run MetricFlow (`mf`) from PowerShell, not Git Bash. If Windows long paths are disabled (`LongPathsEnabled=0`) and the clone sits in a deeply nested folder, `dbt parse` fails with `ModuleNotFoundError` for a `metricflow_semantic_interfaces` module, because that file's path inside `.venv` exceeds 260 characters. Clone to a short path such as `C:\src\`, or enable [Win32 long paths](https://learn.microsoft.com/en-us/windows/win32/fileio/maximum-file-path-limitation#enable-long-paths-in-windows-10-version-1607-and-later) from an elevated (admin) PowerShell, then reopen the shell and recreate `.venv`:
>
> ```powershell
> New-ItemProperty -Path 'HKLM:\SYSTEM\CurrentControlSet\Control\FileSystem' -Name LongPathsEnabled -Value 1 -PropertyType DWORD -Force
> ```

```powershell
# 1. Create the locked Python 3.12 environment
uv venv .venv --python 3.12
uv pip install --python .venv/Scripts/python.exe -r requirements.txt -r requirements-dev.txt

# 2. Generate 3 synthetic landing Parquet batches (initial + 2 incremental)
.venv/Scripts/python.exe -m ingestion synth --target landing

# 3. Stage raw views, build all dbt models/tests/snapshots, validate MetricFlow & docs
Push-Location dbt
../.venv/Scripts/dbt.exe deps
../.venv/Scripts/dbt.exe run-operation stage_landing --target ci
../.venv/Scripts/dbt.exe run --empty --target ci
../.venv/Scripts/dbt.exe build --target ci
$env:DBT_PROFILES_DIR = '.'
$env:DBT_TARGET = 'ci'
$env:PYTHONUTF8 = '1'
../.venv/Scripts/mf.exe validate-configs
../.venv/Scripts/mf.exe query --metrics activation_rate
../.venv/Scripts/dbt.exe docs generate --target ci
Pop-Location

# 4. Run offline Databricks SQL verification and refresh the KPI snapshot
.venv/Scripts/python.exe scripts/dbx_offline_compile.py --project-dir dbt --profiles-dir dbt --target databricks --target-path "$PWD/dbt/target/databricks"
.venv/Scripts/python.exe scripts/check_databricks_sql.py dbt/target/databricks/compiled
.venv/Scripts/python.exe scripts/kpi_snapshot.py --warehouse dbt/ci.duckdb
```

### Bash (Linux / macOS)

```bash
# 1. Create venv, install locked dependencies, and install dbt packages
make setup

# 2. Run the full local pipeline (lint, pytest, synthetic data, dbt build, MetricFlow, offline Databricks check)
make ci

# 3. Regenerate the KPI snapshot table
.venv/bin/python scripts/kpi_snapshot.py --warehouse dbt/ci.duckdb
```

### Environment variables (only for real extraction or Databricks)

The synthetic DuckDB path above needs no environment variables. For real extraction or Databricks runs, copy `.env.example` to `.env` and fill it in. Nothing loads `.env` automatically: the ingestion CLI and dbt read **only process environment variables**, so export the file into your shell first:

```bash
set -a; . ./.env; set +a
```

```powershell
Get-Content .env | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object { $k, $v = $_ -split '=', 2; Set-Item "env:$($k.Trim())" $v.Trim() }
```

`python -m ingestion extract --dsn "$PG_DSN" --landing local` requires a secret `APP_PII_SALT`: it exits with code 2 when the salt is unset or equals the public development salt, unless you pass `--allow-dev-salt` (for local throwaway databases only). `--extracted-at 2026-12-01T00:05:00Z` pins the extraction clock (CI uses it so KPIs do not drift with the run date).

### Optional: real PostgreSQL 17 integration test (throwaway cluster on port 55433)

To exercise the real `psycopg 3` extractor (keyset pagination, 10-minute overlap re-reads including a late-committing event, in-DB SHA-256 email hashing, JSONB flattening, and watermark advancement) without touching any host PostgreSQL service on port `5432`:

```powershell
# Windows PowerShell (requires local PostgreSQL 17 binaries)
.venv/Scripts/python.exe tests/integration/run_throwaway_pg.py --pg-bin "C:/Program Files/PostgreSQL/17/bin" --port 55433
```

```bash
# Linux / macOS (with initdb, pg_ctl, and createdb on PATH)
.venv/bin/python tests/integration/run_throwaway_pg.py --port 55433
```

## Run it on Databricks Free Edition

> **Important:** Databricks Free Edition is **non-commercial** and enforces daily compute quotas and restricted outbound internet access. All data in this repository is synthetic.

Because Free Edition does not support CDC Lakeflow Connect connectors and restricts outbound internet access to a limited set of trusted domains (so Lakehouse Federation cannot reach an external PostgreSQL database in practice), extraction runs **externally** (locally or via GitHub Actions [`.github/workflows/pipeline.yml`](.github/workflows/pipeline.yml)):

1. **Deploy the Declarative Automation Bundle** (`databricks.yml` + `resources/product_analytics.yml`) first so the `workspace.product_analytics_raw` schema, managed `landing` Unity Catalog Volume, and Lakeflow Job (`product_analytics_dbt_build`) exist before any upload.
2. **Restore watermarks** with `python -m ingestion state pull`: they live in the Volume at `/Volumes/workspace/product_analytics_raw/landing/_state/app/` (no remote state yet means a full first extract).
3. **Extract & upload** immutable `<batch_id>.parquet` files to `/Volumes/workspace/product_analytics_raw/landing/app/<table>/` via the Databricks SDK Files API (`python -m ingestion upload`), then save the watermarks with `python -m ingestion state push` (only after the upload succeeded).
4. **Run the Lakeflow Job** (`databricks bundle run -t free dbt_build`), which executes `dbt run-operation stage_landing` (idempotent `COPY INTO`) followed by `dbt build --exclude-resource-type unit_test` on the Free Edition serverless SQL warehouse.
5. **Explore** the Gold marts in SQL Editor, **AI/BI dashboards**, and **Genie Agents (formerly Genie Spaces)**.

Follow the click-by-click setup, PAT configuration, and first-login verification checklist in **[docs/databricks-free-edition.md](docs/databricks-free-edition.md)**.

## Quality gates (CI)

Every push and pull request runs [`.github/workflows/ci.yml`](.github/workflows/ci.yml) against a live **PostgreSQL 17** service container and DuckDB — **without touching Databricks**:

| Gate | Tool / Command | Enforced scope & counts |
| --- | --- | --- |
| Python lint | `ruff check .` | Style, imports, bugbear, pyupgrade across `ingestion/`, `scripts/`, `tests/` |
| Bundle & workflow YAML validation | `python scripts/validate_bundle.py` | Parses `databricks.yml`, included `resources/*.yml`, and `.github/workflows/*.yml`; verifies target `free` (no `mode:`), no `resources.catalogs`, every Volume declares `volume_type` (`MANAGED`/`EXTERNAL`), valid `../dbt` path, `dbt/profiles.yml`, and serverless `environment_version: "5"` with pinned `dbt-core` / `dbt-databricks` ranges |
| Ingestion unit + PG 17 integration tests | `pytest -q` (with `PG_DSN`) | **42 tests** (41 unit tests + 1 live PostgreSQL 17 initial, incremental and late-commit extraction test) |
| Real PostgreSQL → Parquet landing | `synth --target postgres` → `extract --full-refresh` → incremental `extract` | Loads the full synthetic dataset into PostgreSQL 17, runs the real `psycopg 3` extractor at a pinned clock (`--extracted-at 2026-12-01T00:05:00Z`), then re-extracts incrementally (`00:10:00Z`) to exercise cross-batch de-duplication |
| Deprecation-free dbt parse (both targets) | `dbt parse --target databricks` & `--target ci` | Zero deprecation warnings (`--warn-error-options '{"error": ["Deprecations"]}'`) |
| Full dbt build & test suite on DuckDB | `stage_landing` → `run --empty` → `build --target ci` | **39 models** (8 staging, 17 intermediate, 14 marts), **1 seed**, **1 snapshot**, **116 data tests** (107 schema/generic + 9 singular reconciliations and checks), **9 dbt unit tests**, **3 model contracts** (`dim_users`, `fct_retention_cohorts`, `fct_mrr_monthly`) |
| Semantic Layer validation | `mf validate-configs` + `mf query --metrics activation_rate` | **4 semantic models**, **13 metrics** (10 simple + 3 ratio) on the `dim_date` time spine |
| dbt v2 parser check (non-blocking) | `dbt parse --target ci --use-v2-parser` | Forward-compatibility check toward dbt v2 / `dbt-oss` |
| Offline Databricks SQL gate | `dbx_offline_compile.py` + `check_databricks_sql.py` | Compiles every model's **full-refresh** SQL (plus tests and the snapshot) for `--target databricks` with no workspace and parses each compiled `.sql` file with `sqlglot(read="databricks")`, blocking leaked DuckDB-isms. Incremental branches (`is_incremental()` is false without a workspace), post-hooks such as `prune_events`, and run-operation macros such as `databricks__stage_landing` are not rendered offline; they are first exercised on a real workspace |
| Docs artifact | `dbt docs generate --target ci` | Uploads `index.html`, `manifest.json`, `catalog.json`, `semantic_manifest.json`, and `run_results.json` |

## Design decisions and trade-offs

- **External extraction + UC Volume + `COPY INTO`:** Chosen because Databricks Free Edition does not support CDC Lakeflow Connect connectors and restricts outbound internet access to a limited set of trusted domains (so Lakehouse Federation cannot reach an external database in practice). Paid-workspace alternatives (Lakehouse Federation and Lakeflow Connect PostgreSQL) are documented with SQL in [docs/architecture.md](docs/architecture.md).
- **In-PostgreSQL PII hashing:** `public.users.email` is salted and hashed (`sha256`) inside the extraction query; only `email_sha256` and non-PII `email_domain` land in Parquet so raw emails never cross the network boundary. `extract` refuses to run with a missing or public development salt, because a known salt makes the hash reversible by dictionary.
- **Deliberate data-quality traps handled in staging:** The synthetic generator injects five realistic traps — SDK double-send retries within 2 seconds, late cross-batch updates, soft-deleted accounts (`deleted_at`), dirty/blank/lowercase country codes, and internal QA accounts (`@stridely.test`) — all cleaned and tested in staging and intermediate models.
- **Overlap re-reads:** Mutable tables use an `(updated_at, id)` keyset with a 10-minute overlap; append-only `events` use an `id` high-water mark plus a 10-minute `created_at` overlap, because identity ids are assigned at insert and a lower id can commit late. Staging de-duplicates the re-read rows, and watermarks never move backwards. A transaction open longer than the overlap window can still be missed.
- **Hard deletes vs soft deletes:** Watermark extraction cannot observe physical `DELETE` statements. Account deletions rely on `users.deleted_at`; physical deletes would require logical-replication CDC.
- **Historical MRR reconstruction:** Built from settled `payments`, current `subscriptions` periods, and cancellation timestamps; movements are classified at customer grain before allocating to plans so plan switches reconcile cleanly (`starting + new + expansion - contraction - churned + reactivation = ending`).
- **Incremental `fct_events`:** Adapter-dispatched (`merge` on Databricks, `delete+insert` on DuckDB) with a post-hook that prunes events invalidated by late retry deduplication or account updates.

See **[docs/decisions.md](docs/decisions.md)** for concise Architecture Decision Records (ADRs).

## Roadmap

- [ ] Execute and verify the full end-to-end live run on Databricks Free Edition against the [first-login checklist](docs/databricks-free-edition.md#first-run-verification-checklist)
- [ ] Build the **Product Health** Databricks AI/BI dashboard in a live workspace and commit it via `databricks bundle generate dashboard`
- [ ] Add an optional paid-workspace profile / Lakeflow Connect CDC example when testing on a non-Free workspace

## Repository structure

```text
product-analytics-postgres-dbt-databricks/
├── .github/workflows/
│   ├── ci.yml                         # Push/PR CI: ruff, pytest + PG 17, real extract, dbt + MetricFlow + sqlglot
│   └── pipeline.yml                   # Manual Databricks Free Edition deploy -> state pull -> extract -> upload -> state push -> job
├── databricks.yml                     # Declarative Automation Bundle root (target: free)
├── resources/
│   └── product_analytics.yml          # UC raw schema, landing Volume, serverless dbt_task Lakeflow Job
├── ingestion/
│   ├── __main__.py                    # CLI: synth | extract | upload | state (pull/push watermarks)
│   ├── config.py                      # Env-driven config + Supabase pooler DSN guardrails
│   ├── extract.py                     # Incremental orchestration & immutable batch IDs
│   ├── landing.py                     # LocalLanding + Databricks VolumeLanding (Files API, watermark state)
│   ├── postgres_client.py             # psycopg 3 keyset pagination, server-side cursors, in-DB SHA-256
│   ├── retry.py                       # Exponential backoff + jitter for transient DB/HTTP/Databricks SDK errors
│   ├── schemas.py                     # PyArrow landing contract (naive UTC us, decimal128(18,2), audit cols)
│   ├── state.py                       # Per-table JSON watermark persistence + overlap math
│   ├── synthetic.py                   # Deterministic 18-month Trailmint generator (3 batches + 5 DQ traps)
│   └── sql/schema.sql                 # Supabase-compatible PostgreSQL 17 DDL
├── dbt/
│   ├── dbt_project.yml                # dbt Core 1.12 project config
│   ├── profiles.yml                   # Env-var-only profiles (dev, ci, databricks)
│   ├── packages.yml & package-lock.yml# dbt_utils 1.4.2
│   ├── macros/                        # Adapter-dispatched stage_landing, core_action_events, prune_events, helpers
│   ├── models/
│   │   ├── staging/                   # 8 stg_app__* views + sources & freshness
│   │   ├── intermediate/              # 17 int_* eligibility, activity, retention, and MRR models
│   │   ├── marts/
│   │   │   ├── core/                  # dim_date (time spine), dim_plans, dim_users, fct_events/sessions/workouts/payments
│   │   │   ├── product/               # fct_active_users_daily, fct_retention_cohorts, fct_activation_funnel, fct_user_milestones, fct_trials
│   │   │   ├── revenue/               # fct_mrr_monthly, fct_subscription_churn_monthly
│   │   │   └── _metrics.yml           # Top-level MetricFlow ratio metrics
│   │   ├── _exposures.yml             # Product Health dashboard exposure
│   │   └── _unit_tests.yml            # 9 dbt unit tests (boundaries, dedup, MRR, billing cadence, clock, incremental)
│   ├── seeds/                         # seed_event_taxonomy.csv
│   ├── snapshots/                     # snap_subscriptions (YAML SCD2 timestamp snapshot)
│   └── tests/                         # 9 singular business-rule reconciliations and checks
├── scripts/
│   ├── validate_bundle.py             # Validates databricks.yml, resources/*.yml, and workflow YAML + bundle invariants
│   ├── dbx_offline_compile.py         # Offline dbt compile for Databricks without a workspace
│   ├── check_databricks_sql.py        # sqlglot Databricks SQL syntax & DuckDB-ism static gate
│   └── kpi_snapshot.py                # Regenerates docs/sample_results.md from DuckDB
├── tests/
│   ├── test_*.py                      # 41 ingestion and bundle-validator unit tests
│   └── integration/                   # Live PostgreSQL 17 integration test + throwaway cluster runner (:55433)
├── docs/
│   ├── architecture.md                # End-to-end architecture + paid-workspace Federation/CDC alternatives
│   ├── databricks-free-edition.md     # Click-by-click setup, PAT, bundle deploy & first-login checklist
│   ├── decisions.md                   # Architecture Decision Records (ADRs)
│   ├── landing_contract.md            # Exact PyArrow/SQL schemas for all 7 landed tables
│   ├── metrics.md                     # Full metric catalog (definition, formula, grain, model/metric, caveats)
│   └── sample_results.md              # Latest synthetic KPI snapshot & MRR bridge
├── Makefile                           # Linux/macOS convenience targets
├── pyproject.toml                     # Ruff & pytest configuration
├── requirements.in / requirements.txt # Runtime deps & cross-platform uv lock (Python 3.12)
├── requirements-dev.in / requirements-dev.txt
├── .env.example                       # Documented environment variables (no secrets)
└── LICENSE                            # MIT License
```

## Disclaimer

All companies, people, accounts, email domains (including **Trailmint** and `@stridely.test`), and datasets in this repository are **100% fictional and synthetic**. Databricks Free Edition is for non-commercial use only; do not upload confidential or production customer data to a Free Edition workspace.

## Author

**Matheus Aragão Cavalcante** — Analytics Engineer

- GitHub: [github.com/matheus-aragao-cavalcante](https://github.com/matheus-aragao-cavalcante)
- LinkedIn: [linkedin.com/in/matheus2002ac](https://www.linkedin.com/in/matheus2002ac)

## Part of a 3-repo portfolio

All three repositories share one architecture. An incremental Python extractor lands typed Parquet; `stage_landing` exposes it to the same dbt Core 1.12 project on DuckDB (local and CI) or on Databricks Free Edition (Unity Catalog Volume + `COPY INTO`); Declarative Automation Bundles (formerly Databricks Asset Bundles) run it as a Lakeflow Job; and every repo ships MetricFlow metrics, unit tests, contracts, and an offline Databricks SQL gate in CI.

| # | Repository | Source system | Fictional business | Focus |
| --- | --- | --- | --- | --- |
| 1 | **[product-analytics-postgres-dbt-databricks](https://github.com/matheus-aragao-cavalcante/product-analytics-postgres-dbt-databricks)** (this repo) | PostgreSQL (Supabase-compatible) | Trailmint, a freemium fitness app | Activation, DAU/WAU/MAU and stickiness, retention cohorts, trial-to-paid, MRR movements, churn and NRR |
| 2 | [erp-analytics-odoo-dbt-databricks](https://github.com/matheus-aragao-cavalcante/erp-analytics-odoo-dbt-databricks) | Odoo Community ERP (JSON-2 API) | Cobaltine Wholesale, a wholesale distributor | Gross margin at order-date cost, AR aging, DSO/DIO/DPO and cash conversion cycle, inventory days of supply, ABC Pareto, vendor performance |
| 3 | [revenue-analytics-hubspot-dbt-databricks](https://github.com/matheus-aragao-cavalcante/revenue-analytics-hubspot-dbt-databricks) | HubSpot Free CRM (2026-09 API) | Quillfield Software, a B2B SaaS company | Lifecycle funnel, stage conversion and time-in-stage, win rate, sales cycle, point-in-time pipeline coverage vs quota, weighted forecast, sales velocity |

## License

Released under the [MIT License](LICENSE).

Third-party: `presentation/vendor/mediabunny.min.cjs` is [Mediabunny](https://github.com/Vanilagy/mediabunny) 1.66.5, vendored unmodified under the [Mozilla Public License 2.0](presentation/vendor/LICENSE-mediabunny.txt).
