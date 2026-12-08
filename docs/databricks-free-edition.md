# Running on Databricks Free Edition (Click-by-Click)

> **Non-commercial & synthetic data notice:** Databricks Free Edition is **non-commercial only**. All data in this repository is fictional and synthetic. Do not load confidential or production customer data into a Free Edition workspace.

## Databricks Free Edition limitations (official terms)

Per the official Databricks documentation ([Free Trial vs Free Edition](https://docs.databricks.com/aws/en/getting-started/free-trial-vs-free-edition), [Free Edition Limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations), [Default storage](https://docs.databricks.com/aws/en/storage/default-storage), [PAT authentication](https://docs.databricks.com/aws/en/dev-tools/auth/pat)):

- **License & terms:** *"Forever free with daily limits."* Non-commercial use only; *"Databricks reserves the right to train on your data"*; no SLA; inactive accounts may be deleted.
- **Compute & concurrency:** Serverless compute only; **one 2X-Small SQL warehouse**; at most **5 concurrent job tasks**; 1 active pipeline per type. When you exceed the daily quota, compute turns off for the rest of the day while your stored data is retained.
- **Networking & connectors:** *"Outbound internet access is restricted to a limited set of trusted domains"*; no account console or account APIs; no private networking; **CDC Lakeflow Connect connectors are unsupported**.
- **Included BI features:** **AI/BI dashboards** and **Genie Agents (formerly Genie Spaces)** are included; Power BI and Tableau can query default-storage tables over ODBC/JDBC.
- **PAT lifecycle (general Databricks docs):** Personal Access Tokens unused for **90 days** are automatically revoked, and empty scopes (`"scopes": []`) mean all-APIs access.

## What this means in practice (inferred; verify on your workspace)

The following points are inferred from the official limitations above or from community reports rather than explicitly listed on the Free Edition limitations page — confirm them on your own workspace:

- **Lakehouse Federation:** Lakehouse Federation to an external PostgreSQL database is **very likely unreachable** because outbound internet access is restricted to a limited set of trusted domains (no allowlist is published).
- **Authentication:** Personal Access Tokens (PATs) are reported to work (**Settings → Developer → Access tokens**). GitHub OIDC is **likely unavailable** because it needs an account-level federation policy (and Free Edition provides no account console or account APIs). OAuth U2M was reported unsupported on some hosts.
- **Unity Catalog default storage & bundles:** The default catalog is typically `workspace` (verify with `SELECT current_catalog()` on first login). Declaring `resources.catalogs` in a bundle is reported to fail on Free Edition (`Metastore storage root URL does not exist`, [databricks/cli#4513](https://github.com/databricks/cli/issues/4513)), so this repo creates only schemas and Volumes inside the existing catalog.

Because outbound egress is restricted and CDC Lakeflow Connect connectors are unsupported, extraction **always runs externally** (on your machine or in GitHub Actions), uploads immutable Parquet files to a Unity Catalog Volume via the Files API, and triggers a serverless **Lakeflow Job** (`dbt_task` in warehouse mode) deployed via **Declarative Automation Bundles (formerly Databricks Asset Bundles)**.

---

## Step 1 — Create your Free Edition workspace and capture IDs

1. Sign up and log in to Databricks Free Edition.
2. Open **SQL Editor** and confirm your default catalog name:
   ```sql
   SELECT current_catalog();
   ```
   Expected result: `workspace` (if different, set `DATABRICKS_CATALOG` and `BUNDLE_VAR_catalog` to match).
3. Open **SQL Warehouses** in the left navigation bar and click your starter **2X-Small Serverless SQL Warehouse**.
4. Open the **Connection details** tab and copy:
   - **Workspace URL (`DATABRICKS_HOST`):** `https://dbc-xxxxxxxx-xxxx.cloud.databricks.com` (the same `https://` URL works for the Databricks CLI, Python SDK, and `dbt-databricks`).
   - **HTTP Path (`DATABRICKS_HTTP_PATH`):** `/sql/1.0/warehouses/<16-hex-warehouse-id>` (used only if running `dbt --target databricks` directly from your laptop).
   - **Warehouse ID (`DATABRICKS_WAREHOUSE_ID` / `BUNDLE_VAR_warehouse_id`):** the `<16-hex-warehouse-id>` suffix at the end of the HTTP Path.

---

## Step 2 — Generate a Personal Access Token (PAT)

1. Click your profile avatar (top right) → **Settings** → **Developer** → **Access tokens** → **Manage**.
2. Click **Generate new token**, give it a clear label (e.g. `product-analytics-portfolio`), choose a sensible lifetime, and copy the `dapi...` token immediately.
3. **Security notes:**
   - Never commit the token to git.
   - PATs unused for **90 days** are auto-revoked.
   - On Free Edition, PATs carry workspace-level (`all-apis`) access when no granular scope is set; treat the token like a password.
   - *(Optional)* Interactive local CLI login via OAuth U2M was reported unsupported on some Free Edition hosts; PAT via `DATABRICKS_HOST` + `DATABRICKS_TOKEN` is the recommended path.

---

## Step 3 — Configure local environment variables (or GitHub Actions)

### Option A: Local terminal (`.env` / shell env)
Copy `.env.example` to `.env` (gitignored) and fill in the Databricks section:

```env
DATABRICKS_HOST=https://dbc-xxxxxxxx-xxxx.cloud.databricks.com
DATABRICKS_TOKEN=dapi...
DATABRICKS_CATALOG=workspace
DATABRICKS_SCHEMA=product_analytics
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<warehouse-id>
BUNDLE_VAR_warehouse_id=<warehouse-id>
```

Nothing in this repo loads `.env` automatically: the ingestion CLI, dbt and the Databricks CLI read **only process environment variables**. Export the file into your current shell before running them:

```bash
# Bash / zsh
set -a; . ./.env; set +a
```

```powershell
# PowerShell
Get-Content .env | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object { $k, $v = $_ -split '=', 2; Set-Item "env:$($k.Trim())" $v.Trim() }
```

### Option B: GitHub Actions ([`.github/workflows/pipeline.yml`](../.github/workflows/pipeline.yml))
In GitHub → **Settings → Secrets and variables → Actions**:

- **Repository Secrets:**
  - `DATABRICKS_TOKEN` — your Databricks PAT
  - `PG_DSN` — PostgreSQL/Supabase pooler DSN (`postgresql://analytics_ro.<REF>:<PW>@aws-<IDX>-<REGION>.pooler.supabase.com:5432/postgres?sslmode=require`)
  - `APP_PII_SALT` — strong random salt used for in-DB SHA-256 email hashing (`extract` refuses to run without it or with the public development salt)
- **Repository Variables:**
  - `DATABRICKS_HOST` — `https://dbc-xxxxxxxx-xxxx.cloud.databricks.com`
  - `DATABRICKS_WAREHOUSE_ID` — `<warehouse-id>` (exported as `BUNDLE_VAR_warehouse_id`)
  - *(Optional)* `DATABRICKS_CATALOG` (defaults to `workspace`)
  - *(Optional)* `DATABRICKS_SCHEMA` (defaults to `product_analytics`)

---

## Step 4 — Deploy the Declarative Automation Bundle FIRST

Always deploy the bundle **before** the first upload so Unity Catalog creates `workspace.product_analytics_raw` and its managed Volume `landing`.

Install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) (v1.20+ / latest v1.30+), ensure your repo `.venv` is installed, and run:

```powershell
# 1. Install dbt packages locally so `sync.include: [dbt/dbt_packages/**]` ships them to the workspace
Push-Location dbt
../.venv/Scripts/dbt.exe deps
Pop-Location

# 2. Export Databricks auth and bundle variable (PowerShell)
$env:DATABRICKS_HOST = "https://dbc-xxxxxxxx-xxxx.cloud.databricks.com"
$env:DATABRICKS_TOKEN = "dapi..."
$env:BUNDLE_VAR_warehouse_id = "<warehouse-id>"

# 3. Validate, inspect resource names, and deploy
databricks bundle validate -t free
databricks bundle summary -t free
databricks bundle deploy -t free
```

On Linux/macOS, replace `../.venv/Scripts/dbt.exe` with `../.venv/bin/dbt` and `$env:VAR = "..."` with `export VAR="..."`.

---

## Step 5 — Land Parquet files into the Unity Catalog Volume

Choose either the zero-dependency synthetic dataset (recommended for Free Edition demos) or a live PostgreSQL/Supabase source:

```powershell
# Synthetic path (no PostgreSQL needed): generates 3 Parquet batches locally
.venv/Scripts/python.exe -m ingestion synth --target landing

# OR real PostgreSQL / Supabase path (requires PG_DSN and a secret APP_PII_SALT; extract exits
# with code 2 if the salt is unset or equals the public dev salt):
# .venv/Scripts/python.exe -m ingestion state pull      # optional: reuse watermarks saved in the Volume
# .venv/Scripts/python.exe -m ingestion extract --landing local

# Upload all local batches to /Volumes/workspace/product_analytics_raw/landing/app/<table>/<batch_id>.parquet
.venv/Scripts/python.exe -m ingestion upload
# After a real extract + successful upload, save the watermarks next to the data:
# .venv/Scripts/python.exe -m ingestion state push
```

Watermarks are JSON files under `STATE_DIR` (default `data/state/app/`). `state push` copies them to `/Volumes/<catalog>/product_analytics_raw/landing/_state/app/` and `state pull` restores them (no remote state yet prints a notice and exits 0, so the first run extracts everything). `_state/` is a sibling of `app/`, so `COPY INTO` never reads it.

---

## Step 6 — Run the Lakeflow Job (or run dbt locally against Databricks)

### Recommended: run the deployed Lakeflow Job
```bash
databricks bundle run -t free dbt_build
```

The job runs a serverless `dbt_task` (`environment_version: "5"` with `dbt-databricks>=1.13.1,<1.14` and `dbt-core>=1.12.0,<1.13`) in warehouse mode and executes:
1. `dbt run-operation stage_landing` — creates raw Delta tables in `workspace.product_analytics_raw` and loads new immutable Parquet batches via idempotent `COPY INTO`.
2. `dbt build --exclude-resource-type unit_test` — builds all 39 models, 1 seed, 1 snapshot, and 116 data tests (dbt unit tests run in CI on DuckDB).

**Session time zone:** landed Parquet timestamps are naive UTC, which Databricks reads as `TIMESTAMP_NTZ`; staging casts them to `timestamp`, which interprets them in the session time zone. The local `databricks` profile pins `session_properties: {TIMEZONE: UTC}`. The bundle job's `dbt_task` uses the SQL warehouse's session time zone, which is UTC unless changed by a workspace admin. Check it in SQL Editor with `select current_timezone()` (and `SET TIME ZONE 'UTC'` sets it for a session).

### Alternative: run dbt directly from your machine against Databricks
```bash
cd dbt
dbt deps
dbt run-operation stage_landing --target databricks
dbt build --target databricks --exclude-resource-type unit_test
```

### Triggering via GitHub Actions
Open **Actions → Pipeline (Databricks Free Edition) → Run workflow**. The workflow deploys the bundle, runs `state pull`, extracts locally on the runner, uploads the Parquet batches, runs `state push` (only after the upload succeeded) and finally `databricks bundle run`. Watermarks therefore live in the Volume, not in a GitHub Actions cache (which is evicted after 7 days without use). If you run all three repositories in this portfolio against the same Free Edition workspace, **trigger them one after another** so they do not contend for the single 2X-Small SQL warehouse, the 5-task concurrency limit, or the daily compute quota.

---

## Step 7 — Explore tables, AI/BI dashboards, and Genie Agents

Once `dbt_build` succeeds, query the Gold marts in **SQL Editor**:

```sql
SELECT * FROM workspace.product_analytics.fct_active_users_daily ORDER BY activity_date DESC LIMIT 14;
SELECT * FROM workspace.product_analytics.fct_mrr_monthly ORDER BY month_start DESC, plan_id;
SELECT * FROM workspace.product_analytics.fct_subscription_churn_monthly ORDER BY month_start DESC;
```

- **AI/BI dashboards:** Build a **Product Health** dashboard in the Databricks UI over the Gold marts, then export it into the bundle with `databricks bundle generate dashboard` (never hand-write `.lvdash.json` files).
- **Genie Agents (formerly Genie Spaces):** Point a Genie Agent at `workspace.product_analytics` to ask natural-language product and revenue questions over the documented tables.

---

## First-run verification checklist

CI validates Databricks SQL offline without a live Free Edition workspace, and that check compiles only each model's **full-refresh** SQL: incremental branches (`is_incremental()` is false offline), post-hooks such as `prune_events`, and run-operation macros such as `databricks__stage_landing` are first exercised on a real workspace. Verify each of the following items on your **first live Free Edition run**:

- [ ] **Default catalog check:** `SELECT current_catalog()` returns `workspace` (otherwise pass `BUNDLE_VAR_catalog` and `DATABRICKS_CATALOG`).
- [ ] **Warehouse ID:** Confirm `BUNDLE_VAR_warehouse_id` matches the 2X-Small serverless SQL warehouse ID.
- [ ] **Resource naming without `mode:`:** Inspect `databricks bundle summary -t free` before deploying to confirm the raw schema is `product_analytics_raw` and the Volume is `landing` without unexpected dev prefixes.
- [ ] **Bundle package sync:** Confirm `sync.include: [dbt/dbt_packages/**]` ships the gitignored `dbt_packages` folder into the workspace bundle directory (remember to run `dbt deps` before `databricks bundle deploy`).
- [ ] **Warehouse-mode `dbt_task` on serverless:** Confirm the job accepts warehouse mode (`warehouse_id` + `catalog` + `schema`) with serverless `environment_version: "5"` and generates a valid profile automatically. *(Fallback: if a future Free Edition change rejects warehouse mode, switch `dbt_task` to `profiles_directory` mode with a dedicated template profile.)*
- [ ] **Volume `COPY INTO`:** Confirm `dbt run-operation stage_landing` loads Parquet files from `/Volumes/workspace/product_analytics_raw/landing/app/<table>` via `COPY INTO` on default storage, and verify ad-hoc visibility with:
  ```sql
  SELECT count(*), max(_extracted_at)
  FROM read_files('/Volumes/workspace/product_analytics_raw/landing/app/events', format => 'parquet');
  ```
- [ ] **Session time zone:** `select current_timezone()` on the SQL warehouse returns `UTC` (staging reads the landed `TIMESTAMP_NTZ` columns in this zone).
- [ ] **Watermark state round trip:** After the first pipeline run, `/Volumes/workspace/product_analytics_raw/landing/_state/app/` holds one JSON file per table and the next run's `state pull` restores them.
- [ ] **Snapshots, contracts & incremental merge:** Confirm `snap_subscriptions`, enforced model contracts (`dim_users`, `fct_retention_cohorts`, `fct_mrr_monthly`), and `fct_events` (`incremental_strategy='merge'` + `prune_events()` post-hook) execute cleanly on the Databricks SQL warehouse.
