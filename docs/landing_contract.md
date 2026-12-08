# Landing Contract (`app` source — Trailmint PostgreSQL)

This document defines the exact Parquet schema contract written by `ingestion/` and consumed by `dbt/` staging models (`stg_app__*`). All data is **fictional and synthetic**.

## Landing Paths & File Convention

- **Local (`dev` / `ci` DuckDB):**
  `./data/landing/app/<table>/<batch_id>.parquet`
- **Databricks Free Edition (Unity Catalog Volume):**
  `/Volumes/<catalog>/product_analytics_raw/landing/app/<table>/<batch_id>.parquet`
  Uploaded via the Databricks SDK Files API (`files.create_directory` + `files.upload_from(..., overwrite=True)`).
- Every batch file is **immutable and uniquely named** (`<batch_id>.parquet`) so Databricks `COPY INTO` is idempotent.
- **Watermark state (Databricks pipeline only):** `/Volumes/<catalog>/product_analytics_raw/landing/_state/app/<table>.json`, synced with `python -m ingestion state pull|push`. `_state/` is a sibling of `app/`, so `COPY INTO` never reads it.

## Cross-Table Conventions

- **Timestamps:** Naive UTC `timestamp('us')` (no timezone attached, microsecond precision — never nanoseconds). PostgreSQL sessions execute `SET TIME ZONE 'UTC'` before extraction and loading.
  pyarrow writes these with `isAdjustedToUTC=false`, which Databricks infers as `TIMESTAMP_NTZ`; `stage_landing` therefore creates the raw Delta tables with `'delta.feature.timestampNtz' = 'supported'`, and staging casts them to `timestamp`, which reads NTZ values in the session time zone (UTC; see [databricks-free-edition.md](databricks-free-edition.md)).
- **Monetary values:** `decimal128(18, 2)` in USD.
- **Identifiers:** UUID and text keys land as `string`; `events.id` lands as `int64` (`BIGINT`).
- **Audit columns (mandatory on every table):**
  - `_extracted_at` (`timestamp('us')`, non-null): UTC timestamp when the extraction batch ran.
  - `_batch_id` (`string`, non-null): Immutable batch identifier matching the Parquet filename stem.
- **PII protection:** `public.users.email` is **never landed** and never leaves PostgreSQL in clear text. Inside PostgreSQL, extraction computes:
  - `email_sha256 = encode(sha256(convert_to(%(pii_salt)s::text || ':' || lower(trim(email)), 'UTF8')), 'hex')`
  - `email_domain = lower(split_part(trim(email), '@', 2))` (enables dbt staging to flag and exclude internal `@stridely.test` accounts without landing raw emails).
- **CDC & deduplication:**
  - Mutable tables (`plans`, `users`, `sessions`, `workouts`, `subscriptions`, `payments`) are extracted incrementally via keyset pagination on `(updated_at, id)` with a **10-minute overlap window**. Multiple versions of the same primary key can exist across Parquet batches. Staging models MUST deduplicate with:
    `QUALIFY row_number() OVER (PARTITION BY id ORDER BY updated_at DESC, _extracted_at DESC, _batch_id DESC) = 1`
  - Append-only table (`events`) uses an `id` high-water mark **plus a `created_at` overlap window**: `WHERE (id > hwm OR created_at >= max_created_at - 10 minutes)`, paginated on `id`. The identity `id` is assigned at insert, not at commit, so a transaction holding a lower id can commit after a higher id was read; the overlap re-reads it. Re-read events land again in the next batch, so staging first deduplicates by `id` (latest `_extracted_at`, then `_batch_id`), then orders each user's events of the same name by timestamp and ID. Adjacent events within two seconds form an SDK retry group. The first event in each group is kept.
  - Trade-off: a transaction that stays open longer than the overlap window can still be missed (the same bound as the mutable tables); `EXTRACT_OVERLAP_MINUTES` widens it.
- **Known limitation (hard deletes):** Watermark-based extraction cannot observe physical `DELETE` statements. User account deletions use soft deletes (`users.deleted_at`).

---

## Landed Tables

### 1. `plans`
- **Primary Key:** `id`
- **Incremental Cursor:** `(updated_at, id)` keyset, 10-minute overlap
- **Notes:** Subscription catalog (`premium_monthly` at $9.99/month, `premium_annual` at $79.99/year, 7-day trial).

| Column | PyArrow Type | SQL Type (DuckDB / Databricks) | Nullable | Notes |
|---|---|---|---|---|
| `id` | `string` | `string` | No | PK (`premium_monthly`, `premium_annual`) |
| `name` | `string` | `string` | No | Display name |
| `billing_interval` | `string` | `string` | No | `month` or `year` |
| `price_usd` | `decimal128(18, 2)` | `decimal(18,2)` | No | Plan price in USD |
| `trial_days` | `int32` | `int` | No | Free trial length in days |
| `active` | `bool` | `boolean` | No | Whether plan is currently offered |
| `updated_at` | `timestamp('us')` | `timestamp` | No | Incremental cursor (naive UTC) |
| `_extracted_at` | `timestamp('us')` | `timestamp` | No | Batch extraction timestamp (naive UTC) |
| `_batch_id` | `string` | `string` | No | Immutable batch identifier |

---

### 2. `users`
- **Primary Key:** `id`
- **Incremental Cursor:** `(updated_at, id)` keyset, 10-minute overlap
- **Notes:** Contains deliberate traps for staging: lower-case/padded/blank/null `country_code`, soft deletes via `deleted_at`, and internal test accounts where `email_domain = 'stridely.test'` (must be flagged in staging and excluded from marts). Raw `email` is never landed.

| Column | PyArrow Type | SQL Type (DuckDB / Databricks) | Nullable | Notes |
|---|---|---|---|---|
| `id` | `string` | `string` | No | PK (UUID) |
| `email_sha256` | `string` | `string` | No | Salted SHA-256 hex digest of lowercased email |
| `email_domain` | `string` | `string` | No | Lowercased email domain (`stridely.test` = internal QA) |
| `created_at` | `timestamp('us')` | `timestamp` | No | Signup timestamp (naive UTC) |
| `updated_at` | `timestamp('us')` | `timestamp` | No | Incremental cursor (naive UTC) |
| `country_code` | `string` | `string` | Yes | Raw country code; staging normalizes upper/trim/null-if-blank |
| `signup_platform` | `string` | `string` | No | `ios`, `android`, `web` |
| `acquisition_channel` | `string` | `string` | No | `organic`, `paid_social`, `search`, `referral`, `partnership` |
| `marketing_opt_in` | `bool` | `boolean` | No | Marketing consent flag |
| `birth_year` | `int32` | `int` | Yes | Optional user birth year |
| `deleted_at` | `timestamp('us')` | `timestamp` | Yes | Soft-delete timestamp (naive UTC) |
| `_extracted_at` | `timestamp('us')` | `timestamp` | No | Batch extraction timestamp (naive UTC) |
| `_batch_id` | `string` | `string` | No | Immutable batch identifier |

---

### 3. `sessions`
- **Primary Key:** `id`
- **Incremental Cursor:** `(updated_at, id)` keyset, 10-minute overlap
- **Notes:** App sessions per user; `ended_at` may be null for abruptly terminated sessions.

| Column | PyArrow Type | SQL Type (DuckDB / Databricks) | Nullable | Notes |
|---|---|---|---|---|
| `id` | `string` | `string` | No | PK (UUID) |
| `user_id` | `string` | `string` | No | FK -> `users.id` |
| `platform` | `string` | `string` | No | `ios`, `android`, `web` |
| `app_version` | `string` | `string` | No | Semantic app version (e.g. `2.4.0`) |
| `started_at` | `timestamp('us')` | `timestamp` | No | Session start (naive UTC) |
| `ended_at` | `timestamp('us')` | `timestamp` | Yes | Session end (naive UTC), nullable |
| `updated_at` | `timestamp('us')` | `timestamp` | No | Incremental cursor (naive UTC) |
| `_extracted_at` | `timestamp('us')` | `timestamp` | No | Batch extraction timestamp (naive UTC) |
| `_batch_id` | `string` | `string` | No | Immutable batch identifier |

---

### 4. `workouts`
- **Primary Key:** `id`
- **Incremental Cursor:** `(updated_at, id)` keyset, 10-minute overlap
- **Notes:** Core product action; `completed_at IS NOT NULL` defines a completed workout (used in the 7-day activation milestone: >=3 completed workouts within 7 days of signup).

| Column | PyArrow Type | SQL Type (DuckDB / Databricks) | Nullable | Notes |
|---|---|---|---|---|
| `id` | `string` | `string` | No | PK (UUID) |
| `user_id` | `string` | `string` | No | FK -> `users.id` |
| `workout_type` | `string` | `string` | No | `run`, `strength`, `yoga`, `hiit`, `cycling` |
| `started_at` | `timestamp('us')` | `timestamp` | No | Workout start (naive UTC) |
| `completed_at` | `timestamp('us')` | `timestamp` | Yes | Completion timestamp (null if abandoned) |
| `duration_seconds` | `int32` | `int` | No | Logged duration in seconds |
| `calories` | `int32` | `int` | No | Estimated calories burned |
| `updated_at` | `timestamp('us')` | `timestamp` | No | Incremental cursor (naive UTC) |
| `_extracted_at` | `timestamp('us')` | `timestamp` | No | Batch extraction timestamp (naive UTC) |
| `_batch_id` | `string` | `string` | No | Immutable batch identifier |

---

### 5. `subscriptions`
- **Primary Key:** `id`
- **Incremental Cursor:** `(updated_at, id)` keyset, 10-minute overlap
- **Notes:** Mutable lifecycle table (feeds dbt snapshot `snap_subscriptions` and MRR marts). Receives late cross-batch updates (e.g., `trialing -> active`, renewals, plan switches, `active -> canceled` / `past_due`).

| Column | PyArrow Type | SQL Type (DuckDB / Databricks) | Nullable | Notes |
|---|---|---|---|---|
| `id` | `string` | `string` | No | PK (UUID) |
| `user_id` | `string` | `string` | No | FK -> `users.id` |
| `plan_id` | `string` | `string` | No | FK -> `plans.id` |
| `status` | `string` | `string` | No | `trialing`, `active`, `past_due`, `canceled`, `expired` |
| `trial_started_at` | `timestamp('us')` | `timestamp` | Yes | Trial start (null for reactivations) |
| `trial_ends_at` | `timestamp('us')` | `timestamp` | Yes | Trial end (null for reactivations) |
| `started_at` | `timestamp('us')` | `timestamp` | No | Subscription start (paid start once converted) |
| `current_period_start` | `timestamp('us')` | `timestamp` | No | Current billing period start (naive UTC) |
| `current_period_end` | `timestamp('us')` | `timestamp` | No | Current billing period end (naive UTC) |
| `canceled_at` | `timestamp('us')` | `timestamp` | Yes | Cancellation timestamp (naive UTC) |
| `cancel_reason` | `string` | `string` | Yes | Cancellation reason when canceled |
| `updated_at` | `timestamp('us')` | `timestamp` | No | Incremental cursor (naive UTC) |
| `_extracted_at` | `timestamp('us')` | `timestamp` | No | Batch extraction timestamp (naive UTC) |
| `_batch_id` | `string` | `string` | No | Immutable batch identifier |

---

### 6. `payments`
- **Primary Key:** `id`
- **Incremental Cursor:** `(updated_at, id)` keyset, 10-minute overlap
- **Notes:** Subscription billing transactions. Includes failed payment attempts (with retries) and refunds (`status` transitions `succeeded -> refunded` across batches).

| Column | PyArrow Type | SQL Type (DuckDB / Databricks) | Nullable | Notes |
|---|---|---|---|---|
| `id` | `string` | `string` | No | PK (UUID) |
| `subscription_id` | `string` | `string` | No | FK -> `subscriptions.id` |
| `user_id` | `string` | `string` | No | FK -> `users.id` |
| `amount_usd` | `decimal128(18, 2)` | `decimal(18,2)` | No | Non-negative transaction amount in USD |
| `status` | `string` | `string` | No | `succeeded`, `failed`, `refunded` |
| `paid_at` | `timestamp('us')` | `timestamp` | No | Payment attempt/settlement timestamp (naive UTC) |
| `provider` | `string` | `string` | No | `stripe`, `app_store`, `google_play` |
| `updated_at` | `timestamp('us')` | `timestamp` | No | Incremental cursor (naive UTC) |
| `_extracted_at` | `timestamp('us')` | `timestamp` | No | Batch extraction timestamp (naive UTC) |
| `_batch_id` | `string` | `string` | No | Immutable batch identifier |

---

### 7. `events`
- **Primary Key:** `id`
- **Incremental Cursor:** `id` high-water mark plus a 10-minute `created_at` overlap (`WHERE id > hwm OR created_at >= max_created_at - 10 minutes`, append-only)
- **Notes:** PostgreSQL `properties` `jsonb` is flattened into 4 typed columns (`workout_type`, `paywall_variant`, `source_screen`, `plan_id`) plus canonical `properties_json` string so downstream dbt models remain 100% portable between DuckDB and Databricks without dialect-specific JSON extraction. Contains deliberate SDK double-send traps (~1.5% duplicated within 2 seconds with distinct `id`).

| Column | PyArrow Type | SQL Type (DuckDB / Databricks) | Nullable | Notes |
|---|---|---|---|---|
| `id` | `int64` | `bigint` | No | PK, append-only identity cursor |
| `user_id` | `string` | `string` | No | FK -> `users.id` |
| `session_id` | `string` | `string` | Yes | FK -> `sessions.id` (null for server/billing events) |
| `event_name` | `string` | `string` | No | One of 13 Trailmint event names |
| `event_ts` | `timestamp('us')` | `timestamp` | No | Client/server event timestamp (naive UTC) |
| `workout_type` | `string` | `string` | Yes | Flattened from `properties->>'workout_type'` |
| `paywall_variant` | `string` | `string` | Yes | Flattened from `properties->>'paywall_variant'` |
| `source_screen` | `string` | `string` | Yes | Flattened from `properties->>'source_screen'` |
| `plan_id` | `string` | `string` | Yes | Flattened from `properties->>'plan_id'` |
| `properties_json` | `string` | `string` | No | Canonical sorted JSON string of full `properties` |
| `created_at` | `timestamp('us')` | `timestamp` | No | Server ingestion timestamp (naive UTC) |
| `_extracted_at` | `timestamp('us')` | `timestamp` | No | Batch extraction timestamp (naive UTC) |
| `_batch_id` | `string` | `string` | No | Immutable batch identifier |

**Allowed `event_name` values:** `app_opened`, `onboarding_started`, `onboarding_completed`, `goal_set`, `workout_started`, `workout_completed`, `paywall_viewed`, `trial_started`, `subscription_started`, `subscription_renewed`, `subscription_canceled`, `friend_invited`, `notification_opened`.

---

## Default Synthetic Volume (`python -m ingestion synth --scale 1.0`)

Across the 3 emitted landing batches (`batch_001_initial`, `batch_002_inc`, `batch_003_inc`) spanning 18 months (`2025-06-01` .. `2026-11-30`), the deterministic generator (`--seed 42 --scale 1.0`) lands these row counts (441,372 rows in total; every table appears in all three batches):

- `plans`: 6 rows (2 plan IDs x 3 batches)
- `users`: 6,032 rows (6,000 distinct IDs, including 40 `@stridely.test` internal QA accounts and 113 soft-deleted users)
- `sessions`: 78,143 rows
- `workouts`: 51,109 rows
- `subscriptions`: 528 rows (including late status/renewal updates across batches)
- `payments`: 969 rows (including ~3% failed attempts with retries and ~1% refunds)
- `events`: 304,585 rows (including ~1.5% SDK double-sends within 2 seconds)
