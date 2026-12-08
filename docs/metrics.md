# Metric Catalog

This catalog is the governed business glossary for **Trailmint** product and subscription metrics. All timestamps are normalized to **UTC**; all monetary values are in **USD** (`decimal(18,2)`).

## Reporting cutoffs & universal rules

- **Observation cutoff (`int_reporting_bounds.observation_end`):** `date_trunc('day', latest_extract_at)`, where `latest_extract_at` (`stg_app__extract_clock`) is the **minimum of the per-table latest `_extracted_at`** across all seven raw tables. Every extraction run re-lands every table (each one re-reads its overlap window), so the minimum only lags when a run failed part-way; using it keeps a partial extraction from advancing the clock past tables that were not refreshed. `newest_table_extract_at` (the maximum) is exposed alongside it, and the warn-level singular test `extract_clock_is_consistent` flags a gap of more than 24 hours between the two. Because the extraction day itself may be partial, daily/event-based marts stop at the last **fully observed UTC day** (`< observation_end`).
- **Completed months (`int_reporting_months`):** Monthly revenue and churn marts include only **fully observed UTC calendar months** (`next_month_start <= observation_end`).
- **Internal QA exclusion:** Accounts with `email_domain = 'stridely.test'` are flagged in `stg_app__users` (`is_internal = true`) and excluded from `dim_users` and all downstream marts.
- **Soft-deleted accounts (`users.deleted_at`):** Activity (sessions, workouts, events, trials) recorded **before** `deleted_at` is retained for historical accuracy; activity at or after `deleted_at` is excluded. Settled financial history (`payments`) remains intact.
- **Core actions (`seed_event_taxonomy.csv`):** Nine user-initiated events qualify an account as active: `app_opened`, `onboarding_started`, `onboarding_completed`, `goal_set`, `workout_started`, `workout_completed`, `paywall_viewed`, `friend_invited`, and `notification_opened`. Server/billing events (`trial_started`, `subscription_started`, `subscription_renewed`, `subscription_canceled`) do **not** count toward active-user metrics. A singular test (`core_actions_match_event_taxonomy`) guarantees SQL and seed stay in sync.

---

## Engagement metrics

### Daily Active Users (DAU)
- **Definition:** Distinct customer accounts that triggered at least one qualifying core action on a given UTC day.
- **Formula:** `count(distinct user_id)` where `int_user_activity_daily.activity_date = d.date_day`.
- **Grain:** 1 row per UTC calendar date (`activity_date`).
- **dbt model / MetricFlow metric:** `fct_active_users_daily.dau` / `daily_active_users` (semantic model `fct_active_users_daily`, simple metric with `non_additive_dimension: {name: activity_date, window_agg: max}`).
- **Caveats:** Non-additive across days — when rolled up to week/month in MetricFlow, it returns the period-end balance rather than summing daily counts. Billing-only events do not increment DAU.

### Weekly Active Users (WAU)
- **Definition:** Distinct customer accounts with at least one qualifying core action in the trailing **7 UTC days** (`[activity_date - 6 days, activity_date]`).
- **Formula:** `count(distinct user_id)` where `activity_date between d.date_day - 6 and d.date_day`.
- **Grain:** 1 row per UTC calendar date (`activity_date`).
- **dbt model / MetricFlow metric:** `fct_active_users_daily.wau` / `weekly_active_users` (semantic model `fct_active_users_daily`, `non_additive_dimension: max`).
- **Caveats:** Trailing 7-day rolling window (not Monday-to-Sunday calendar week). Guaranteed `0 <= DAU <= WAU <= MAU` by singular test `active_users_are_nested`.

### Monthly Active Users (MAU)
- **Definition:** Distinct customer accounts with at least one qualifying core action in the trailing **28 UTC days** (`[activity_date - 27 days, activity_date]`).
- **Formula:** `count(distinct user_id)` where `activity_date between d.date_day - 27 and d.date_day`.
- **Grain:** 1 row per UTC calendar date (`activity_date`).
- **dbt model / MetricFlow metric:** `fct_active_users_daily.mau` / `monthly_active_users` (semantic model `fct_active_users_daily`, `non_additive_dimension: max`).
- **Caveats:** Uses a fixed 28-day window (4 full weeks) to eliminate calendar-month length distortion (28 vs 31 days) and weekday-count drift.

### Stickiness (DAU / MAU)
- **Definition:** Share of trailing 28-day active customers who were active on the reporting day.
- **Formula:** `cast(dau as double) / nullif(mau, 0)`.
- **Grain:** 1 row per UTC calendar date (`activity_date`).
- **dbt model / MetricFlow metric:** `fct_active_users_daily.stickiness` / `active_user_stickiness` (ratio metric: `daily_active_users / monthly_active_users`).
- **Caveats:** Returns `null` when `mau = 0`. In MetricFlow, numerator and denominator each resolve to period-end balances before division.

---

## Activation & funnel metrics

### Seven-Day Activation Rate
- **Definition:** Share of mature signups that complete at least **3 workouts** strictly within **7 days (168 hours)** of `signed_up_at`.
- **Formula:**
  - Numerator (`activated_users`): count of accounts where `is_activation_observed = true` and `third_completed_workout_at < signed_up_at + 7 days`.
  - Denominator (`eligible_signups`): count of accounts where `signed_up_at + 7 days <= observation_end`.
  - Rate: `activated_users / nullif(eligible_signups, 0)`.
- **Grain:** Account grain in `fct_user_milestones` (1 row per `user_id`); aggregated by `signup_date` in MetricFlow.
- **dbt model / MetricFlow metric:** `fct_user_milestones` (`activated_at`, `is_activation_observed`) / `activation_rate` (ratio of `activated_users` to `eligible_signups` on semantic model `user_milestones`).
- **Caveats:** Right-censored signups (within 7 days of `observation_end`) are excluded via `is_activation_observed` so immature cohorts never artificially depress activation. The 7-day boundary is **exclusive** (`< signed_up_at + 7 days`), verified by dbt unit test `activation_requires_third_completed_workout_within_seven_days`. Unfinished workouts (`completed_at is null`) and workouts logged prior to `signed_up_at` do not count.

### Signup Activation Funnel (Step & Overall Conversion)
- **Definition:** Strictly ordered six-step customer journey per Monday signup week:
  1. `signed_up`
  2. `onboarding_completed` (`onboarding_completed_at is not null`)
  3. `first_workout` (`first_workout_at >= onboarding_completed_at`)
  4. `activated` (`activated_at >= first_workout_at`)
  5. `trial_started` (`trial_started_at >= activated_at`)
  6. `paid` (`first_trial_paid_at >= trial_started_at`)
- **Formula:**
  - `step_conversion = users_at_step / nullif(previous_step_users, 0)` (step 1 uses `signup_users`).
  - `overall_conversion = users_at_step / nullif(signup_users, 0)`.
- **Grain:** 1 row per `(signup_week, step_number)`.
- **dbt model / MetricFlow metric:** `fct_activation_funnel` (mart table; no standalone MetricFlow metric).
- **Caveats:** Enforces monotonic timestamp ordering (`funnel_is_non_increasing` singular test guarantees `users_at_step <= previous_step_users`). Users who start a trial without first activating do not enter step 5 in this strict funnel (use `fct_trials` for all trials). Recent signup weeks can still mature as later steps occur.

---

## Retention metrics

### Week-N Cohort Retention Rate
- **Definition:** Share of customers who signed up in a given Monday UTC week (`signup_week`) that performed at least one qualifying core action during account-relative 7-day bucket `N` (`days [7N, 7N + 6]` after their individual `signup_date`).
- **Formula:** `cast(retained_users as double) / nullif(cohort_size, 0)`, where `weeks_since_signup = floor(datediff(signup_date, activity_date, day) / 7)`.
- **Grain:** 1 row per `(signup_week, weeks_since_signup)`.
- **dbt model / MetricFlow metric:** `fct_retention_cohorts` (enforced model contract; mart table).
- **Caveats:** A `(signup_week, N)` bucket is emitted **only** once the **latest signup date** in that cohort has completed all 7 days of bucket `N` (`latest_signup_date + 7N + 6 < observation_end`). This prevents partial-week right-censoring (verified by dbt unit tests `retention_bucket_changes_between_day_six_and_seven` and `retention_waits_for_the_last_signup_in_each_cohort`, plus singular test `retention_rates_are_valid`).

---

## Monetization, MRR & churn metrics

### Trial-to-Paid Conversion Rate
- **Definition:** Share of mature subscription trials that record a settled payment (`status in ('succeeded', 'refunded')`) on the same subscription from `trial_started_at` up to `trial_ends_at + 7 days` (exclusive).
- **Formula:**
  - Numerator (`converted_trials`): count of trials where `is_trial_observed = true` and `converted_in_window = true`.
  - Denominator (`eligible_trials`): count of trials where `trial_ends_at + 7 days <= observation_end`.
  - Rate: `converted_trials / nullif(eligible_trials, 0)`.
- **Grain:** 1 row per trial `subscription_id` (`fct_trials`); aggregated by `trial_date` in MetricFlow.
- **dbt model / MetricFlow metric:** `fct_trials` / `trial_to_paid_rate` (ratio of `converted_trials` to `eligible_trials` on semantic model `trial_outcomes`).
- **Caveats:** The 7-day post-trial grace period accommodates payment retries after an initial card decline. Refunded payments still count as evidence that an initial paid settlement succeeded. Trials started on or after `users.deleted_at` are excluded.

### Monthly Recurring Revenue (MRR) & MRR Waterfall
- **Definition:** Normalized recurring monthly value (USD) of paid subscriptions with active paid coverage immediately before the next UTC month begins (`valid_from < next_month_start and valid_to >= next_month_start`). Annual settlements are normalized as `round(amount_usd / 12.0, 2)` per subscription.
- **Formula (plan-level bridge):**
  - `starting_mrr + new_mrr + expansion_mrr - contraction_mrr - churned_mrr + reactivation_mrr = ending_mrr`
  - `starting_mrr(m) = ending_mrr(m - 1)` (enforced by singular test `mrr_bridge_reconciles`).
  - Movement rules (classified at **customer grain** in `int_mrr__movements`, then allocated by plan):
    - `first_paid_month`: the customer's first reporting month with **month-end MRR** (`min(month_start)` in `int_subscriptions__monthly`). A charge that is paid and cancelled inside one month leaves no month-end MRR, so it does not set `first_paid_month`.
    - `new_mrr`: customer has `starting_mrr = 0` and `first_paid_month = month_start` (e.g. an account that paid and cancelled within its first month and subscribes again two months later counts as new, not reactivation, in the return month; unit test `first_paid_month_ignores_intra_month_churn_without_month_end_mrr`).
    - `reactivation_mrr`: customer has `starting_mrr = 0` and `first_paid_month < month_start` (the account held month-end MRR before, lost it, and returned).
    - `churned_mrr`: customer has `ending_mrr = 0` across all plans (`starting_mrr` lost).
    - `expansion_mrr`: continuing customer (`starting_mrr > 0`) where plan `ending_mrr > starting_mrr` (includes plan switches **into** this plan).
    - `contraction_mrr`: continuing customer (`ending_mrr > 0`) where plan `ending_mrr < starting_mrr` (includes plan switches **out of** this plan).
- **Grain:** 1 row per `(month_start, plan_id)` across all completed reporting months and catalog plans.
- **dbt model / MetricFlow metric:** `fct_mrr_monthly` (enforced contract) / `ending_mrr` (`non_additive_dimension: {name: month_start, window_agg: max}`), `new_mrr` (additive `sum`), `churned_mrr` (additive `sum`) on semantic model `fct_mrr_monthly`.
- **Caveats:**
  - Historical paid coverage is reconstructed from settled charges (`payments`), current subscription periods (`subscriptions`), and cancellation timestamps (`int_subscriptions__paid_periods`). An observed renewal within 7 days of scheduled expiry bridges coverage seamlessly; failed payment attempts alone create no coverage.
  - **Billing cadence:** a charge inside the subscription's recorded current period covers until `current_period_end`. Older charges cover a fixed **30 days** (monthly) or **365 days** (annual) from `paid_at`, matching how the source bills (every 30 / 365 days), not calendar months. For example, a monthly charge on Jan 30 whose renewal fails covers until Mar 1, so it still counts in February's ending MRR (unit test `older_paid_periods_use_fixed_30_and_365_day_cadence`).
  - **Refunds:** A refunded charge still covers its period: MRR is a subscription-state metric and the subscription stays active after a refund; refunds are cash adjustments visible in `fct_payments`. Cancellations end coverage at `canceled_at`.
  - Because `premium_monthly` ($9.99) and `premium_annual` ($79.99) have distinct list prices, payment amounts identify the historical plan even after a later plan switch; non-catalog amounts fall back to the subscription's latest plan.
  - At the plan level, a switch from `premium_monthly` ($9.99) to `premium_annual` ($6.67/mo) records $9.99 contraction on monthly and $6.67 expansion on annual (verified by unit test `mrr_plan_switch_is_a_transfer_and_returning_logo_reactivates`). Account-level churn/NRR uses net customer MRR across all plans.

### Logo Churn Rate
- **Definition:** Share of opening paid accounts (`starting_mrr > 0`) that end the month with zero paid MRR (`ending_mrr = 0`).
- **Formula:** `cast(churned_logos as double) / nullif(opening_logos, 0)`.
- **Grain:** 1 row per completed UTC month (`month_start`).
- **dbt model / MetricFlow metric:** `fct_subscription_churn_monthly.logo_churn_rate` (mart table).
- **Caveats:** Accounts acquired and churned within the same calendar month are excluded from the opening base (`opening_logos`). Reconciled against `fct_mrr_monthly` by singular test `subscription_churn_reconciles`.

### Gross Revenue Churn Rate
- **Definition:** Share of opening MRR lost to logo churn and net account-level contraction during the month.
- **Formula:** `cast(logo_churned_mrr + logo_contraction_mrr as double) / nullif(opening_mrr, 0)`, where `logo_contraction_mrr` sums `starting_mrr - ending_mrr` for continuing accounts whose total MRR decreased.
- **Grain:** 1 row per completed UTC month (`month_start`).
- **dbt model / MetricFlow metric:** `fct_subscription_churn_monthly.gross_revenue_churn_rate` (mart table).
- **Caveats:** Excludes expansion and new/reactivation MRR by definition; bounded in `[0, 1]`.

### Net Revenue Retention (NRR)
- **Definition:** Ratio of closing MRR retained from the opening paid cohort (including expansion, net of contraction and churn) to that cohort's opening MRR.
- **Formula:** `cast(retained_mrr as double) / nullif(opening_mrr, 0)`, where `retained_mrr = sum(ending_mrr)` across accounts with `starting_mrr > 0`.
- **Grain:** 1 row per completed UTC month (`month_start`).
- **dbt model / MetricFlow metric:** `fct_subscription_churn_monthly.net_revenue_retention` (mart table).
- **Caveats:** Excludes `new_mrr` and `reactivation_mrr` from accounts that entered the month with zero MRR. NRR can exceed `100%` when expansion among opening accounts outweighs churn and contraction.

---

## MetricFlow semantic layer summary

All 13 MetricFlow metrics are defined using the **new dbt Semantic Layer spec** (no legacy `semantic_models:` or `measures:` blocks) with `dim_date.date_day` as the day time spine:

| MetricFlow Metric | Type | Semantic Model | Aggregation / Formula |
| --- | --- | --- | --- |
| `daily_active_users` | simple | `fct_active_users_daily` | `sum(dau)` (non-additive max on `activity_date`) |
| `weekly_active_users` | simple | `fct_active_users_daily` | `sum(wau)` (non-additive max on `activity_date`) |
| `monthly_active_users` | simple | `fct_active_users_daily` | `sum(mau)` (non-additive max on `activity_date`) |
| `active_user_stickiness` | ratio | — | `daily_active_users / monthly_active_users` |
| `eligible_signups` | simple | `user_milestones` | `sum(case when is_activation_observed then 1 else 0 end)` |
| `activated_users` | simple | `user_milestones` | `sum(case when is_activation_observed and activated_at is not null then 1 else 0 end)` |
| `activation_rate` | ratio | — | `activated_users / eligible_signups` |
| `eligible_trials` | simple | `trial_outcomes` | `sum(case when is_trial_observed then 1 else 0 end)` |
| `converted_trials` | simple | `trial_outcomes` | `sum(case when is_trial_observed and converted_in_window then 1 else 0 end)` |
| `trial_to_paid_rate` | ratio | — | `converted_trials / eligible_trials` |
| `ending_mrr` | simple | `fct_mrr_monthly` | `sum(ending_mrr)` (non-additive max on `month_start`) |
| `new_mrr` | simple | `fct_mrr_monthly` | `sum(new_mrr)` |
| `churned_mrr` | simple | `fct_mrr_monthly` | `sum(churned_mrr)` |
