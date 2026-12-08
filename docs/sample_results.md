# Sample results

The figures come from fictional, synthetic Trailmint data. The reporting cutoff is November 30, 2026 UTC. Activation comes from `fct_user_milestones` and trial conversion comes from `fct_trials`. See the [metric definitions](metrics.md) for windows and denominators.

| KPI | Window | Value |
| --- | --- | --- |
| DAU | 2026-11-30 | 222 |
| WAU · trailing 7 days | 2026-11-30 | 846 |
| MAU · trailing 28 days | 2026-11-30 | 2,068 |
| Stickiness | 2026-11-30 | 10.7% |
| Seven-day activation | 5,843 eligible signups | 35.9% |
| Trial-to-paid conversion | 416 eligible trials | 43.5% |
| Ending MRR | November 2026 | $1,176.19 |
| New MRR | November 2026 | $136.57 |
| Churned MRR | November 2026 | $56.62 |
| Logo churn | November 2026 | 4.5% |
| Gross revenue churn | November 2026 | 5.7% |
| Net revenue retention | November 2026 | 94.3% |

## Plan MRR bridge · November 2026

| Plan | Starting | New | Expansion | Contraction | Churned | Reactivation | Ending |
| --- | --- | --- | --- | --- | --- | --- | --- |
| premium_annual | $433.55 | $26.68 | $13.34 | $0.00 | $6.67 | $0.00 | $466.90 |
| premium_monthly | $669.33 | $109.89 | $0.00 | $19.98 | $49.95 | $0.00 | $709.29 |

## Example signup cohort

| Signup week | Week since signup | Cohort size | Retained | Retention |
| --- | --- | --- | --- | --- |
| 2026-10-19 | 0 | 79 | 79 | 100.0% |
| 2026-10-19 | 1 | 79 | 26 | 32.9% |
| 2026-10-19 | 4 | 79 | 18 | 22.8% |

Regenerate with `python scripts/kpi_snapshot.py --warehouse dbt/ci.duckdb` from the repository root.
