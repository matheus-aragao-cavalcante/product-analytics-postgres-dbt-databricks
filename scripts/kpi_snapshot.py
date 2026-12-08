"""Regenerate docs/sample_results.md from a completed DuckDB dbt build."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]


def percentage(value: float | None) -> str:
    return "n/a" if value is None else f"{value:.1%}"


def usd(value: object) -> str:
    return f"${value:,.2f}"


def markdown_table(headers: tuple[str, ...], rows: list[tuple[str, ...]]) -> str:
    lines = [headers, ("---",) * len(headers), *rows]
    return "\n".join("| " + " | ".join(row) + " |" for row in lines)


def check_warehouse(warehouse: duckdb.DuckDBPyConnection) -> None:
    failures = warehouse.execute(
        """
        with monthly_bridge as (
            select *,
                lag(ending_mrr, 1, 0) over (partition by plan_id order by month_start) as previous_ending_mrr
            from main.fct_mrr_monthly
        )
        select 'activity ordering or stickiness' as rule
        from main.fct_active_users_daily
        where dau < 0 or dau > wau or wau > mau or stickiness not between 0 and 1
        union all
        select 'retention counts or rate'
        from main.fct_retention_cohorts
        where retained_users not between 0 and cohort_size or retention_rate not between 0 and 1
        union all
        select 'funnel conversion'
        from main.fct_activation_funnel
        where step_conversion not between 0 and 1 or overall_conversion not between 0 and 1
        union all
        select 'payment amount'
        from main.fct_payments
        where amount_usd < 0
        union all
        select 'MRR bridge or prior-month balance'
        from monthly_bridge
        where starting_mrr + new_mrr + expansion_mrr - contraction_mrr - churned_mrr + reactivation_mrr <> ending_mrr
            or starting_mrr <> previous_ending_mrr
            or least(starting_mrr, new_mrr, expansion_mrr, contraction_mrr, churned_mrr,
                reactivation_mrr, ending_mrr) < 0
        union all
        select 'plan price'
        from main.dim_plans
        where price_usd < 0
        union all
        select 'churn or revenue retention'
        from main.fct_subscription_churn_monthly
        where churned_logos not between 0 and opening_logos or logo_churn_rate not between 0 and 1
            or gross_revenue_churn_rate not between 0 and 1 or net_revenue_retention < 0
        """
    ).fetchall()
    if failures:
        rules = ", ".join(sorted({rule for (rule,) in failures}))
        raise ValueError(f"Warehouse validation found {len(failures)} failing rows across {rules}.")


def render(warehouse: duckdb.DuckDBPyConnection) -> str:
    daily = warehouse.execute(
        """
        select activity_date, dau, wau, mau, stickiness
        from main.fct_active_users_daily
        order by activity_date desc
        limit 1
        """
    ).fetchone()
    mrr = warehouse.execute(
        """
        select month_start, sum(ending_mrr), sum(new_mrr), sum(churned_mrr)
        from main.fct_mrr_monthly
        group by month_start
        order by month_start desc
        limit 1
        """
    ).fetchone()
    if daily is None or mrr is None:
        raise ValueError("Build the DuckDB project with at least one complete reporting month first.")

    day, dau, wau, mau, stickiness = daily
    month, ending_mrr, new_mrr, churned_mrr = mrr
    churn, revenue_churn, nrr = warehouse.execute(
        """
        select logo_churn_rate, gross_revenue_churn_rate, net_revenue_retention
        from main.fct_subscription_churn_monthly
        where month_start = ?
        """,
        [month],
    ).fetchone()
    activated, signups = warehouse.execute(
        """
        select count(activated_at), count(*)
        from main.fct_user_milestones
        where is_activation_observed
        """
    ).fetchone()
    converted, trials = warehouse.execute(
        """
        select count(*) filter (where converted_in_window), count(*)
        from main.fct_trials
        where is_trial_observed
        """
    ).fetchone()
    month_label = month.strftime("%B %Y")
    headlines = [
        ("DAU", str(day), f"{dau:,}"),
        ("WAU · trailing 7 days", str(day), f"{wau:,}"),
        ("MAU · trailing 28 days", str(day), f"{mau:,}"),
        ("Stickiness", str(day), percentage(stickiness)),
        ("Seven-day activation", f"{signups:,} eligible signups", percentage(activated / signups if signups else None)),
        ("Trial-to-paid conversion", f"{trials:,} eligible trials", percentage(converted / trials if trials else None)),
        ("Ending MRR", month_label, usd(ending_mrr)),
        ("New MRR", month_label, usd(new_mrr)),
        ("Churned MRR", month_label, usd(churned_mrr)),
        ("Logo churn", month_label, percentage(churn)),
        ("Gross revenue churn", month_label, percentage(revenue_churn)),
        ("Net revenue retention", month_label, percentage(nrr)),
    ]
    bridges = warehouse.execute(
        """
        select plan_id, starting_mrr, new_mrr, expansion_mrr, contraction_mrr, churned_mrr, reactivation_mrr, ending_mrr
        from main.fct_mrr_monthly
        where month_start = ?
        order by plan_id
        """,
        [month],
    ).fetchall()
    cohorts = warehouse.execute(
        """
        with selected_cohort as (
            select max(signup_week) as signup_week
            from main.fct_retention_cohorts
            where weeks_since_signup = 4
        )
        select r.signup_week, r.weeks_since_signup, r.cohort_size, r.retained_users, r.retention_rate
        from main.fct_retention_cohorts as r
        inner join selected_cohort as s on r.signup_week = s.signup_week
        where r.weeks_since_signup in (0, 1, 4)
        order by r.weeks_since_signup
        """
    ).fetchall()
    return (
        "\n\n".join(
            [
                "# Sample results",
                "The figures come from fictional, synthetic Trailmint data. The reporting cutoff is "
                f"{day:%B %d, %Y} UTC. Activation comes from `fct_user_milestones` and trial conversion "
                "comes from `fct_trials`. See the [metric definitions](metrics.md) for windows and denominators.",
                markdown_table(("KPI", "Window", "Value"), headlines),
                f"## Plan MRR bridge · {month_label}",
                markdown_table(
                    ("Plan", "Starting", "New", "Expansion", "Contraction", "Churned", "Reactivation", "Ending"),
                    [(plan, *(usd(amount) for amount in amounts)) for plan, *amounts in bridges],
                ),
                "## Example signup cohort",
                markdown_table(
                    ("Signup week", "Week since signup", "Cohort size", "Retained", "Retention"),
                    [
                        (str(week), str(index), f"{size:,}", f"{users:,}", percentage(rate))
                        for week, index, size, users, rate in cohorts
                    ],
                ),
                "Regenerate with `python scripts/kpi_snapshot.py --warehouse dbt/ci.duckdb` from the repository root.",
            ]
        )
        + "\n"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", type=Path, default=ROOT / "dbt" / "ci.duckdb")
    parser.add_argument("--output", type=Path, default=ROOT / "docs" / "sample_results.md")
    args = parser.parse_args()
    with duckdb.connect(str(args.warehouse), read_only=True) as warehouse:
        check_warehouse(warehouse)
        report = render(warehouse)
    args.output.write_text(report, encoding="utf-8")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
