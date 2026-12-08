with plan_totals as (
    select month_start, sum(starting_mrr) as opening_mrr, sum(churned_mrr) as churned_mrr
    from {{ ref('fct_mrr_monthly') }}
    group by month_start
)

select c.*
from {{ ref('fct_subscription_churn_monthly') }} as c
left join plan_totals as p on c.month_start = p.month_start
where c.opening_mrr <> coalesce(p.opening_mrr, 0)
    or c.logo_churned_mrr <> coalesce(p.churned_mrr, 0)
    or c.churned_logos > c.opening_logos
    or c.logo_churn_rate < 0 or c.logo_churn_rate > 1
    or c.gross_revenue_churn_rate < 0 or c.gross_revenue_churn_rate > 1
    or c.net_revenue_retention < 0
