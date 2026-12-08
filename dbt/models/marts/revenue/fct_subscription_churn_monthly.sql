with opening_base as (
    select
        month_start,
        count(*) as opening_logos,
        sum(case when ending_mrr = 0 then 1 else 0 end) as churned_logos,
        sum(starting_mrr) as opening_mrr,
        sum(case when ending_mrr = 0 then starting_mrr else 0 end) as logo_churned_mrr,
        sum(case when ending_mrr > 0 and ending_mrr < starting_mrr
            then starting_mrr - ending_mrr else 0 end) as logo_contraction_mrr,
        sum(ending_mrr) as retained_mrr
    from {{ ref('int_mrr__user_balances') }}
    where starting_mrr > 0
    group by month_start
)

select
    m.month_start,
    coalesce(b.opening_logos, 0) as opening_logos,
    coalesce(b.churned_logos, 0) as churned_logos,
    coalesce(b.opening_mrr, 0) as opening_mrr,
    coalesce(b.logo_churned_mrr, 0) as logo_churned_mrr,
    coalesce(b.logo_contraction_mrr, 0) as logo_contraction_mrr,
    coalesce(b.retained_mrr, 0) as retained_mrr,
    {{ ratio('b.churned_logos', 'b.opening_logos') }} as logo_churn_rate,
    {{ ratio('b.logo_churned_mrr + b.logo_contraction_mrr', 'b.opening_mrr') }} as gross_revenue_churn_rate,
    {{ ratio('b.retained_mrr', 'b.opening_mrr') }} as net_revenue_retention
from {{ ref('int_reporting_months') }} as m
left join opening_base as b on m.month_start = b.month_start
