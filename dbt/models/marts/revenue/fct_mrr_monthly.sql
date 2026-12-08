select
    cast(m.month_start as date) as month_start,
    cast(p.plan_id as string) as plan_id,
    cast(coalesce(sum(x.starting_mrr), 0) as decimal(18,2)) as starting_mrr,
    cast(coalesce(sum(x.new_mrr), 0) as decimal(18,2)) as new_mrr,
    cast(coalesce(sum(x.expansion_mrr), 0) as decimal(18,2)) as expansion_mrr,
    cast(coalesce(sum(x.contraction_mrr), 0) as decimal(18,2)) as contraction_mrr,
    cast(coalesce(sum(x.churned_mrr), 0) as decimal(18,2)) as churned_mrr,
    cast(coalesce(sum(x.reactivation_mrr), 0) as decimal(18,2)) as reactivation_mrr,
    cast(coalesce(sum(x.ending_mrr), 0) as decimal(18,2)) as ending_mrr
from {{ ref('int_reporting_months') }} as m
cross join {{ ref('dim_plans') }} as p
left join {{ ref('int_mrr__movements') }} as x
    on m.month_start = x.month_start and p.plan_id = x.plan_id
group by m.month_start, p.plan_id
