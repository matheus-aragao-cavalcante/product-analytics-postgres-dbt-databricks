with contributions as (
    select month_start, user_id, plan_id, mrr as ending_mrr, cast(0 as decimal(18,2)) as starting_mrr
    from {{ ref('int_subscriptions__monthly') }}

    union all

    select
        cast({{ dbt.dateadd('month', 1, 'month_start') }} as date) as month_start,
        user_id,
        plan_id,
        cast(0 as decimal(18,2)) as ending_mrr,
        mrr as starting_mrr
    from {{ ref('int_subscriptions__monthly') }}
)

select
    c.month_start,
    c.user_id,
    c.plan_id,
    sum(c.starting_mrr) as starting_mrr,
    sum(c.ending_mrr) as ending_mrr
from contributions as c
inner join {{ ref('int_reporting_months') }} as m on c.month_start = m.month_start
group by c.month_start, c.user_id, c.plan_id
