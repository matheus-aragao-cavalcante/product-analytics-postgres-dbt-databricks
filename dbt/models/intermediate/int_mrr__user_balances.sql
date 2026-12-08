with first_paid as (
    select user_id, min(month_start) as first_paid_month
    from {{ ref('int_subscriptions__monthly') }}
    group by user_id
)

select
    b.month_start,
    b.user_id,
    sum(b.starting_mrr) as starting_mrr,
    sum(b.ending_mrr) as ending_mrr,
    p.first_paid_month
from {{ ref('int_mrr__user_plan_balances') }} as b
inner join first_paid as p on b.user_id = p.user_id
group by b.month_start, b.user_id, p.first_paid_month
