-- Use the account's total balance to classify the lifecycle, then allocate movements by plan.
select
    b.month_start,
    b.user_id,
    b.plan_id,
    b.starting_mrr,
    b.ending_mrr,
    case
        when u.starting_mrr = 0 and u.first_paid_month = b.month_start then b.ending_mrr
        else 0
    end as new_mrr,
    -- Plan transfers move the full old and new allocations while the logo remains subscribed.
    case
        when u.starting_mrr > 0 and b.ending_mrr > b.starting_mrr then b.ending_mrr - b.starting_mrr
        else 0
    end as expansion_mrr,
    case
        when u.ending_mrr > 0 and b.ending_mrr < b.starting_mrr then b.starting_mrr - b.ending_mrr
        else 0
    end as contraction_mrr,
    case when u.ending_mrr = 0 then b.starting_mrr else 0 end as churned_mrr,
    case
        when u.starting_mrr = 0 and u.first_paid_month < b.month_start then b.ending_mrr
        else 0
    end as reactivation_mrr
from {{ ref('int_mrr__user_plan_balances') }} as b
inner join {{ ref('int_mrr__user_balances') }} as u
    on b.month_start = u.month_start and b.user_id = u.user_id
