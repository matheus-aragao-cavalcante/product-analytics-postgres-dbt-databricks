select
    m.month_start,
    p.subscription_id,
    p.user_id,
    p.plan_id,
    p.mrr
from {{ ref('int_reporting_months') }} as m
inner join {{ ref('int_subscriptions__paid_periods') }} as p
    on p.valid_from < m.next_month_start and p.valid_to >= m.next_month_start
qualify row_number() over (
    partition by m.month_start, p.subscription_id order by p.valid_from desc, p.payment_id desc
) = 1
