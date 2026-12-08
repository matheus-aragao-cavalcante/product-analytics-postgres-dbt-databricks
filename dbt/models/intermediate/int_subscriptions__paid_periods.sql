-- A uniquely priced settlement can identify the historical plan after a plan switch.
with unique_plan_prices as (
    select price_usd, min(plan_id) as plan_id
    from {{ ref('stg_app__plans') }}
    group by price_usd
    having count(*) = 1
),

settlements as (
    select
        p.payment_id,
        p.subscription_id,
        p.user_id,
        p.paid_at,
        p.amount_usd,
        plan.plan_id,
        plan.billing_interval,
        s.current_period_start,
        s.current_period_end,
        coalesce(s.canceled_at, case when s.status in ('canceled', 'expired')
            then s.current_period_end end) as terminal_at,
        lead(p.paid_at) over (
            partition by p.subscription_id order by p.paid_at, p.payment_id
        ) as next_paid_at
    from {{ ref('int_payments__eligible') }} as p
    inner join {{ ref('stg_app__subscriptions') }} as s
        on p.subscription_id = s.subscription_id and p.user_id = s.user_id
    left join unique_plan_prices as price on p.amount_usd = price.price_usd
    inner join {{ ref('stg_app__plans') }} as plan on coalesce(price.plan_id, s.plan_id) = plan.plan_id
    cross join {{ ref('int_reporting_bounds') }} as b
    -- Refunded charges stay included: MRR tracks subscription state and refunds do not cancel coverage.
    where p.status in ('succeeded', 'refunded')
        and p.amount_usd > 0
        and p.paid_at < b.observation_end
),

-- Use the recorded period for current coverage and infer older ends from 30/365-day billing cadence.
coverage as (
    select
        *,
        case
            when paid_at >= current_period_start and paid_at < current_period_end then current_period_end
            when billing_interval = 'year' then {{ dbt.dateadd('day', 365, 'paid_at') }}
            else {{ dbt.dateadd('day', 30, 'paid_at') }}
        end as scheduled_end
    from settlements
),

-- Bridge a renewal gap of up to seven days when the next settlement is observed.
renewals as (
    select
        *,
        case when next_paid_at <= {{ dbt.dateadd('day', 7, 'scheduled_end') }}
            then next_paid_at else scheduled_end end as period_end
    from coverage
)

select
    payment_id,
    subscription_id,
    user_id,
    plan_id,
    paid_at as valid_from,
    case when terminal_at < period_end then terminal_at else period_end end as valid_to,
    cast(case when billing_interval = 'year'
        then round(amount_usd / 12.0, 2) else amount_usd end as decimal(18,2)) as mrr
from renewals
