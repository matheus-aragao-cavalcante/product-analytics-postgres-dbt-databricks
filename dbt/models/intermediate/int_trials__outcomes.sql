with trial_payments as (
    select
        s.subscription_id,
        s.user_id,
        s.trial_started_at,
        s.trial_ends_at,
        min(p.paid_at) as first_paid_at
    from {{ ref('stg_app__subscriptions') }} as s
    inner join {{ ref('int_users__customers') }} as u on s.user_id = u.user_id
    cross join {{ ref('int_reporting_bounds') }} as b
    left join {{ ref('int_payments__eligible') }} as p
        on s.subscription_id = p.subscription_id
        and s.user_id = p.user_id
        and p.status in ('succeeded', 'refunded')
        and p.paid_at >= s.trial_started_at
        and p.paid_at < b.observation_end
    where s.trial_started_at >= u.signed_up_at
        and s.trial_started_at < b.observation_end
        and (u.deleted_at is null or s.trial_started_at < u.deleted_at)
    group by s.subscription_id, s.user_id, s.trial_started_at, s.trial_ends_at
)

select
    t.*,
    cast(t.trial_started_at as date) as trial_date,
    coalesce({{ dbt.dateadd('day', 7, 't.trial_ends_at') }} <= b.observation_end, false) as is_trial_observed,
    coalesce(t.first_paid_at < {{ dbt.dateadd('day', 7, 't.trial_ends_at') }}, false) as converted_in_window
from trial_payments as t
cross join {{ ref('int_reporting_bounds') }} as b
