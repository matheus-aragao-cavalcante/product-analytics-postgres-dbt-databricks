with onboarding as (
    select e.user_id, min(e.event_ts) as onboarding_completed_at
    from {{ ref('int_events__eligible') }} as e
    inner join {{ ref('int_users__customers') }} as u on e.user_id = u.user_id
    cross join {{ ref('int_reporting_bounds') }} as b
    where e.event_name = 'onboarding_completed'
        and e.event_ts >= u.signed_up_at
        and e.event_ts < b.observation_end
    group by e.user_id
),

completed_workouts as (
    select
        w.user_id,
        w.completed_at,
        row_number() over (partition by w.user_id order by w.completed_at, w.workout_id) as completion_number
    from {{ ref('int_workouts__eligible') }} as w
    inner join {{ ref('int_users__customers') }} as u on w.user_id = u.user_id
    cross join {{ ref('int_reporting_bounds') }} as b
    where w.completed_at >= u.signed_up_at and w.completed_at < b.observation_end
),

workout_milestones as (
    select
        user_id,
        min(completed_at) as first_workout_at,
        max(case when completion_number = 3 then completed_at end) as third_workout_at
    from completed_workouts
    group by user_id
),

first_trial as (
    select user_id, trial_started_at, first_paid_at as first_trial_paid_at
    from {{ ref('int_trials__outcomes') }}
    qualify row_number() over (partition by user_id order by trial_started_at, subscription_id) = 1
),

first_paid as (
    select p.user_id, min(p.paid_at) as first_paid_at
    from {{ ref('int_payments__eligible') }} as p
    cross join {{ ref('int_reporting_bounds') }} as b
    where p.status in ('succeeded', 'refunded') and p.paid_at < b.observation_end
    group by p.user_id
)

select
    u.user_id,
    u.signed_up_at,
    u.signup_date,
    u.signup_week,
    o.onboarding_completed_at,
    w.first_workout_at,
    case when w.third_workout_at < {{ dbt.dateadd('day', 7, 'u.signed_up_at') }}
        then w.third_workout_at end as activated_at,
    t.trial_started_at,
    p.first_paid_at,
    t.first_trial_paid_at,
    coalesce({{ dbt.dateadd('day', 7, 'u.signed_up_at') }} <= b.observation_end, false) as is_activation_observed
from {{ ref('int_users__customers') }} as u
cross join {{ ref('int_reporting_bounds') }} as b
left join onboarding as o on u.user_id = o.user_id
left join workout_milestones as w on u.user_id = w.user_id
left join first_trial as t on u.user_id = t.user_id
left join first_paid as p on u.user_id = p.user_id
where u.signed_up_at < b.observation_end
