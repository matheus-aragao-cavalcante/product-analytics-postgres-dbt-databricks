select
    u.user_id,
    u.signup_week,
    {{ retention_week('u.signup_date', 'a.activity_date') }} as weeks_since_signup
from {{ ref('int_users__customers') }} as u
inner join {{ ref('int_user_activity_daily') }} as a on u.user_id = a.user_id
where a.activity_date >= u.signup_date
group by u.user_id, u.signup_week, {{ retention_week('u.signup_date', 'a.activity_date') }}
