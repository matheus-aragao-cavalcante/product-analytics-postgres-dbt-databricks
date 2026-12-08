with cohorts as (
    select signup_week, max(signup_date) as latest_signup_date, count(*) as cohort_size
    from {{ ref('dim_users') }}
    group by signup_week
),

complete_weeks as (
    select
        c.signup_week,
        c.cohort_size,
        {{ retention_week('c.latest_signup_date', 'd.date_day') }} as weeks_since_signup
    from cohorts as c
    cross join {{ ref('int_reporting_bounds') }} as b
    inner join {{ ref('dim_date') }} as d
        on d.date_day >= c.latest_signup_date
        and mod({{ dbt.datediff('c.latest_signup_date', 'd.date_day', 'day') }}, 7) = 0
        and {{ dbt.dateadd('day', 6, 'd.date_day') }} < cast(b.observation_end as date)
),

retention as (
    select signup_week, weeks_since_signup, count(*) as retained_users
    from {{ ref('int_retention__activity_weeks') }}
    group by signup_week, weeks_since_signup
)

select
    cast(w.signup_week as date) as signup_week,
    cast(w.weeks_since_signup as int) as weeks_since_signup,
    cast(w.cohort_size as bigint) as cohort_size,
    cast(coalesce(r.retained_users, 0) as bigint) as retained_users,
    cast({{ ratio('coalesce(r.retained_users, 0)', 'w.cohort_size') }} as double) as retention_rate
from complete_weeks as w
left join retention as r
    on w.signup_week = r.signup_week and w.weeks_since_signup = r.weeks_since_signup
