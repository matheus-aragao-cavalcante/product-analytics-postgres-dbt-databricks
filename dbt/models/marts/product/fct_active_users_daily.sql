select
    d.date_day as activity_date,
    count(distinct case when a.activity_date = d.date_day then a.user_id end) as dau,
    count(distinct case when a.activity_date >= {{ dbt.dateadd('day', -6, 'd.date_day') }}
        then a.user_id end) as wau,
    count(distinct a.user_id) as mau,
    {{ ratio('count(distinct case when a.activity_date = d.date_day then a.user_id end)', 'count(distinct a.user_id)') }}
        as stickiness
from {{ ref('dim_date') }} as d
cross join {{ ref('int_reporting_bounds') }} as b
left join {{ ref('int_user_activity_daily') }} as a
    on a.activity_date between {{ dbt.dateadd('day', -27, 'd.date_day') }} and d.date_day
where d.date_day >= b.first_signup_date and d.date_day < cast(b.observation_end as date)
group by d.date_day
