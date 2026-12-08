select
    d.date_day as month_start,
    cast({{ dbt.dateadd('month', 1, 'd.date_day') }} as timestamp) as next_month_start
from {{ ref('int_calendar_dates') }} as d
cross join {{ ref('int_reporting_bounds') }} as b
where d.date_day = d.month_start
    and d.date_day >= {{ dbt.date_trunc('month', 'b.first_signup_date') }}
    and {{ dbt.dateadd('month', 1, 'd.date_day') }} <= b.observation_end
