-- The dbt_utils.date_spine calendar is shared with the reporting month calculation.
select date_day, week_start, month_start
from {{ ref('int_calendar_dates') }}
