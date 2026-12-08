{% set start = modules.datetime.date.fromisoformat(var('calendar_start')) %}
{% set end = modules.datetime.date.fromisoformat(var('calendar_end')) %}
{% if end <= start %}
    {{ exceptions.raise_compiler_error('calendar_end must be later than calendar_start') }}
{% endif %}

with spine as (
    {{ dbt_utils.date_spine(
        datepart='day',
        start_date="cast('" ~ start.isoformat() ~ "' as date)",
        end_date="cast('" ~ end.isoformat() ~ "' as date)"
    ) }}
)

select
    cast(date_day as date) as date_day,
    cast({{ dbt.date_trunc('week', 'date_day') }} as date) as week_start,
    cast({{ dbt.date_trunc('month', 'date_day') }} as date) as month_start
from spine
