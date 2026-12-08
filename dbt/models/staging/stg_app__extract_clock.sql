-- Use the minimum per-table latest extract so a partial extraction never advances
-- the reporting clock ahead of lagging tables (every run re-lands all seven tables).
with extracts as (
    {% for table in ['plans', 'users', 'sessions', 'workouts', 'subscriptions', 'payments', 'events'] %}
        select max(cast(_extracted_at as timestamp)) as extracted_at from {{ source('app', table) }}
        {% if not loop.last %} union all {% endif %}
    {% endfor %}
)

select
    min(extracted_at) as latest_extract_at,
    max(extracted_at) as newest_table_extract_at
from extracts
