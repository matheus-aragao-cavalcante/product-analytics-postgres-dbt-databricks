-- The extraction day may be partial. Use its UTC midnight as the exclusive cutoff.
select
    (select min(signup_date) from {{ ref('int_users__customers') }}) as first_signup_date,
    latest_extract_at,
    cast({{ dbt.date_trunc('day', 'latest_extract_at') }} as timestamp) as observation_end
from {{ ref('stg_app__extract_clock') }}
