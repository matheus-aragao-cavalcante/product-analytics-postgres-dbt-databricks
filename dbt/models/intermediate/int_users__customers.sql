select
    user_id,
    signed_up_at,
    cast(signed_up_at as date) as signup_date,
    cast({{ dbt.date_trunc('week', 'signed_up_at') }} as date) as signup_week,
    country_code,
    signup_platform,
    acquisition_channel,
    marketing_opt_in,
    birth_year,
    deleted_at
from {{ ref('stg_app__users') }}
where not is_internal
