select
    cast(user_id as string) as user_id,
    cast(signed_up_at as timestamp) as signed_up_at,
    cast(signup_date as date) as signup_date,
    cast(signup_week as date) as signup_week,
    cast(country_code as string) as country_code,
    cast(signup_platform as string) as signup_platform,
    cast(acquisition_channel as string) as acquisition_channel,
    cast(marketing_opt_in as boolean) as marketing_opt_in,
    cast(birth_year as int) as birth_year,
    cast(deleted_at as timestamp) as deleted_at,
    cast(deleted_at is not null as boolean) as is_deleted
from {{ ref('int_users__customers') }}
