select
    cast(id as string) as user_id,
    cast(email_sha256 as string) as email_sha256,
    lower(trim(cast(email_domain as string))) as email_domain,
    cast(created_at as timestamp) as signed_up_at,
    cast(updated_at as timestamp) as updated_at,
    nullif(upper(trim(cast(country_code as string))), '') as country_code,
    cast(signup_platform as string) as signup_platform,
    cast(acquisition_channel as string) as acquisition_channel,
    cast(marketing_opt_in as boolean) as marketing_opt_in,
    cast(birth_year as int) as birth_year,
    cast(deleted_at as timestamp) as deleted_at,
    coalesce(lower(trim(cast(email_domain as string))) = 'stridely.test', false) as is_internal,
    cast(_extracted_at as timestamp) as _extracted_at,
    cast(_batch_id as string) as _batch_id
from {{ source('app', 'users') }}
qualify row_number() over (
    partition by id order by updated_at desc, _extracted_at desc, _batch_id desc
) = 1
