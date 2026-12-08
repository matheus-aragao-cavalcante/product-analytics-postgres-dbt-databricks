select
    cast(id as string) as session_id,
    cast(user_id as string) as user_id,
    cast(platform as string) as platform,
    cast(app_version as string) as app_version,
    cast(started_at as timestamp) as started_at,
    cast(ended_at as timestamp) as ended_at,
    cast(updated_at as timestamp) as updated_at,
    cast(_extracted_at as timestamp) as _extracted_at,
    cast(_batch_id as string) as _batch_id
from {{ source('app', 'sessions') }}
qualify row_number() over (
    partition by id order by updated_at desc, _extracted_at desc, _batch_id desc
) = 1
