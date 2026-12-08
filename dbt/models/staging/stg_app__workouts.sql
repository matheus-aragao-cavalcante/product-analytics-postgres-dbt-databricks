select
    cast(id as string) as workout_id,
    cast(user_id as string) as user_id,
    cast(workout_type as string) as workout_type,
    cast(started_at as timestamp) as started_at,
    cast(completed_at as timestamp) as completed_at,
    cast(duration_seconds as int) as duration_seconds,
    cast(calories as int) as calories,
    cast(updated_at as timestamp) as updated_at,
    cast(_extracted_at as timestamp) as _extracted_at,
    cast(_batch_id as string) as _batch_id
from {{ source('app', 'workouts') }}
qualify row_number() over (
    partition by id order by updated_at desc, _extracted_at desc, _batch_id desc
) = 1
