with by_id as (
    select
        cast(id as bigint) as event_id,
        cast(user_id as string) as user_id,
        cast(session_id as string) as session_id,
        cast(event_name as string) as event_name,
        cast(event_ts as timestamp) as event_ts,
        cast(workout_type as string) as workout_type,
        cast(paywall_variant as string) as paywall_variant,
        cast(source_screen as string) as source_screen,
        cast(plan_id as string) as plan_id,
        cast(properties_json as string) as properties_json,
        cast(created_at as timestamp) as created_at,
        cast(_extracted_at as timestamp) as _extracted_at,
        cast(_batch_id as string) as _batch_id
    from {{ source('app', 'events') }}
    qualify row_number() over (
        partition by id order by _extracted_at desc, _batch_id desc
    ) = 1
),

sequenced as (
    select
        *,
        lag(event_ts) over (partition by user_id, event_name order by event_ts, event_id)
            as previous_event_ts
    from by_id
)

-- Compare adjacent sends so a retry chain can extend beyond two seconds from its first send.
select
    event_id,
    user_id,
    session_id,
    event_name,
    event_ts,
    workout_type,
    paywall_variant,
    source_screen,
    plan_id,
    properties_json,
    created_at,
    _extracted_at,
    _batch_id
from sequenced
where previous_event_ts is null
    or event_ts > {{ dbt.dateadd('second', 2, 'previous_event_ts') }}
