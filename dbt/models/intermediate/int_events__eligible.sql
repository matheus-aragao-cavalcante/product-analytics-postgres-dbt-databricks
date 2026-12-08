select
    e.event_id,
    e.user_id,
    s.session_id,
    e.event_name,
    e.event_ts,
    e.workout_type,
    e.paywall_variant,
    e.source_screen,
    e.plan_id,
    e.properties_json,
    e.created_at,
    e._extracted_at,
    e._batch_id
from {{ ref('stg_app__events') }} as e
inner join {{ ref('int_users__customers') }} as u on e.user_id = u.user_id
left join {{ ref('int_sessions__eligible') }} as s on e.session_id = s.session_id and e.user_id = s.user_id
where u.deleted_at is null or e.event_ts < u.deleted_at
