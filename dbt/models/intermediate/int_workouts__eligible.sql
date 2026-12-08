select
    w.workout_id,
    w.user_id,
    w.workout_type,
    w.started_at,
    case when u.deleted_at is null or w.completed_at < u.deleted_at then w.completed_at end as completed_at,
    w.duration_seconds,
    w.calories
from {{ ref('stg_app__workouts') }} as w
inner join {{ ref('int_users__customers') }} as u on w.user_id = u.user_id
where u.deleted_at is null or w.started_at < u.deleted_at
