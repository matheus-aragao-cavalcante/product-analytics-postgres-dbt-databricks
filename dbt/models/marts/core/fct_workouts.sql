select workout_id, user_id, workout_type, started_at, completed_at, duration_seconds, calories
from {{ ref('int_workouts__eligible') }}
