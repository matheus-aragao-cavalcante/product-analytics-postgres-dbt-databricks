select
    user_id,
    signed_up_at,
    signup_date,
    signup_week,
    onboarding_completed_at,
    first_workout_at,
    activated_at,
    trial_started_at,
    first_paid_at,
    first_trial_paid_at,
    is_activation_observed
from {{ ref('int_users__milestones') }}
