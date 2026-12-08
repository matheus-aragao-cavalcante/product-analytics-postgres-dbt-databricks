select
    subscription_id,
    user_id,
    trial_started_at,
    trial_ends_at,
    trial_date,
    first_paid_at,
    is_trial_observed,
    converted_in_window
from {{ ref('int_trials__outcomes') }}
