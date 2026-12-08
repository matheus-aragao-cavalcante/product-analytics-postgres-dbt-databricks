select
    cast(id as string) as subscription_id,
    cast(user_id as string) as user_id,
    cast(plan_id as string) as plan_id,
    cast(status as string) as status,
    cast(trial_started_at as timestamp) as trial_started_at,
    cast(trial_ends_at as timestamp) as trial_ends_at,
    cast(started_at as timestamp) as started_at,
    cast(current_period_start as timestamp) as current_period_start,
    cast(current_period_end as timestamp) as current_period_end,
    cast(canceled_at as timestamp) as canceled_at,
    cast(cancel_reason as string) as cancel_reason,
    cast(updated_at as timestamp) as updated_at,
    cast(_extracted_at as timestamp) as _extracted_at,
    cast(_batch_id as string) as _batch_id
from {{ source('app', 'subscriptions') }}
qualify row_number() over (
    partition by id order by updated_at desc, _extracted_at desc, _batch_id desc
) = 1
