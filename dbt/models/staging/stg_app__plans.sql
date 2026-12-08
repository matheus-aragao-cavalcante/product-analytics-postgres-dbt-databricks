select
    cast(id as string) as plan_id,
    cast(name as string) as plan_name,
    cast(billing_interval as string) as billing_interval,
    cast(price_usd as decimal(18,2)) as price_usd,
    cast(trial_days as int) as trial_days,
    cast(active as boolean) as is_active,
    cast(updated_at as timestamp) as updated_at,
    cast(_extracted_at as timestamp) as _extracted_at,
    cast(_batch_id as string) as _batch_id
from {{ source('app', 'plans') }}
qualify row_number() over (
    partition by id order by updated_at desc, _extracted_at desc, _batch_id desc
) = 1
