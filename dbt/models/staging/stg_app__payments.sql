select
    cast(id as string) as payment_id,
    cast(subscription_id as string) as subscription_id,
    cast(user_id as string) as user_id,
    cast(amount_usd as decimal(18,2)) as amount_usd,
    cast(status as string) as status,
    cast(paid_at as timestamp) as paid_at,
    cast(provider as string) as provider,
    cast(updated_at as timestamp) as updated_at,
    cast(_extracted_at as timestamp) as _extracted_at,
    cast(_batch_id as string) as _batch_id
from {{ source('app', 'payments') }}
qualify row_number() over (
    partition by id order by updated_at desc, _extracted_at desc, _batch_id desc
) = 1
