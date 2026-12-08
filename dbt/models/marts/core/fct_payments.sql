select payment_id, subscription_id, user_id, amount_usd, status, paid_at, provider
from {{ ref('int_payments__eligible') }}
