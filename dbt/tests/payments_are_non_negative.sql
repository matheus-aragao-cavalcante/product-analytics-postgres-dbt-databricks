select payment_id, amount_usd
from {{ ref('fct_payments') }}
where amount_usd < 0
