-- Keep billing history for soft-deleted customers.
select p.payment_id, p.subscription_id, p.user_id, p.amount_usd, p.status, p.paid_at, p.provider
from {{ ref('stg_app__payments') }} as p
inner join {{ ref('int_users__customers') }} as u on p.user_id = u.user_id
