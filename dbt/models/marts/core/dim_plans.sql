select plan_id, plan_name, billing_interval, price_usd, trial_days, is_active
from {{ ref('stg_app__plans') }}
