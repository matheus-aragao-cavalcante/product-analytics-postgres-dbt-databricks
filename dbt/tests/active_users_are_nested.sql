select *
from {{ ref('fct_active_users_daily') }}
where dau < 0 or dau > wau or wau > mau or stickiness < 0 or stickiness > 1
