{{ config(severity='warn') }}

select e.event_id, e.user_id, e.event_ts, u.signed_up_at
from {{ ref('fct_events') }} as e
inner join {{ ref('dim_users') }} as u on e.user_id = u.user_id
where e.event_ts < {{ dbt.dateadd('minute', -5, 'u.signed_up_at') }}
