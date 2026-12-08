with core_actions as (
    {{ core_action_events() }}
)

select
    e.user_id,
    cast(e.event_ts as date) as activity_date
from {{ ref('int_events__eligible') }} as e
inner join {{ ref('int_users__customers') }} as u on e.user_id = u.user_id
inner join core_actions as a on e.event_name = a.event_name
cross join {{ ref('int_reporting_bounds') }} as b
where e.event_ts >= u.signed_up_at
    and e.event_ts < b.observation_end
group by e.user_id, cast(e.event_ts as date)
