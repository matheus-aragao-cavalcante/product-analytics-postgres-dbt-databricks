with model_actions as (
    {{ core_action_events() }}
),

taxonomy_actions as (
    select event_name
    from {{ ref('seed_event_taxonomy') }}
    where is_core_action
)

select a.event_name as model_event_name, t.event_name as taxonomy_event_name
from model_actions as a
full outer join taxonomy_actions as t on a.event_name = t.event_name
where a.event_name is null or t.event_name is null
