{{ config(
    materialized='incremental',
    incremental_strategy='merge' if target.type == 'databricks' else 'delete+insert',
    unique_key='event_id',
    post_hook="{{ prune_events() }}"
) }}

-- The incremental filter updates changed versions or session links and accepts late IDs.
-- The post-hook removes events that no longer qualify after deduplication or account changes.
select
    e.event_id,
    e.user_id,
    e.session_id,
    e.event_name,
    e.event_ts,
    e.workout_type,
    e.paywall_variant,
    e.source_screen,
    e.plan_id,
    e.properties_json,
    e.created_at,
    e._extracted_at,
    e._batch_id
from {{ ref('int_events__eligible') }} as e
{% if is_incremental() %}
    where not exists (
        select 1
        from {{ this }} as existing
        where existing.event_id = e.event_id
            and existing._extracted_at = e._extracted_at
            and existing._batch_id = e._batch_id
            and coalesce(existing.session_id, '') = coalesce(e.session_id, '')
    )
{% endif %}
