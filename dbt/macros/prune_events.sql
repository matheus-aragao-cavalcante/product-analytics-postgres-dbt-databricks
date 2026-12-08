{% macro prune_events() %}
    {% if is_incremental() %}
        -- A late event or account update can remove a previously canonical event.
        delete from {{ this }} as existing
        where not exists (
            select 1
            from {{ ref('int_events__eligible') }} as eligible
            where eligible.event_id = existing.event_id
        )
    {% endif %}
{% endmacro %}
