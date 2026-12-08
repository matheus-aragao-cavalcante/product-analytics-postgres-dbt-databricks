{% macro core_action_events() %}
    {# The taxonomy test keeps this list in sync with the governed seed. #}
    {% set event_names = [
        'app_opened',
        'onboarding_started',
        'onboarding_completed',
        'goal_set',
        'workout_started',
        'workout_completed',
        'paywall_viewed',
        'friend_invited',
        'notification_opened'
    ] %}
    {% for event_name in event_names %}
        select '{{ event_name }}' as event_name
        {% if not loop.last %} union all {% endif %}
    {% endfor %}
{% endmacro %}
