{% set steps = [
    ('signed_up', 'true'),
    ('onboarding_completed', 'onboarding_completed_at is not null'),
    ('first_workout', 'first_workout_at >= onboarding_completed_at'),
    ('activated', 'activated_at >= first_workout_at'),
    ('trial_started', 'trial_started_at >= activated_at'),
    ('paid', 'first_trial_paid_at >= trial_started_at')
] %}

with steps as (
    {% for step, condition in steps %}
        select
            signup_week,
            {{ loop.index }} as step_number,
            '{{ step }}' as step,
            sum(case when {{ steps[:loop.index] | map(attribute=1) | join(' and ') }} then 1 else 0 end)
                as users_at_step
        from {{ ref('fct_user_milestones') }}
        group by signup_week
        {% if not loop.last %} union all {% endif %}
    {% endfor %}
),

denominators as (
    select
        *,
        lag(users_at_step) over (partition by signup_week order by step_number) as previous_step_users,
        first_value(users_at_step) over (partition by signup_week order by step_number) as signup_users
    from steps
)

select
    signup_week,
    step_number,
    step,
    users_at_step,
    {{ ratio('users_at_step', 'coalesce(previous_step_users, signup_users)') }} as step_conversion,
    {{ ratio('users_at_step', 'signup_users') }} as overall_conversion
from denominators
