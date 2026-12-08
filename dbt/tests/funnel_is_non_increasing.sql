with steps as (
    select
        *,
        lag(users_at_step) over (partition by signup_week order by step_number) as previous_step_users
    from {{ ref('fct_activation_funnel') }}
)

select *
from steps
where users_at_step > previous_step_users
    or step_conversion < 0 or step_conversion > 1
    or overall_conversion < 0 or overall_conversion > 1
