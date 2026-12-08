{% macro ratio(numerator, denominator) -%}
    cast({{ numerator }} as double) / nullif({{ denominator }}, 0)
{%- endmacro %}

{% macro retention_week(signup_date, activity_date) -%}
    cast(floor({{ dbt.datediff(signup_date, activity_date, 'day') }} / 7.0) as int)
{%- endmacro %}
