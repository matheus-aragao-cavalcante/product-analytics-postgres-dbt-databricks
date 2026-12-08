{% macro stage_landing() %}
    {{ return(adapter.dispatch('stage_landing', 'product_analytics')()) }}
{% endmacro %}

{% macro duckdb__stage_landing() %}
    {% set landing_dir = env_var('LANDING_DIR', '../data/landing') | replace('\\', '/') | replace("'", "''") %}
    {% set raw_schema = adapter.quote(target.schema ~ '_raw') %}
    {% do run_query('create schema if not exists ' ~ raw_schema) %}
    {% for table in ['plans', 'users', 'sessions', 'workouts', 'subscriptions', 'payments', 'events'] %}
        {% set sql %}
            create or replace view {{ raw_schema }}.{{ adapter.quote(table) }} as
            select * from read_parquet('{{ landing_dir }}/app/{{ table }}/*.parquet', union_by_name = true)
        {% endset %}
        {% do run_query(sql) %}
    {% endfor %}
{% endmacro %}

{% macro databricks__stage_landing() %}
    {% set raw_schema = target.schema ~ '_raw' %}
    {% set volume = '/Volumes/' ~ target.catalog ~ '/' ~ raw_schema ~ '/landing/app' %}
    {% for table in ['plans', 'users', 'sessions', 'workouts', 'subscriptions', 'payments', 'events'] %}
        {% set relation = adapter.quote(target.catalog) ~ '.' ~ adapter.quote(raw_schema) ~ '.' ~ adapter.quote(table) %}
        {% do run_query("create table if not exists " ~ relation ~ " tblproperties ('delta.feature.timestampNtz' = 'supported')") %}
        {% set sql %}
            copy into {{ relation }}
            from '{{ (volume ~ '/' ~ table) | replace("'", "''") }}'
            fileformat = parquet
            format_options ('mergeSchema' = 'true')
            copy_options ('mergeSchema' = 'true')
        {% endset %}
        {% do run_query(sql) %}
    {% endfor %}
{% endmacro %}
