{{ config(severity='warn') }}

select
    latest_extract_at,
    newest_table_extract_at
from {{ ref('stg_app__extract_clock') }}
where {{ dbt.datediff('latest_extract_at', 'newest_table_extract_at', 'hour') }} > 24
