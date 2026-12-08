select *
from {{ ref('fct_retention_cohorts') }}
where retained_users < 0 or retained_users > cohort_size or retention_rate < 0 or retention_rate > 1
