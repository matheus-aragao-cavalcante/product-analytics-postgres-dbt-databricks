with bridge as (
    select
        *,
        lag(ending_mrr) over (partition by plan_id order by month_start) as previous_ending_mrr
    from {{ ref('fct_mrr_monthly') }}
)

select *
from bridge
where starting_mrr + new_mrr + expansion_mrr - contraction_mrr - churned_mrr + reactivation_mrr <> ending_mrr
    or starting_mrr <> coalesce(previous_ending_mrr, 0)
    or least(starting_mrr, new_mrr, expansion_mrr, contraction_mrr, churned_mrr, reactivation_mrr, ending_mrr) < 0
