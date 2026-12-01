-- proposed_by: gold_agent; approved_by: Rohit (via Claude)
with classified as (
    select ticket_id, building_key, category_key,
           case when created_at_flag is null
                     and created_at > cast('-infinity' as timestamp without time zone)
                     and created_at < cast('infinity' as timestamp without time zone)
                then cast(date_trunc('month', created_at) as date) end as opened_month,
           case when cost_flag is not null then 'flagged_cost'
                when cost is null then 'missing_cost'
                when cost >= 0 and cost < 'Infinity'::double precision then 'usable_cost'
                else 'invalid_cost' end as cost_review_reason
    from {{ ref('fct_tickets') }}
), contextualized as (
    select ticket_id, building_key, category_key, opened_month, cost_review_reason,
           count(*) over (partition by building_key, category_key, opened_month) as cohort_ticket_count,
           count(*) filter (where cost_review_reason <> 'usable_cost')
               over (partition by building_key, category_key, opened_month) as cohort_cost_exception_count,
           100.0 * count(*) filter (where cost_review_reason = 'usable_cost')
               over (partition by building_key, category_key, opened_month)
               / count(*) over (partition by building_key, category_key, opened_month) as cohort_cost_coverage_pct,
           100.0 * count(opened_month) over (partition by building_key, category_key)
               / count(*) over (partition by building_key, category_key) as site_category_opened_date_coverage_pct
    from classified
)
select ticket_id, building_key, category_key, opened_month, cost_review_reason,
       cohort_ticket_count, cohort_cost_exception_count, cohort_cost_coverage_pct,
       site_category_opened_date_coverage_pct
from contextualized
where cost_review_reason <> 'usable_cost'
