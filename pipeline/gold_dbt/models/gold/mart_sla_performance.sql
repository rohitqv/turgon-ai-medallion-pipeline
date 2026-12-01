select
    c.category,
    f.priority,
    date_trunc('month', f.created_at) as month,
    count(*) as incidents,
    cast(avg(case when f.sla_met then 1.0 when not f.sla_met then 0.0 end) as double precision) as sla_met_pct,
    percentile_disc(0.5) within group (order by f.resolution_hours) as median_resolution_hours,
    percentile_disc(0.9) within group (order by f.resolution_hours) as p90_resolution_hours,
    count(f.sla_met)::double precision / nullif(count(*), 0) as sla_coverage_pct,
    max(f._run_id) as _run_id,
    current_timestamp as _built_at
from {{ ref('fct_incidents') }} f
left join {{ ref('dim_category') }} c on c.category_key = f.category_key
group by c.category, f.priority, date_trunc('month', f.created_at)
