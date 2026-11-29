select
    c.category,
    f.priority,
    date_trunc('month', f.created_at) as month,
    count(*) as incidents,
    avg(cast(f.sla_met as double)) as sla_met_pct,
    percentile_approx(f.resolution_hours, 0.5) as median_resolution_hours,
    percentile_approx(f.resolution_hours, 0.9) as p90_resolution_hours,
    count(f.sla_met) / count(*) as sla_coverage_pct,
    max(f._run_id) as _run_id,
    current_timestamp() as _built_at
from {{ ref('fct_incidents') }} f
left join {{ ref('dim_category') }} c on c.category_key = f.category_key
group by c.category, f.priority, date_trunc('month', f.created_at)
