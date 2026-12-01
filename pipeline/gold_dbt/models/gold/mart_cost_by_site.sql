select
    b.building,
    c.category,
    date_trunc('month', f.created_at) as month,
    sum(f.valid_cost) as total_cost,
    avg(f.valid_cost) as avg_cost,
    count(f.valid_cost)::double precision / nullif(count(*), 0) as cost_coverage_pct,
    max(f._run_id) as _run_id,
    current_timestamp as _built_at
from {{ ref('fct_tickets') }} f
left join {{ ref('dim_building') }} b on b.building_key = f.building_key
left join {{ ref('dim_category') }} c on c.category_key = f.category_key
group by b.building, c.category, date_trunc('month', f.created_at)
