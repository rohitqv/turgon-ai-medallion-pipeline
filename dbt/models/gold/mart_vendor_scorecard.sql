select
    v.vendor,
    v.vendor_type,
    date_trunc('quarter', f.created_at) as quarter,
    count(*) as tickets,
    avg(cast(f.sla_met as double)) as sla_met_pct,
    percentile_approx(f.resolution_hours, 0.5) as median_resolution_hours,
    avg(f.cost) as avg_cost,
    avg(cast(f.status = 'Escalated' as double)) as escalation_rate,
    avg(cast(f.claimed_duplicate_of is not null as double)) as claimed_duplicate_rate,
    count(f.sla_met) / count(*) as sla_coverage_pct,
    max(f._run_id) as _run_id,
    current_timestamp() as _built_at
from {{ ref('fct_tickets') }} f
left join {{ ref('dim_vendor') }} v on v.vendor_key = f.vendor_key
group by v.vendor, v.vendor_type, date_trunc('quarter', f.created_at)
