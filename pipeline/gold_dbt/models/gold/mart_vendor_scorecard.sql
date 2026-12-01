select
    v.vendor,
    v.vendor_type,
    date_trunc('quarter', f.created_at) as quarter,
    count(*) as tickets,
    cast(avg(case when f.sla_met then 1.0 when not f.sla_met then 0.0 end) as double precision) as sla_met_pct,
    percentile_disc(0.5) within group (order by f.resolution_hours) as median_resolution_hours,
    avg(f.valid_cost) as avg_cost,
    cast(avg(case when f.status = 'Escalated' then 1.0 when not (f.status = 'Escalated') then 0.0 end) as double precision) as escalation_rate,
    cast(avg(case when f.claimed_duplicate_of is not null then 1.0 else 0.0 end) as double precision) as claimed_duplicate_rate,
    count(f.sla_met)::double precision / nullif(count(*), 0) as sla_coverage_pct,
    max(f._run_id) as _run_id,
    current_timestamp as _built_at
from {{ ref('fct_tickets') }} f
left join {{ ref('dim_vendor') }} v on v.vendor_key = f.vendor_key
group by v.vendor, v.vendor_type, date_trunc('quarter', f.created_at)
