with v as (
    select distinct assigned_to from {{ source('silver', 'tickets') }}
)
select
    {{ dim_key('v.assigned_to', 'Unassigned') }} as vendor_key,
    coalesce(v.assigned_to, 'Unassigned') as vendor,
    coalesce(t.vendor_type, 'unknown') as vendor_type
from v
left join {{ ref('vendor_type') }} t on lower(trim(t.vendor)) = lower(trim(v.assigned_to))
union
select {{ dim_key("cast(null as string)", 'Unassigned') }}, 'Unassigned', 'unknown'
