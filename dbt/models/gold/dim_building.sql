select distinct
    {{ dim_key('building') }} as building_key,
    coalesce(building, 'Unknown') as building
from {{ source('silver', 'tickets') }}
union
select {{ dim_key("cast(null as string)") }}, 'Unknown'
