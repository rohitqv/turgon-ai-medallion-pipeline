select distinct
    {{ dim_key('category_canonical') }} as category_key,
    coalesce(category_canonical, 'Unknown') as category
from {{ source('silver', 'tickets') }}
union
select {{ dim_key("cast(null as string)") }}, 'Unknown'
