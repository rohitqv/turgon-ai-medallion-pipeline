with bounds as (
    select min(cast(created_at as date)) as d0, max(cast(created_at as date)) as d1
    from {{ source('silver', 'tickets') }}
), days as (
    select cast(g.ts as date) as d
    from bounds
    cross join lateral generate_series(d0, d1, interval '1 day') as g(ts)
)
select
    d as date_key,
    cast(extract(year from d) as int) as year,
    cast(extract(quarter from d) as int) as quarter,
    cast(extract(month from d) as int) as month,
    date_trunc('month', d::timestamp) as month_start,
    date_trunc('quarter', d::timestamp) as quarter_start,
    trim(to_char(d, 'FMDay')) as day_name
from days
