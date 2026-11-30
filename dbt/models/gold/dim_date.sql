with bounds as (
    select min(to_date(created_at)) as d0, max(to_date(created_at)) as d1
    from {{ source('silver', 'tickets') }}
)
select
    d as date_key,
    year(d) as year,
    quarter(d) as quarter,
    month(d) as month,
    date_trunc('month', d) as month_start,
    date_trunc('quarter', d) as quarter_start,
    date_format(d, 'EEEE') as day_name
from bounds
lateral view explode(sequence(d0, d1, interval 1 day)) x as d
