-- Silver must already have one row per non-null ticket_id; gold preserves that grain.
select f.n as fct_rows, s.n as silver_rows, s.distinct_n as distinct_ticket_ids
from (select count(*) as n from {{ ref('fct_tickets') }}) f
cross join (select count(*) as n, count(distinct ticket_id) as distinct_n
            from {{ source('silver', 'tickets') }}) s
where f.n != s.n or s.n != s.distinct_n
