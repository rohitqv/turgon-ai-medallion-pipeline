-- Returns a row when fct_tickets does not have exactly one row per silver ticket_id.
select f.n as fct_rows, s.n as silver_rows
from (select count(*) as n from {{ ref('fct_tickets') }}) f
cross join (select count(distinct ticket_id) as n from {{ source('silver', 'tickets') }}) s
where f.n != s.n
