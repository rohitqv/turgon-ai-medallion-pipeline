-- proposed_by: gold_agent; approved_by: Rohit
with ranked as (
    select ticket_id, incident_id, building, category_canonical, created_at, created_at_flag,
           cost, cost_flag,
           row_number() over (partition by ticket_id order by _bronze_row_hash) as rn
    from {{ source('silver', 'tickets') }}
    where ticket_id is not null
), measured as (
    select {{ dim_key('building') }} as building_key,
           {{ dim_key('category_canonical') }} as category_key,
           case when created_at_flag is null then created_at end as opened_at,
           ticket_id = coalesce(incident_id, ticket_id) as is_incident_root,
           case when cost_flag is null and cost >= 0 and cost <> 'NaN'::double precision
                     and cost < 'Infinity'::double precision then cost end as valid_cost,
           cost_flag is null and cost is null as is_unflagged_missing_cost
    from ranked
    where rn = 1
), annual as (
    select building_key, category_key, cast(extract(year from opened_at) as int) as opened_year,
           count(*) as ticket_count,
           count(opened_at) as dated_ticket_count,
           count(*) filter (where is_incident_root) as incident_root_count,
           count(distinct case when is_incident_root then date_trunc('month', opened_at) end) as root_opened_month_count,
           sum(valid_cost) as known_ticket_cost,
           count(valid_cost) as known_cost_ticket_count,
           count(*) filter (where is_unflagged_missing_cost) as unflagged_missing_cost_ticket_count
    from measured
    group by building_key, category_key, cast(extract(year from opened_at) as int)
)
select encode(sha256(convert_to(concat(
           coalesce(cast(length(cast(building_key as text)) as text) || ':' || cast(building_key as text), '-:'),
           coalesce(cast(length(cast(category_key as text)) as text) || ':' || cast(category_key as text), '-:'),
           coalesce(cast(length(cast(opened_year as text)) as text) || ':' || cast(opened_year as text), '-:')
       ), 'UTF8')), 'hex') as capital_slice_key,
       building_key, category_key, opened_year, opened_year is null as is_undated_bucket,
       ticket_count, incident_root_count,
       case when opened_year is not null then root_opened_month_count end as months_with_incident_starts,
       known_ticket_cost, known_cost_ticket_count,
       ticket_count - known_cost_ticket_count as unknown_cost_ticket_count,
       unflagged_missing_cost_ticket_count,
       ticket_count - known_cost_ticket_count - unflagged_missing_cost_ticket_count as flagged_or_invalid_cost_ticket_count,
       100.0 * known_cost_ticket_count / nullif(ticket_count, 0) as cost_coverage_pct,
       100.0 * sum(dated_ticket_count) over (partition by building_key, category_key)
           / sum(ticket_count) over (partition by building_key, category_key) as site_category_opened_date_coverage_pct
from annual
