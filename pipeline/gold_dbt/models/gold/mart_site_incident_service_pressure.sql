-- proposed_by: gold_agent; approved_by: Rohit
with ranked as (
    select ticket_id, coalesce(incident_id, ticket_id) as incident_group,
           building, category_canonical, priority, status, created_at, resolved_at, sla_hours,
           priority_flag, status_flag, created_at_flag, resolved_at_flag, date_order_flag,
           resolution_presence_flag, sla_hours_flag, status_date_conflict,
           row_number() over (partition by ticket_id order by _bronze_row_hash) as rn
    from {{ source('silver', 'tickets') }}
    where ticket_id is not null
), tickets as (
    select ticket_id, incident_group, building, category_canonical, priority, status,
           created_at, resolved_at, sla_hours, priority_flag, status_flag, created_at_flag,
           resolved_at_flag, date_order_flag, resolution_presence_flag, sla_hours_flag,
           status_date_conflict
    from ranked
    where rn = 1
), incident_groups as (
    select incident_group, count(*) as ticket_count
    from tickets
    group by incident_group
), roots as (
    select g.ticket_count, t.ticket_id as root_ticket_id, t.building, t.category_canonical,
           case when t.priority_flag is null then nullif(lower(trim(t.priority)), '') end as priority_label,
           case when t.status_flag is null then lower(trim(t.status)) end as workflow_status,
           case when t.created_at_flag is null then t.created_at end as opened_at,
           case when t.resolved_at_flag is null and t.date_order_flag is null
                     and t.resolution_presence_flag is null then t.resolved_at end as ended_at,
           case when t.sla_hours_flag is null and t.sla_hours > 0 then t.sla_hours end as valid_sla_hours,
           t.status_date_conflict, (current_timestamp at time zone 'utc') as snapshot_at
    from incident_groups g
    left join tickets t on t.ticket_id = g.incident_group and t.incident_group = g.incident_group
), measured as (
    select {{ dim_key('building') }} as building_key,
           {{ dim_key('category_canonical') }} as category_key,
           priority_label, cast(date_trunc('month', opened_at) as date) as opened_month,
           snapshot_at, ticket_count, root_ticket_id, opened_at, valid_sla_hours, status_date_conflict,
           case
               when workflow_status in ('open', 'in progress', 'pending vendor', 'escalated') then true
               when workflow_status in ('resolved', 'closed') then false
           end as is_active,
           case when workflow_status in ('resolved', 'closed') and ended_at >= opened_at
                then extract(epoch from (ended_at - opened_at)) / 3600.0 end as resolution_hours
    from roots
), eligible as (
    select building_key, category_key, priority_label, opened_month, snapshot_at, ticket_count,
           root_ticket_id, opened_at, status_date_conflict, is_active, resolution_hours,
           case when valid_sla_hours is not null and resolution_hours is not null
                then resolution_hours <= valid_sla_hours end as sla_met,
           case when is_active and opened_at <= snapshot_at
                then extract(epoch from (snapshot_at - opened_at)) / 86400.0 end as active_age_days
    from measured
)
select encode(sha256(convert_to(concat(
           coalesce(cast(length(cast(building_key as text)) as text) || ':' || cast(building_key as text), '-:'),
           coalesce(cast(length(cast(category_key as text)) as text) || ':' || cast(category_key as text), '-:'),
           coalesce(cast(length(priority_label) as text) || ':' || priority_label, '-:'),
           coalesce(cast(length(cast(opened_month as text)) as text) || ':' || cast(opened_month as text), '-:')
       ), 'UTF8')), 'hex') as service_slice_key,
       building_key, category_key, priority_label, opened_month,
       opened_month is null as is_undated_cohort, snapshot_at,
       count(*) as incident_count,
       sum(ticket_count) as reporting_ticket_count,
       count(*) filter (where root_ticket_id is null) as missing_root_incident_count,
       count(*) filter (where status_date_conflict is not null) as status_date_conflict_incident_count,
       count(sla_met) as sla_evaluable_incident_count,
       count(*) filter (where sla_met = false) as sla_breach_incident_count,
       100.0 * count(*) filter (where sla_met = false) / nullif(count(sla_met), 0) as sla_breach_pct,
       100.0 * count(sla_met) / count(*) as sla_coverage_pct,
       percentile_disc(0.5) within group (order by resolution_hours) as median_resolution_hours,
       percentile_disc(0.9) within group (order by resolution_hours) as p90_resolution_hours,
       100.0 * count(resolution_hours) / count(*) as resolution_timing_coverage_pct,
       100.0 * count(opened_at) / count(*) as opened_date_coverage_pct,
       count(*) filter (where is_active) as active_incident_count,
       count(*) filter (where is_active is null) as unclassified_workflow_incident_count,
       100.0 * count(is_active) / count(*) as workflow_coverage_pct,
       count(*) filter (where active_age_days >= 30) as active_at_least_30_days_count,
       100.0 * count(active_age_days) / nullif(count(*) filter (where is_active), 0) as active_age_coverage_pct
from eligible
group by building_key, category_key, priority_label, opened_month, snapshot_at
