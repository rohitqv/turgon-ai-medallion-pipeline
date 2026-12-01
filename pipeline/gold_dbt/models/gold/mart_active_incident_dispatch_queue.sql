-- proposed_by: gold_agent; approved_by: Rohit (via Claude)
with active_roots as (
    select incident_id, building_key, category_key,
           case when priority_flag is null then priority end as priority,
           case when created_at_flag is null
                     and created_at > cast('-infinity' as timestamp without time zone)
                     and created_at < cast('infinity' as timestamp without time zone)
                then created_at end as opened_at,
           case when sla_hours_flag is null and sla_hours > 0 then sla_hours end as target_hours,
           (resolved_at is not null or resolved_at_flag is not null
            or date_order_flag is not null or resolution_presence_flag is not null
            or status_date_conflict is not null) as needs_workflow_date_review,
           localtimestamp as snapshot_at
    from {{ ref('fct_tickets') }}
    where ticket_id = incident_id
      and status_flag is null
      and lower(trim(status)) in ('open', 'in progress', 'pending vendor', 'escalated')
), aged as (
    select incident_id, building_key, category_key, priority, opened_at,
           target_hours, needs_workflow_date_review, snapshot_at,
           case when opened_at <= snapshot_at
                then extract(epoch from (snapshot_at - opened_at)) / 3600.0 end as age_hours
    from active_roots
), screened as (
    select incident_id, building_key, category_key, priority, opened_at,
           target_hours, needs_workflow_date_review, snapshot_at, age_hours,
           case when not needs_workflow_date_review
                then target_hours - age_hours end as hours_until_target
    from aged
)
select incident_id, building_key, category_key, priority, opened_at, snapshot_at,
       target_hours, age_hours, hours_until_target, needs_workflow_date_review,
       case when needs_workflow_date_review then 'check_workflow_dates'
            when age_hours is null then 'check_opened_at'
            when target_hours is null then 'check_target'
            when hours_until_target <= 0 then 'at_or_past_target'
            else 'before_target' end as dispatch_state,
       count(*) over (partition by building_key) as building_queue_count,
       100.0 * count(age_hours) over (partition by building_key)
           / count(*) over (partition by building_key) as building_age_coverage_pct,
       100.0 * count(target_hours) over (partition by building_key)
           / count(*) over (partition by building_key) as building_target_coverage_pct,
       100.0 * count(hours_until_target) over (partition by building_key)
           / count(*) over (partition by building_key) as building_dispatch_clock_coverage_pct
from screened
