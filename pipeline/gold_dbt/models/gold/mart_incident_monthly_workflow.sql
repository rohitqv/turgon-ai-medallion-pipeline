-- proposed_by: gold_agent; approved_by: Rohit (via Claude)
with roots as (
    select i.building_key, i.category_key, t.ticket_id as root_ticket_id,
           case when t.status_flag is null then lower(trim(t.status)) end as workflow_status,
           case when t.created_at_flag is null
                     and t.created_at > timestamp '-infinity'
                     and t.created_at < timestamp 'infinity'
                then t.created_at end as opened_at,
           case when t.resolved_at_flag is null and t.date_order_flag is null
                     and t.resolution_presence_flag is null and t.status_date_conflict is null
                     and t.resolved_at > timestamp '-infinity'
                     and t.resolved_at < timestamp 'infinity'
                then t.resolved_at end as ended_at
    from {{ ref('fct_incidents') }} i
    left join {{ ref('fct_tickets') }} t
      on t.ticket_id = i.incident_id and t.incident_id = i.incident_id
), screened as (
    select building_key, category_key, root_ticket_id, opened_at, ended_at,
           case when workflow_status in ('resolved', 'closed') then true
                when workflow_status in ('open', 'in progress', 'pending vendor', 'escalated') then false
           end as is_terminal
    from roots
), activity as (
    select building_key, category_key, cast(date_trunc('month', opened_at) as date) as activity_month,
           true as is_opening, root_ticket_id is null as missing_root, is_terminal is not null as workflow_known
    from screened
    union all
    select building_key, category_key,
           cast(date_trunc('month', case when ended_at >= opened_at then ended_at end) as date) as activity_month,
           false as is_opening, false as missing_root, true as workflow_known
    from screened
    where is_terminal
), monthly as (
    select building_key, category_key, activity_month,
           count(*) filter (where is_opening) as opening_count,
           count(*) filter (where not is_opening) as terminal_count,
           count(*) filter (where is_opening and missing_root) as missing_root_incident_count,
           count(*) filter (where is_opening and workflow_known) as classified_opening_count
    from activity
    group by building_key, category_key, activity_month
)
select md5(concat(
           coalesce(cast(length(cast(building_key as text)) as text) || ':' || cast(building_key as text), '-:'),
           coalesce(cast(length(cast(category_key as text)) as text) || ':' || cast(category_key as text), '-:'),
           coalesce(to_char(activity_month, 'YYYY-MM-DD AD'), '-')
       )) as workflow_slice_key,
       building_key, category_key, activity_month, activity_month is null as is_undated_bucket,
       opening_count, terminal_count, missing_root_incident_count,
       case when activity_month is not null then opening_count - terminal_count end as dated_net_inflow_count,
       100.0 * sum(case when activity_month is not null then opening_count else 0 end)
           over (partition by building_key, category_key)
           / nullif(sum(opening_count) over (partition by building_key, category_key), 0) as opening_date_coverage_pct,
       100.0 * sum(case when activity_month is not null then terminal_count else 0 end)
           over (partition by building_key, category_key)
           / nullif(sum(terminal_count) over (partition by building_key, category_key), 0) as completion_date_coverage_pct,
       100.0 * sum(classified_opening_count) over (partition by building_key, category_key)
           / nullif(sum(opening_count) over (partition by building_key, category_key), 0) as workflow_coverage_pct
from monthly
