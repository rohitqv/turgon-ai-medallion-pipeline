with ranked as (
    select
        *,
        row_number() over (partition by ticket_id order by _bronze_row_hash) as rn
    from {{ source('silver', 'tickets') }}
),
t as (select * from ranked where rn = 1),
m as (
    select
        *,
        case
            when status in ('Resolved', 'Closed')
                 and status_flag is null
                 and date_order_flag is null
                 and created_at_flag is null
                 and resolved_at_flag is null
                 and resolution_presence_flag is null
                 and created_at > timestamp '-infinity'
                 and created_at < timestamp 'infinity'
                 and resolved_at >= created_at
                 and resolved_at < timestamp 'infinity'
            then cast(extract(epoch from (resolved_at - created_at)) as double precision) / 3600
        end as resolution_hours
    from t
)
select
    ticket_id,
    coalesce(incident_id, ticket_id) as incident_id,
    {{ dim_key('building') }} as building_key,
    {{ dim_key('category_canonical') }} as category_key,
    {{ dim_key('assigned_to', 'Unassigned') }} as vendor_key,
    cast(created_at as date) as created_date,
    created_at,
    resolved_at,
    priority,
    status,
    cost,
    case when cost_flag is null and cost >= 0
                   and cost < 'Infinity'::double precision then cost end as valid_cost,
    sla_hours,
    resolution_hours,
    case
        when resolution_hours is not null and sla_hours_flag is null
             and sla_hours >= 0 and sla_hours < 'Infinity'::double precision
        then resolution_hours <= sla_hours
    end as sla_met,
    {% for c in flag_columns(source('silver', 'tickets')) %}{{ c }},
    {% endfor %}status_date_conflict,
    notes_status_conflict,
    notes_implied_status,
    inferred_category,
    urgency_signal,
    enrichment_status,
    duplicate_claim_tier,
    claimed_duplicate_of,
    _run_id
from m
