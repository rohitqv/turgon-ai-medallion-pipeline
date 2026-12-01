select
    incident_id,
    max(case when ticket_id = incident_id then building_key end) as building_key,
    max(case when ticket_id = incident_id then category_key end) as category_key,
    max(case when ticket_id = incident_id then vendor_key end) as vendor_key,
    max(case when ticket_id = incident_id then created_date end) as created_date,
    max(case when ticket_id = incident_id then created_at end) as created_at,
    max(case when ticket_id = incident_id then resolved_at end) as resolved_at,
    max(case when ticket_id = incident_id then priority end) as priority,
    max(case when ticket_id = incident_id then status end) as status,
    max(case when ticket_id = incident_id then sla_hours end) as sla_hours,
    max(case when ticket_id = incident_id then resolution_hours end) as resolution_hours,
    bool_or(case when ticket_id = incident_id then sla_met end) as sla_met,
    count(*) as ticket_count,
    sum(valid_cost) as total_cost,
    max(_run_id) as _run_id
from {{ ref('fct_tickets') }}
group by incident_id
