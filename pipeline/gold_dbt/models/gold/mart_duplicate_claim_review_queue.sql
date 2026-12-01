-- proposed_by: gold_agent; approved_by: Rohit (via Claude)
with claims as (
    select c.ticket_id, c.building_key, c.category_key, t.ticket_id as matched_ticket_id,
           case when c.created_at_flag is null
                     and c.created_at > timestamp '-infinity'
                     and c.created_at < timestamp 'infinity'
                then c.created_at end as claimant_opened_at,
           case when t.created_at_flag is null
                     and t.created_at > timestamp '-infinity'
                     and t.created_at < timestamp 'infinity'
                then t.created_at end as target_opened_at,
           c.incident_id as claimant_incident_id, t.incident_id as target_incident_id
    from {{ ref('fct_tickets') }} c
    left join {{ ref('fct_tickets') }} t on t.ticket_id = c.claimed_duplicate_of
    where c.claimed_duplicate_of is not null
), classified as (
    select ticket_id, building_key, category_key, matched_ticket_id,
           claimant_opened_at is not null and target_opened_at is not null as has_comparable_opening_dates,
           case when matched_ticket_id is null then 'target_not_found'
                when matched_ticket_id = ticket_id then 'self_reference'
                when target_opened_at > claimant_opened_at then 'target_opened_later'
                when claimant_opened_at is null or target_opened_at is null then 'check_opening_dates'
                when claimant_incident_id = target_incident_id then 'already_linked'
                else 'separate_incidents_review'
           end as claim_review_state
    from claims
)
select ticket_id, building_key, category_key, matched_ticket_id, has_comparable_opening_dates,
       claim_review_state,
       count(*) over (partition by building_key) as site_claim_count,
       100.0 * count(matched_ticket_id) over (partition by building_key)
           / count(*) over (partition by building_key) as site_target_match_coverage_pct,
       100.0 * count(*) filter (where has_comparable_opening_dates) over (partition by building_key)
           / count(*) over (partition by building_key) as site_claim_date_coverage_pct
from classified
