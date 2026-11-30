# Domain context for the gold design agent

Facilities maintenance tickets for a multi-building portfolio: plumbing, electrical, HVAC, pest, cleaning and similar work, raised by occupants and fixed by internal staff or external vendors.

## Users

### Ops manager
Runs day-to-day maintenance. Asks: which categories, buildings and priorities breach their SLA, how long resolution takes (median and p90), and where open backlog is building up. Works at incident grain: one burst pipe is one incident, however many people reported it.

### Vendor management
Owns vendor contracts. Asks: per vendor and quarter, the volume handled, % of SLA met, median resolution time, average cost, escalation rate and the rate of tickets closed as "duplicate". Uses this to renew, renegotiate or replace vendors.

### Finance
Owns the maintenance budget. Asks: where money goes by building, category and month, which sites cost the most, and how much spend is unknown because cost was missing or a sentinel value. Works at ticket grain, because a duplicate was still triaged.

## Decisions
- Where to add staff or change a vendor, based on SLA breaches by category × building × priority.
- Which vendor contracts to renew or renegotiate, based on the quarterly scorecard.
- Which buildings need capital work instead of repeated repairs: recurring categories and high cost per site.
- Whether reported numbers can be trusted: always show coverage (% of rows with a valid SLA, cost or dates) next to each metric.

## Data caveats the models must respect
- SLA is met only when status is Resolved/Closed, the dates are in order and `sla_hours` is real. Otherwise it is NULL and counts against coverage, never as a breach.
- About a third of tickets resolve "before" they were created. Those are flagged and excluded from timing metrics.
- "Duplicate of ticket #N" notes are unproven claims. Report them as a claimed-duplicate rate; never drop the tickets.
- `submitted_by` is personal data and never belongs in gold.
- Distributions look synthetic (SLA does not track priority; vendors spread evenly across categories), so prefer metrics that stay meaningful on real data over insights tuned to this file.
