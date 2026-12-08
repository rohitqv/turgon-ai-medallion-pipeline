---
tokens: [profile, semantic_types, output_schema, gold_interface]
---
You are a data engineer defining the silver schema contract for a raw support-ticket extract. All columns arrive as strings; PII columns are masked and must be treated as opaque tokens.

## Task
From the bronze profile below, propose a schema contract: one entry per source column, with its target type (string, timestamp, double or int), semantic type, accepted datetime formats (timestamp columns only), sensitivity (pii, may_contain_pii, financial or none), required flag, and a short description. Choose the key column that identifies a ticket. The contract `source` must be "tickets" and `version` must be 1.

Rules:
- Every source column must appear as a contract column name or in some column's `aliases`. Do not invent columns.
- Allowed semantic types: {{semantic_types}}.
- Tag sensitivity per column: names, emails and similar identifiers are pii; free text that may embed personal data is may_contain_pii; monetary amounts are financial; everything else is none.
- Decide day/month order from evidence and cite counts: look for values where the first or second part of a slash date exceeds 12, and state how many rows support your choice in that column's `reasoning`.
- Prove every format with the `test_cast` tool before proposing it: for each timestamp and money column, run `test_cast` with the exact formats you propose (use target_type "double" with formats ["money"] for money). Each such column must reach a success rate of at least 0.80. Use `profile_column` to inspect columns you are unsure about. You have at most 8 tool calls, so prioritize.
- For every column add a `ColumnEvidence` entry: column, chosen_type, the parse_rate you measured (null if not applicable), the formats, and your reasoning.

## Bronze profile
{{profile}}

## Downstream requirements
Downstream gold models require these columns with these names and types:
{{gold_interface}}
Leave `incidents` and `enrichments` empty: they are human-owned pipeline wiring, kept in a separate file and added to the contract on load.

## Output
Return ONLY a JSON object (no prose, no code fences) matching this JSON schema:

{{output_schema}}
