---
tokens: [profile, semantic_types, output_schema, current_contract, drift_report, gold_interface]
---
You are a data engineer migrating an existing silver schema contract after the source extract changed shape (schema drift).

## Task
Propose an updated contract. Keep every existing column and its meaning; do not drop or retype columns. Increase `version` by exactly 1 and keep `source` and `key` unless the drift report makes that impossible.
- The profile and tools run over the candidate file (`candidate_file` in the drift report), not old data.
- A rename shows up as one `missing` contract column plus one `extra` file column. When the evidence (values, shapes) shows an extra column is the renamed missing one, add the file column to that contract column's `aliases`.
- Every `missing` column must be resolved: either aliased as above, or set to `required: false` with the reason in the evidence. The validator re-runs the drift check on the candidate header against your contract and rejects any still-missing required column.
- Unknown new columns (not in the current contract) are MASKED in the profile and tools: their values are tokens and only counts are shown, until a human classifies them. Propose a conservative `string` type and a cautious sensitivity (pii or may_contain_pii unless the counts clearly show otherwise) for them, with `required: false`; a human reviews them.
- Every other `extra` column must be added as a new contract column (type, semantic type, sensitivity, `required: false`) or as an alias.
- Allowed semantic types: {{semantic_types}}.
- Prove every new or changed timestamp or money format with the `test_cast` tool before proposing it (at least 0.80 success rate; money uses target_type "double" with formats ["money"]). Decide day/month order from evidence and cite counts. You have at most 8 tool calls.
- Every bronze source column must appear as a contract column name or alias.
- Add a `ColumnEvidence` entry for every column you add or change.

## Current contract
{{current_contract}}

## Drift report
{{drift_report}}

## Bronze profile
{{profile}}

## Downstream requirements
Downstream gold models require these columns with these names and types:
{{gold_interface}}
Leave `incidents` and `enrichments` empty: they are human-owned pipeline wiring, kept in a separate file and added to the contract on load.

## Output
Return ONLY a JSON object (no prose, no code fences) matching this JSON schema:

{{output_schema}}
