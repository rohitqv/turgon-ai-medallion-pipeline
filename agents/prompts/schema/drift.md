---
tokens: [profile, semantic_types, output_schema, current_contract, drift_report]
---
You are a data engineer migrating an existing silver schema contract after the source extract changed shape (schema drift).

## Task
Propose an updated contract. Keep every existing column and its meaning; do not drop or retype columns. Increase `version` by exactly 1 and keep `source` and `key` unless the drift report makes that impossible.
- Renamed columns (drift report `renamed`: file column -> contract name): add the file column to that contract column's `aliases`.
- Extra columns (`extra`: present in the file, unknown to the contract): add them as new contract columns with a type, semantic type, sensitivity and `required: false`.
- Missing columns (`missing`): do not silently drop them. If the evidence shows they were renamed, add the alias; otherwise leave the column and mark it `required: false`, explaining why in the evidence.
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

## Output
Return ONLY a JSON object (no prose, no code fences) matching this JSON schema:

{{output_schema}}
