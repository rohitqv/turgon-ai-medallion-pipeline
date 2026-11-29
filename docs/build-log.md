# Build log

Short dated entries kept by the author: time spent, counts, surprises. `meta.llm_calls` captures tokens/cost/latency automatically.

## Per-agent measurements

| Agent | Record | Expected "saved X" (hypothesis) | Expected "trouble because Y" (hypothesis) | Measured |
|---|---|---|---|---|
| Schema | Manual contract time vs agent run + review time; parse rate of agent formats vs manual; drift proposal accepted unchanged? | Parse-format discovery; drift migrations | Initial typing of 13 obvious columns — setup cost > saving on one file | |
| DQ | Issues found manual vs agent (overlap / agent-only / manual-only); rules accepted / edited / rejected; review time; $ | Coverage incl. cross-column, cross-row, defensive rules; ready-made `why` | Over-proposing; policy calls still human; validation retries | |
| Classification | Accuracy vs hand labels; auto-approved vs queued split; consistency over 3 runs; total $; queue review time | 115 categories + ~4,600 descriptions a human wouldn't map; tiny cost via dedup + cache | Eval labelling time; inconsistent answers on ambiguous taxonomy edges | |
| Gold | dbt lines kept vs rewritten; override log (which definitions, why) | Dims, joins, test scaffolding, docs | Metric definitions/grain overridden; modest saving for a known domain | |

**Cross-cutting costs to record**: framework setup time, prompt iteration time, reviewer false-positive count, and whether output quality tracked profiler context more than model choice.

## Entries

