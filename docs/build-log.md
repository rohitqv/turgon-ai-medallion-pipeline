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


### 2026-11-29 - Faster test runs (Task 22a)
Full suite (`docker compose run --rm app pytest tests -q`): 496 passed in 1036 s wall (17m15s) -> 498 passed in 372 s wall (6m10s; +2 tests for `get_spark(extra_conf)`).
Cause: `tests/test_tools.py` had a function-scoped `view` fixture that rewrote a Delta table and ran `masked_bronze` (one Spark job per distinct PII value, 120) before each of ~45 tests, ~28 s each (~13 min). Now the table and masked frame are module-scoped and each test only re-registers the temp view. Other changes: test-only Spark conf (shuffle/parallelism 1, AQE off, Delta snapshotPartitions=1, stats off) via `get_spark(extra_conf=...)`; `make dev-up` / `test-file f=...` / `dev-down` for a long-lived container (compose profile `dev`).
Slowest remaining: test_run_pipeline.py (end-to-end, ~35 s each), test_trace.py setup 21 s, test_profiler.py 14 s.
