# Silver → Gold Interface Contract Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Gold declares the silver columns it consumes. Schema/dq agent proposals, the pipeline preflight and CI are all checked against that declaration. Human-owned pipeline wiring (`enrichments`, `incidents`) survives schema re-proposals.

**Architecture:** The single source of truth is `dbt/models/sources.yml`: columns on `silver.tickets`, each with `data_type` and `meta.provided_by`. A pure module `pipeline/silver/interface.py` loads the declaration and statically computes the columns a contract plus rule set produces. It reports missing or mistyped columns, limited to the providers a caller owns. The schema agent checks `contract` columns, the dq agent checks everything, and `run_pipeline` checks everything before Spark starts.

**Tech Stack:** Python 3.11, pydantic v2, PyYAML, PySpark/Delta, dbt-spark, pytest (run in Docker: `make test-file f=...`).

**Spec:** The design agreed in the session on 2026-11-30 is restated under "Design" below. There is no separate spec file.

## Design

- **Problem.** The gold dbt models read 22 columns from `silver.tickets`, but nothing declares them. Agents propose silver freely. The approved agent config lacks `enrichments`, `incidents` and the rule-produced columns gold needs, so classify description/notes fails and `make run` would fail at gold. Schema promotion also overwrites the whole contract, which drops any hand-added wiring.
- **Consumer-driven contract.** Gold (the consumer) declares what it needs. The upstream side (schema/dq proposals, committed config) is checked at proposal time, at pipeline preflight and in CI.
- **Ownership by provider.** Each required column names who provides it:
  - `contract`: a schema-contract column; the schema agent is responsible, and `data_type` is checked.
  - `rules`: written by a DQ rule (`output_column`, `flag_column`, `<col>_flag`); the dq agent is responsible.
  - `enrichment`: an enrichment seed output, or `enrichment_status`; human-owned wiring.
  - `incidents`: `incidents.output_column`; human-owned wiring.
  - `engine`: lineage the silver engine always adds.
- **Human-owned wiring.** `enrichments` and `incidents` in `config/silver_schema.yml` are edited by humans. Schema promotion keeps the current file's wiring and ignores the LLM's.
- **Enforcement points:**
  - schema agent `validate`, owners `{contract}`;
  - dq agent `validate`, all owners;
  - `run_pipeline.main` preflight, all owners, exit 1 before Spark;
  - CI tests on the e2e fixture config and the committed `config/`.

## Global Constraints

- Interface file: `dbt/models/sources.yml`, under `sources[name=silver].tables[name=tickets].columns`. Read it via `settings.dbt_dir / "models" / "sources.yml"`.
- Valid `meta.provided_by` values: exactly `contract`, `rules`, `enrichment`, `incidents`, `engine`.
- Valid `data_type` values: the contract vocabulary `string`, `timestamp`, `double`, `int`, or omitted. A required `double` also accepts an actual `int` (widening). Only `contract` columns are type-checked.
- Engine columns, matching `pipeline/silver/engine.py:101`: `_rules_applied`, `_bronze_row_hash`, `_source_file`, `_source_row`, `_run_id`.
- Error strings carry column names, provider names and types only, never data values. The agents feed them back to the LLM.
- Everything in `interface.py` is pure: no Spark imports.
- Work on branch `feat/silver-gold-interface` off `main`. Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A gold model starts reading a new silver column without declaring it.** The check passes, but dbt fails at runtime. Task 4's e2e assertion catches the reverse direction only. A reviewer should confirm that every `source('silver','tickets')` column in `dbt/models/gold/*.sql` is declared. Task 1 pins the current 22 columns with `test_interface_lists_gold_columns`.
2. **A schema re-proposal in drift mode.** It must keep the wiring, and the `contract` interface columns must still be present. Task 2 has `test_drift_promote_keeps_wiring`.
3. **Wiring added before the dq rules that feed it exist.** For example, `incidents.reference_column: claimed_duplicate_of` while no rule produces it yet. The dq agent must still build its context, not crash, and must report a fixable error. Task 3 has `test_context_loads_existing_rules_when_incidents_inputs_missing`.
4. **A malformed `sources.yml`** (unknown provider, missing silver table, duplicate column). It must raise `ContractError` naming the problem, never `KeyError`. Task 1 has `test_load_rejects_malformed`.
5. **A contract that declares `sla_hours` as `int` while gold declares `double`.** It must pass, through widening. Task 1 has `test_int_satisfies_double`.

---

### Task 1: Declare the gold interface and the checker

**Files:**
- Modify: `dbt/models/sources.yml`, adding `columns:` under `silver.tickets`
- Create: `pipeline/silver/interface.py`
- Test: `tests/test_interface.py`

**Interfaces:**
- Consumes: `SchemaContract`, `Rule`, `ContractError`, `_flag_targets` from `pipeline/silver/contracts.py`
- Produces:
  - `Provider = Literal["contract", "rules", "enrichment", "incidents", "engine"]`
  - `ENGINE_COLUMNS: frozenset[str]`; `ALL_PROVIDERS: frozenset[Provider]` (all five; tests alias it `ALL`)
  - `@dataclass(frozen=True) class RequiredColumn: name: str; provided_by: Provider; data_type: str | None; description: str`
  - `interface_path(settings) -> Path` (`settings.dbt_dir / "models" / "sources.yml"`)
  - `load_gold_interface(path: Path) -> list[RequiredColumn]`, which raises `ContractError`
  - `provided_columns(contract: SchemaContract, rules: list[Rule]) -> dict[str, Provider]`
  - `interface_errors(required: list[RequiredColumn], contract: SchemaContract, rules: list[Rule], owners: Iterable[Provider]) -> list[str]`
  - `describe_interface(required: list[RequiredColumn], owners: Iterable[Provider]) -> str`, which renders prompt text with one line per column: `- name (data_type, provided by X): description`

- [ ] **Step 1: Create the branch**

Run: `git switch main && git pull --ff-only && git switch -c feat/silver-gold-interface`

- [ ] **Step 2: Declare the 22 columns in `dbt/models/sources.yml`**

Add them under `silver` → `tickets`, keeping the existing `meta`. Each column gets `name`, `data_type` (contract columns only), `meta: {provided_by: ...}` and a one-line `description`. The `rules` descriptions double as dq prompt hints. Values:

| name | provided_by | data_type | description (rules rows: the hint) |
|---|---|---|---|
| ticket_id, building, assigned_to, priority, status | contract | string | — |
| created_at, resolved_at | contract | timestamp | — |
| cost, sla_hours | contract | double | — |
| category_canonical | rules | | `enum_map` on `category` with `seed: category_map`, `output_column: category_canonical` |
| date_order_flag | rules | | `field_order` created_at→resolved_at, `flag_column: date_order_flag` |
| status_date_conflict | rules | | `conditional_presence`: active status but resolved_at present, `flag_column: status_date_conflict` |
| notes_status_conflict | rules | | `conditional_presence`: active status but notes_implied_status present, `flag_column: notes_status_conflict` |
| claimed_duplicate_of | rules | | `reference_extract` on resolution_notes ("duplicate of ticket N"), `output_column: claimed_duplicate_of` |
| duplicate_claim_tier | rules | | `corroborate` claimed_duplicate_of against building/category, `output_column: duplicate_claim_tier` |
| inferred_category, urgency_signal, notes_implied_status, enrichment_status | enrichment | | — |
| incident_id | incidents | | — |
| _bronze_row_hash, _run_id | engine | | — |

Also add a comment at the top of the block: `# Gold's required silver interface — checked by pipeline/silver/interface.py`.

- [ ] **Step 3: Write the failing tests in `tests/test_interface.py`**

Build contracts and rules with the e2e fixture: `load_contract` / `load_rules` on `tests/fixtures/e2e/config/`. The interface comes from the repo `dbt/models/sources.yml`.

```python
def test_interface_lists_gold_columns():
    req = load_gold_interface(REPO_SOURCES)
    assert len(req) == 22 and {r.name for r in req} >= {"ticket_id", "incident_id", "category_canonical", "_run_id"}
    assert {r.provided_by for r in req} == {"contract", "rules", "enrichment", "incidents", "engine"}

def test_e2e_fixture_config_satisfies_interface():
    assert interface_errors(REQ, E2E_CONTRACT, E2E_RULES, ALL) == []

def test_missing_rule_column_reported():
    rules = [r for r in E2E_RULES if r.id != "resolved_order"]
    assert interface_errors(REQ, E2E_CONTRACT, rules, ALL) == [
        "gold needs silver column 'date_order_flag' (provided by rules): no rule produces it"]

def test_owner_filter():  # schema agent: only contract columns
    assert interface_errors(REQ, E2E_CONTRACT, [], {"contract"}) == []

def test_type_mismatch_reported():
    c = contract_with(E2E_CONTRACT, cost="string")
    assert "gold needs silver column 'cost' as double, contract declares string" in interface_errors(REQ, c, E2E_RULES, {"contract"})

def test_int_satisfies_double():
    assert interface_errors(REQ, contract_with(E2E_CONTRACT, sla_hours="int"), E2E_RULES, {"contract"}) == []

def test_enrichment_status_needs_enrichments():
    c = E2E_CONTRACT.model_copy(update={"enrichments": []})
    errs = interface_errors(REQ, c, E2E_RULES, {"enrichment"})
    assert "gold needs silver column 'enrichment_status' (provided by enrichment): human-owned wiring — add `enrichments` to config/silver_schema.yml" in errs

def test_incident_output_name_must_match():
    c = E2E_CONTRACT.model_copy(update={"incidents": E2E_CONTRACT.incidents.model_copy(update={"output_column": "inc"})})
    assert any("'incident_id'" in e for e in interface_errors(REQ, c, E2E_RULES, {"incidents"}))

def test_engine_columns_always_provided():
    assert {"_run_id", "_bronze_row_hash"} <= set(provided_columns(E2E_CONTRACT, []))

@pytest.mark.parametrize("yml", [UNKNOWN_PROVIDER, NO_SILVER_TABLE, DUPLICATE_COLUMN, BAD_DATA_TYPE])
def test_load_rejects_malformed(tmp_path, yml):
    (tmp_path / "s.yml").write_text(yml)
    with pytest.raises(ContractError):
        load_gold_interface(tmp_path / "s.yml")

def test_describe_interface_filters_owners():
    text = describe_interface(REQ, {"rules"})
    assert "- date_order_flag (provided by rules):" in text and "ticket_id" not in text
```

`contract_with(c, **types)` is a local helper that returns a copy with those columns' `type` replaced.

- [ ] **Step 4: Run the tests to verify they fail**

Run: `make test-file f=tests/test_interface.py`
Expected: FAIL with `ModuleNotFoundError: pipeline.silver.interface`

- [ ] **Step 5: Implement `pipeline/silver/interface.py`**

- **`provided_columns`:** the union of
  - contract column names → `contract`;
  - enrichment `columns` plus `enrichment_status` (only when `contract.enrichments` is non-empty) → `enrichment`;
  - `incidents.output_column` → `incidents`;
  - each rule's `params["output_column"]` / `params["flag_column"]` and `f"{c}_flag" for c in _flag_targets(rule)` → `rules`;
  - `ENGINE_COLUMNS` → `engine`.
- **`interface_errors`:** for each required column whose `provided_by` is in `owners`:
  - absent → `"gold needs silver column '{n}' (provided by {p}): {hint}"`, where the hint is
    - `contract`: `"not a contract column"`
    - `rules`: `"no rule produces it"`
    - `enrichment` / `incidents`: `` "human-owned wiring — add `enrichments` to config/silver_schema.yml" `` (or `` `incidents` ``)
    - `engine`: `"not produced by the silver engine"`;
  - present but the contract type is incompatible → `"gold needs silver column '{n}' as {t}, contract declares {actual}"`.
- Errors come back sorted by column name.

- [ ] **Step 6: Run the tests to verify they pass**

Run: `make test-file f=tests/test_interface.py`
Expected: PASS

- [ ] **Step 7: Commit**

```bash
git add dbt/models/sources.yml pipeline/silver/interface.py tests/test_interface.py
git commit -m "feat: declare gold's required silver interface and a pure checker"
```

---

### Task 2: Schema agent checks the interface and keeps human-owned wiring

**Files:**
- Modify: `agents/schema_agent.py` (`validate_proposal`, `schema_spec.validate/promote/render`, `_context`)
- Modify: `agents/prompts/schema/generate.md`, `agents/prompts/schema/drift.md` (new token `gold_interface`, plus an instruction)
- Modify: `tests/snapshots/schema_*.txt` (regenerate)
- Test: `tests/test_schema_agent.py`

**Interfaces:**
- Consumes: `load_gold_interface`, `interface_path`, `interface_errors`, `describe_interface` (Task 1)
- Produces:
  - `with_wiring(proposed: SchemaContract, current: SchemaContract | None) -> SchemaContract`: a copy of `proposed` whose `enrichments` and `incidents` are taken from `current`, or emptied when `current` is None.
  - `validate_proposal(..., required: list[RequiredColumn] | None = None)`, a new trailing parameter. When it's given, the errors include `interface_errors(required, contract, [], {"contract"})`.

- [ ] **Step 1: Write the failing tests**

```python
def test_with_wiring_takes_current_wiring_and_drops_llm_wiring():
    cur = contract_with_wiring(); prop = contract_with_other_wiring()
    merged = S.with_wiring(prop, cur)
    assert merged.enrichments == cur.enrichments and merged.incidents == cur.incidents
    assert merged.columns == prop.columns
    assert S.with_wiring(prop, None).enrichments == [] and S.with_wiring(prop, None).incidents is None

def test_initial_promote_keeps_wiring(cfg_settings):   # existing file has wiring; promote must not drop it
    ...promote(proposal without wiring)...
    assert load_contract(path).enrichments == WIRING_ENRICHMENTS

def test_drift_promote_keeps_wiring(cfg_settings): ...same, mode="drift"...

def test_validate_reports_missing_gold_contract_column(spark, view, ...):
    errs = S.validate_proposal(spark, proposal_without("building"), "initial", None, required=REQ)
    assert "gold needs silver column 'building' (provided by contract): not a contract column" in errs

def test_context_lists_contract_interface(cfg_settings, ...):
    assert "- ticket_id (string, provided by contract)" in ctx["gold_interface"]
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `make test-file f=tests/test_schema_agent.py`
Expected: FAIL with `AttributeError: with_wiring` and missing `gold_interface`

- [ ] **Step 3: Implement**

- **`with_wiring`:** use `model_copy(update=...)`.
- **`schema_spec.validate` and `promote`:** both use `with_wiring(p.contract, load_contract(path) if path.exists() else None)`, in both modes, so validation sees what promote will write. `validate` passes `required=load_gold_interface(interface_path(settings))`.
- **`render`:** shows the merged contract.
- **`_context`:** adds `"gold_interface": describe_interface(req, {"contract"})`.
- **Prompts:** add `gold_interface` to `tokens:` in both prompt files, plus this paragraph:

> "Downstream gold models require these columns with these names and types:\n{{gold_interface}}\nLeave `incidents` and `enrichments` empty: they are human-owned pipeline wiring and are kept from the current contract."

- [ ] **Step 4: Regenerate the snapshots and run the tests**

Run: `docker compose exec -e UPDATE_SNAPSHOTS=1 dev pytest -q tests/test_prompt_snapshots.py && make test-file f=tests/test_schema_agent.py`
Expected: PASS. In the snapshot diff, only the new paragraph has been added.

- [ ] **Step 5: Commit**

```bash
git add agents/schema_agent.py agents/prompts/schema tests/test_schema_agent.py tests/snapshots
git commit -m "feat: schema agent checks gold interface; promote keeps human-owned wiring"
```

---

### Task 3: DQ agent checks the full interface

**Files:**
- Modify: `agents/dq_agent.py` (`validate_proposal`, `_load_existing`, `_context`)
- Modify: `agents/prompts/dq/generate.md` (token `gold_interface`)
- Modify: `evals/run_evals.py` (pass `gold_interface` in the dq prompt render)
- Modify: `tests/snapshots/dq_generate.txt`
- Test: `tests/test_dq_agent.py`

**Interfaces:**
- Consumes: Task 1 functions
- Produces: `validate_proposal(spark, proposal, settings)`, signature unchanged, which additionally returns `interface_errors(required, contract, merged, ALL_PROVIDERS)` (`ALL_PROVIDERS` exported from `interface.py`)

- [ ] **Step 1: Write the failing tests**

```python
def test_validator_reports_missing_rule_column(spark, view, spec, cfg_settings_with_interface):
    errs = spec.validate(prop(rule("a")))
    assert any("'date_order_flag' (provided by rules): no rule produces it" in e for e in errs)

def test_validator_reports_missing_wiring_as_human_owned(spark, view, spec, ...):
    assert any("human-owned wiring" in e for e in spec.validate(prop(rule("a"))))

def test_context_loads_existing_rules_when_incidents_inputs_missing(cfg_settings, ...):
    # contract has incidents.reference_column=claimed_duplicate_of; existing rules do not produce it
    ctx = D._context(cfg_settings)   # must not raise
    assert "date_order_flag" in ctx["gold_interface"]
```

The `cfg_settings` fixture gets `dbt_dir` pointing at a tmp copy holding a small `models/sources.yml`, so tests don't depend on the repo's 22 columns.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `make test-file f=tests/test_dq_agent.py`
Expected: FAIL

- [ ] **Step 3: Implement**

- **`_load_existing(path, contract)`:** load with `contract.model_copy(update={"incidents": None})`. The incidents inputs are checked after all rules on the merged set, so reading the existing rules alone must not trip on them. `validate_proposal`'s merged `load_rules` keeps the full contract.
- **`validate_proposal`:** append the interface errors computed on `merged`.
- **`_context`:** add `"gold_interface": describe_interface(req, {"rules"})`.
- **Prompt:** add the token and this paragraph:

> "Downstream gold models require these rule-produced columns; propose rules that produce each, using exactly these output/flag column names:\n{{gold_interface}}"

- **`evals/run_evals.py`:** pass the same token in the dq render.

- [ ] **Step 4: Regenerate the snapshot and run the tests**

Run: `docker compose exec -e UPDATE_SNAPSHOTS=1 dev pytest -q tests/test_prompt_snapshots.py && make test-file f=tests/test_dq_agent.py && make test-file f=tests/test_evals.py`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add agents/dq_agent.py agents/prompts/dq evals/run_evals.py tests/test_dq_agent.py tests/snapshots
git commit -m "feat: dq agent validates proposals against gold's silver interface"
```

---

### Task 4: Pipeline preflight and the e2e guard

**Files:**
- Modify: `pipeline/run_pipeline.py:126-134` (config preflight)
- Test: `tests/test_run_pipeline.py`

**Interfaces:**
- Consumes: Task 1 functions
- Produces: `main()` returns 1 with log `config error: gold needs silver column ...` before Spark when the config doesn't satisfy the interface

- [ ] **Step 1: Write the failing tests**

```python
def test_interface_violation_exit_1_before_spark(tmp_path, caplog, monkeypatch):
    s = _project(tmp_path)
    drop_rule(s.config_dir / "silver_rules.yml", "resolved_order")
    monkeypatch.setattr(run_pipeline, "get_spark", lambda *a, **k: pytest.fail("spark started"))
    assert main(s) == 1
    assert "config error: gold needs silver column 'date_order_flag'" in caplog.text

def test_silver_has_every_interface_column(run1):   # proves the static model matches the engine
    cols = set(run1["spark"].table("silver.tickets").columns)
    assert {r.name for r in load_gold_interface(interface_path(run1["settings"]))} <= cols
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `make test-file f=tests/test_run_pipeline.py`
Expected: the first test FAILs and the second PASSes, since the e2e fixture already satisfies the interface.

- [ ] **Step 3: Implement**

After `load_thresholds`, compute `errs = interface_errors(load_gold_interface(interface_path(settings)), contract, rules.rules, ALL_PROVIDERS)`. If there are any, log `config error: ` plus `"; ".join(errs)` and return 1. A missing `sources.yml` raises `ContractError`/`OSError`, which the existing `except` already catches.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `make test-file f=tests/test_run_pipeline.py`
Expected: PASS

- [ ] **Step 5: Run the full suite**

Run: `make test`
Expected: all pass. The committed `config/` isn't loaded by tests yet; Task 5 adds that guard.

- [ ] **Step 6: Commit**

```bash
git add pipeline/run_pipeline.py tests/test_run_pipeline.py
git commit -m "feat: pipeline preflight fails fast when config breaks gold's interface"
```

---

### Task 5: Wire the real config, re-run the agents, and add the CI guard

This task has human gates: approvals are the user's. Agent runs cost roughly $1–2 in total.

**Files:**
- Modify: `config/silver_schema.yml` (human-owned wiring)
- Modify: `config/silver_rules.yml`, `config/seeds/*.csv`, `config/labels.yml` (through agent approvals)
- Add: `proposals/**` (demo trail)
- Test: `tests/test_interface.py`, adding `test_committed_config_satisfies_gold_interface`

- [ ] **Step 1: Add the wiring to `config/silver_schema.yml`**

These values match `export_seeds`, the seed headers and `classify_agent._source_column`:

```yaml
incidents:
  reference_column: claimed_duplicate_of
  tier_column: duplicate_claim_tier
enrichments:
- seed: description_enrichment
  source_column: description
  key_kind: normalized_hash
  seed_key: description_hash
  columns: [inferred_category, urgency_signal, location_floor, location_area]
- seed: notes_enrichment
  source_column: resolution_notes
  key_kind: template_hash
  seed_key: template_hash
  columns: [notes_implied_status]
```

Check that the contract-provided columns pass: `docker compose exec dev python -c "..."` calling `interface_errors(..., {"contract","enrichment","incidents","engine"})`.
Expected: `[]`. `sla_hours` is `int`, which is accepted through widening.

- [ ] **Step 2: Re-run the dq agent (user approves)**

Run: `make agent name=dq`, then `make review`, then **the user** runs `make approve id=<dq-id>`.
Expected: the proposal covers all 6 rules-provided columns. If it ends as `needs_human`, read the summary and re-run.

- [ ] **Step 3: Classify description and notes (user fills queues)**

Run: `make agents` and repeat `make approve-classify file=...` until it reaches gold.
Expected: `description_enrichment.csv` and `notes_enrichment.csv` are populated.

- [ ] **Step 4: Gold agent (user approves), then a full run**

Run: `make agents`, then `make approve id=<gold-id>`, then `make run`.
Expected: `make run` exits 0 with all stages successful.

- [ ] **Step 5: Add the CI guard**

```python
def test_committed_config_satisfies_gold_interface():
    s = get_settings()
    contract = load_contract(s.config_dir / "silver_schema.yml")
    rules = load_rules(s.config_dir / "silver_rules.yml", contract).rules
    assert interface_errors(load_gold_interface(interface_path(s)), contract, rules, ALL_PROVIDERS) == []
```

Run: `make test`
Expected: all pass.

- [ ] **Step 6: Commit the config and the demo trail**

```bash
git add config proposals tests/test_interface.py
git commit -m "chore: wire enrichments/incidents, re-approve dq rules and classify seeds; CI guard for committed config"
```
