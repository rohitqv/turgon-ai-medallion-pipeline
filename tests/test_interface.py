"""Gold's required silver interface (pipeline/gold_dbt/models/sources.yml) and the pure checker."""
from pathlib import Path

import pytest

from pipeline.silver.contracts import ContractError, load_contract, load_rules
from pipeline.silver.interface import (ALL_PROVIDERS as ALL, describe_interface, interface_errors,
                                       load_gold_interface, provided_columns)

REPO = Path(__file__).resolve().parent.parent
REPO_SOURCES = REPO / "pipeline" / "gold_dbt" / "models" / "sources.yml"
E2E_CFG = Path(__file__).parent / "fixtures" / "e2e" / "config" / "agent"
E2E_CONTRACT = load_contract(E2E_CFG / "silver_schema.yml", E2E_CFG.parent / "human" / "silver_wiring.yml")
E2E_RULES = load_rules(E2E_CFG / "silver_rules.yml", E2E_CONTRACT).rules
REQ = load_gold_interface(REPO_SOURCES, "tickets")


def contract_with(c, **types):
    cols = [col.model_copy(update={"type": types[col.name]}) if col.name in types else col for col in c.columns]
    return c.model_copy(update={"columns": cols})


def test_interface_lists_gold_columns():
    req = load_gold_interface(REPO_SOURCES, "tickets")
    assert len(req) == 29 and {r.name for r in req} >= {"ticket_id", "incident_id", "category_canonical", "_run_id"}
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
    assert "gold needs silver column 'cost' as double, contract declares string" in interface_errors(
        REQ, c, E2E_RULES, {"contract"})


def test_int_satisfies_double():
    assert interface_errors(REQ, contract_with(E2E_CONTRACT, sla_hours="int"), E2E_RULES, {"contract"}) == []


def test_enrichment_status_needs_enrichments():
    c = E2E_CONTRACT.model_copy(update={"enrichments": []})
    errs = interface_errors(REQ, c, E2E_RULES, {"enrichment"})
    assert ("gold needs silver column 'enrichment_status' (provided by enrichment): human-owned wiring — "
            "add `enrichments` to config/human/silver_wiring.yml") in errs


def test_incident_output_name_must_match():
    c = E2E_CONTRACT.model_copy(update={"incidents": E2E_CONTRACT.incidents.model_copy(update={"output_column": "inc"})})
    assert any("'incident_id'" in e for e in interface_errors(REQ, c, E2E_RULES, {"incidents"}))


def test_engine_columns_always_provided():
    assert {"_run_id", "_bronze_row_hash"} <= set(provided_columns(E2E_CONTRACT, []))


def _src(columns: str) -> str:
    return f"version: 2\nsources:\n  - name: silver\n    tables:\n      - name: tickets\n        columns:\n{columns}"


UNKNOWN_PROVIDER = _src("          - name: a\n            meta: {provided_by: magic}\n")
NO_SILVER_TABLE = "version: 2\nsources:\n  - name: bronze\n    tables:\n      - name: tickets\n"
DUPLICATE_COLUMN = _src("          - name: a\n            meta: {provided_by: rules}\n"
                        "          - name: a\n            meta: {provided_by: rules}\n")
BAD_DATA_TYPE = _src("          - name: a\n            data_type: varchar\n            meta: {provided_by: contract}\n")


@pytest.mark.parametrize("yml", [UNKNOWN_PROVIDER, NO_SILVER_TABLE, DUPLICATE_COLUMN, BAD_DATA_TYPE])
def test_load_rejects_malformed(tmp_path, yml):
    (tmp_path / "s.yml").write_text(yml)
    with pytest.raises(ContractError):
        load_gold_interface(tmp_path / "s.yml", "tickets")


def test_describe_interface_filters_owners():
    text = describe_interface(REQ, {"rules"})
    assert "- date_order_flag (provided by rules):" in text and "ticket_id" not in text


# -- accepted values (gold's dbt accepted_values tests on pass-through columns) ----------------
PRIORITY = ("Low", "Medium", "High", "Critical", "Unknown")


def without(rule_id):
    return [r for r in E2E_RULES if r.id != rule_id]


def with_params(rule_id, **params):
    return [r.model_copy(update={"params": {**r.params, **params}}) if r.id == rule_id else r for r in E2E_RULES]


def test_interface_declares_accepted_values():
    by = {r.name: r for r in REQ}
    assert by["priority"].accepted_values == PRIORITY
    assert "Pending Vendor" in by["status"].accepted_values and by["ticket_id"].accepted_values == ()


def test_missing_normalization_reported():
    assert interface_errors(REQ, E2E_CONTRACT, without("priority_canonical"), {"rules"}) == [
        "gold needs silver column 'priority' with values in [Low, Medium, High, Critical, Unknown] "
        "(provided by rules): no in-place enum_map rule normalizes it",
        "gold needs silver column 'priority_flag' (provided by rules): no rule produces it"]


def test_mapping_to_unaccepted_value_reported():
    rules = with_params("priority_canonical", mapping={"urgent": "Urgent", "low": "Low"})
    assert any("rule priority_canonical maps 'priority' to 'Urgent'" in e for e in interface_errors(REQ, E2E_CONTRACT, rules, {"rules"}))


def test_unaccepted_unknown_fallback_reported():
    rules = with_params("priority_canonical", unknown="Other")
    assert any("'Other'" in e for e in interface_errors(REQ, E2E_CONTRACT, rules, {"rules"}))


def test_enum_map_with_output_column_does_not_normalize_in_place():
    rules = with_params("priority_canonical", output_column="priority_c")
    assert any("'priority'" in e and "no in-place enum_map" in e for e in interface_errors(REQ, E2E_CONTRACT, rules, {"rules"}))


def test_seed_based_normalization_cannot_be_verified():
    rules = with_params("priority_canonical", mapping=None, seed="category_map")
    assert any("'priority'" in e and "inline `mapping`" in e for e in interface_errors(REQ, E2E_CONTRACT, rules, {"rules"}))


def test_accepted_values_not_checked_for_contract_owner():
    assert interface_errors(REQ, E2E_CONTRACT, without("priority_canonical"), {"contract"}) == []


def test_describe_interface_lists_accepted_values_for_rules():
    text = describe_interface(REQ, {"rules"})
    assert ("- priority (values: Low, Medium, High, Critical, Unknown): normalize in place with an enum_map "
            "rule (action fix, no output_column, inline mapping; unmapped values become `unknown`)") in text
    assert "values:" not in describe_interface(REQ, {"contract"})


def test_load_rejects_bad_accepted_values(tmp_path):
    (tmp_path / "s.yml").write_text(_src("          - name: a\n            meta: {provided_by: contract, accepted_values: [1, 2]}\n"))
    with pytest.raises(ContractError):
        load_gold_interface(tmp_path / "s.yml", "tickets")
