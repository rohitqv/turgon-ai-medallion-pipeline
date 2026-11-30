"""Gold's required silver interface (dbt/models/sources.yml) and the pure checker."""
from pathlib import Path

import pytest

from pipeline.silver.contracts import ContractError, load_contract, load_rules
from pipeline.silver.interface import (ALL_PROVIDERS as ALL, describe_interface, interface_errors,
                                       load_gold_interface, provided_columns)

REPO = Path(__file__).resolve().parent.parent
REPO_SOURCES = REPO / "dbt" / "models" / "sources.yml"
E2E_CFG = Path(__file__).parent / "fixtures" / "e2e" / "config"
E2E_CONTRACT = load_contract(E2E_CFG / "silver_schema.yml")
E2E_RULES = load_rules(E2E_CFG / "silver_rules.yml", E2E_CONTRACT).rules
REQ = load_gold_interface(REPO_SOURCES, "tickets")


def contract_with(c, **types):
    cols = [col.model_copy(update={"type": types[col.name]}) if col.name in types else col for col in c.columns]
    return c.model_copy(update={"columns": cols})


def test_interface_lists_gold_columns():
    req = load_gold_interface(REPO_SOURCES, "tickets")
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
    assert "gold needs silver column 'cost' as double, contract declares string" in interface_errors(
        REQ, c, E2E_RULES, {"contract"})


def test_int_satisfies_double():
    assert interface_errors(REQ, contract_with(E2E_CONTRACT, sla_hours="int"), E2E_RULES, {"contract"}) == []


def test_enrichment_status_needs_enrichments():
    c = E2E_CONTRACT.model_copy(update={"enrichments": []})
    errs = interface_errors(REQ, c, E2E_RULES, {"enrichment"})
    assert ("gold needs silver column 'enrichment_status' (provided by enrichment): human-owned wiring — "
            "add `enrichments` to config/silver_schema.yml") in errs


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
