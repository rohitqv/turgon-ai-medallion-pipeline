from pathlib import Path

import pytest
import yaml

from pipeline.silver.contracts import (
    ContractError, load_contract, load_manual_rules, load_rules, load_wiring, save_contract, save_rules,
)

CFG = Path(__file__).parent / "fixtures" / "config"


def _rules_file(tmp_path, rules):
    p = tmp_path / "rules.yml"
    p.write_text(yaml.safe_dump({"rules": rules}, sort_keys=False))
    return p


def _rule(**kw):
    base = dict(id="r1", type="parse_money", columns=["cost"], params={}, action="flag", why="t", proposed_by="t")
    base.update(kw)
    return base


@pytest.fixture
def contract():
    return load_contract(CFG / "silver_schema.yml")


def test_load_valid_fixture_config(contract):
    rs = load_rules(CFG / "silver_rules.yml", contract)
    assert [r.id for r in rs.rules] == ["ts_created", "money_cost", "ref_extract", "corroborate_ref"]
    assert contract.incidents.output_column == "incident_id"


def test_unknown_rule_type_names_rule(tmp_path, contract):
    with pytest.raises(ContractError, match=r"r1.*unknown rule type"):
        load_rules(_rules_file(tmp_path, [_rule(type="nope")]), contract)


def test_unknown_column_names_rule(tmp_path, contract):
    with pytest.raises(ContractError, match=r"r1.*'ghost'"):
        load_rules(_rules_file(tmp_path, [_rule(columns=["ghost"])]), contract)


def test_bad_params_names_rule(tmp_path, contract):
    with pytest.raises(ContractError, match=r"r1.*bad params"):
        load_rules(_rules_file(tmp_path, [_rule(params={"allow_negative": "maybe"})]), contract)


def test_extra_param_and_extra_rule_field_rejected(tmp_path, contract):
    with pytest.raises(ContractError, match="r1"):
        load_rules(_rules_file(tmp_path, [_rule(params={"allow_negativ": True})]), contract)
    with pytest.raises(ContractError, match="r1"):
        load_rules(_rules_file(tmp_path, [_rule(typo=1)]), contract)


def test_duplicate_ids(tmp_path, contract):
    with pytest.raises(ContractError, match=r"r1.*duplicate"):
        load_rules(_rules_file(tmp_path, [_rule(), _rule()]), contract)


def test_validation_happens_before_spark(tmp_path, contract):
    # no spark fixture in scope: load_rules must be pure
    with pytest.raises(ContractError):
        load_rules(_rules_file(tmp_path, [_rule(type="nope")]), contract)


def test_column_used_before_produced_is_error(tmp_path, contract):
    refcorr = dict(
        id="co", type="corroborate", columns=[], action="flag", why="t", proposed_by="t",
        params=dict(reference_column="related_ref", key_column="ticket_id", signals=[],
                    confirmed_min=2, plausible_min=1, output_column="related_tier"),
    )
    refx = dict(
        id="rx", type="reference_extract", columns=[], action="flag", why="t", proposed_by="t",
        params=dict(source_column="description", regex="(x)", output_column="related_ref", key_column="ticket_id"),
    )
    with pytest.raises(ContractError, match=r"co.*related_ref.*before"):
        load_rules(_rules_file(tmp_path, [refcorr, refx]), contract)
    load_rules(_rules_file(tmp_path, [refx, refcorr]), contract)


def test_implicit_flag_column_available_after_touch(tmp_path, contract):
    contract = contract.model_copy(update={"incidents": None})
    rules = [_rule(), _rule(id="r2", type="range", columns=["cost_flag"], params={"min": 0})]
    load_rules(_rules_file(tmp_path, rules), contract)
    with pytest.raises(ContractError, match="r2"):
        load_rules(_rules_file(tmp_path, [rules[1]]), contract)


@pytest.mark.parametrize("rtype", ["corroborate", "candidate_duplicates"])
def test_computed_types_reject_quarantine_and_nullify(tmp_path, contract, rtype):
    params = (
        dict(reference_column="cost", key_column="ticket_id", signals=[], confirmed_min=2, plausible_min=1,
             output_column="o")
        if rtype == "corroborate"
        else dict(keys=["cost"], time_column="created_at", window_hours=1, output_column="o")
    )
    for action in ("quarantine", "nullify"):
        r = dict(id="x1", type=rtype, columns=[], params=params, action=action, why="t", proposed_by="t")
        with pytest.raises(ContractError, match="x1"):
            load_rules(_rules_file(tmp_path, [r]), contract)


def test_incident_columns_must_exist(tmp_path, contract):
    bad = contract.model_copy(update={"incidents": contract.incidents.model_copy(update={"tier_column": "nope"})})
    with pytest.raises(ContractError, match="tier_column"):
        load_rules(CFG / "silver_rules.yml", bad)


def test_contract_extra_field_rejected(tmp_path):
    d = yaml.safe_load((CFG / "silver_schema.yml").read_text())
    d["colums"] = []
    p = tmp_path / "s.yml"
    p.write_text(yaml.safe_dump(d))
    with pytest.raises(ContractError):
        load_contract(p)


def test_save_roundtrip_stable_order(tmp_path, contract):
    rs = load_rules(CFG / "silver_rules.yml", contract)
    cp, rp = tmp_path / "s.yml", tmp_path / "r.yml"
    save_contract(contract, cp)
    save_rules(rs, rp)
    assert load_contract(cp) == contract
    assert load_rules(rp, contract) == rs
    assert cp.read_text().startswith("version: 1\nsource: tickets\nkey: ticket_id\ncolumns:\n- name: ticket_id\n")
    assert rp.read_text().startswith("rules:\n- id: ts_created\n  type: parse_timestamp\n")
    save_contract(load_contract(cp), tmp_path / "s2.yml")
    assert cp.read_text() == (tmp_path / "s2.yml").read_text()


def test_per_column_types_require_columns(tmp_path, contract):
    for rtype in ("parse_money", "range", "enum_map"):
        params = {"mapping": {"a": "b"}} if rtype == "enum_map" else {}
        with pytest.raises(ContractError, match=r"r1.*column"):
            load_rules(_rules_file(tmp_path, [_rule(type=rtype, columns=[], params=params)]), contract)
    with pytest.raises(ContractError, match=r"r1.*exactly 1"):
        load_rules(_rules_file(tmp_path, [_rule(type="enum_map", columns=["cost", "ticket_id"],
                                                params={"mapping": {"a": "b"}})]), contract)


def test_flag_column_only_for_types_that_write_it(tmp_path, contract):
    contract = contract.model_copy(update={"incidents": None})
    fo = dict(id="fo", type="field_order", columns=[], action="flag", why="t", proposed_by="t",
              params=dict(before="cost", after="cost", flag_column="order_flag", flag_value="x"))
    use = _rule(id="r2", type="range", columns=["cost_flag"], params={"min": 0})
    with pytest.raises(ContractError, match="r2"):
        load_rules(_rules_file(tmp_path, [fo, use]), contract)
    load_rules(_rules_file(tmp_path, [fo, _rule(id="r3", type="range", columns=["order_flag"])]), contract)


def test_sanitized_id_collision(tmp_path, contract):
    with pytest.raises(ContractError, match=r"a_b.*collides"):
        load_rules(_rules_file(tmp_path, [_rule(id="a-b"), _rule(id="a_b")]), contract)


def _with_specs(contract, **kw):
    from pipeline.silver.contracts import EnrichmentSpec
    enr = EnrichmentSpec(seed="s", source_column="description", key_kind="normalized_hash", seed_key="k",
                         columns=["enr_status"])
    return contract.model_copy(update={"incidents": None, "enrichments": [enr], **kw})


def test_enrichment_output_available_to_rules(tmp_path, contract):
    c = _with_specs(contract)
    load_rules(_rules_file(tmp_path, [_rule(type="pattern", columns=["enr_status"], params={"regex": "x"})]), c)


def test_incident_output_not_available_to_rules(tmp_path, contract):
    from pipeline.silver.contracts import IncidentSpec
    c = _with_specs(contract, incidents=IncidentSpec(reference_column="description", tier_column="description"))
    with pytest.raises(ContractError, match=r"r1.*incident_id"):
        load_rules(_rules_file(tmp_path, [_rule(type="pattern", columns=["incident_id"], params={"regex": "x"})]), c)


def test_output_name_collisions(tmp_path, contract):
    from pipeline.silver.contracts import IncidentSpec
    c = _with_specs(contract)
    bad = c.model_copy(update={"enrichments": [c.enrichments[0].model_copy(update={"columns": ["cost"]})]})
    with pytest.raises(ContractError, match="cost"):
        load_rules(CFG / "silver_rules.yml", bad)
    bad = c.model_copy(update={"incidents": IncidentSpec(reference_column="description", tier_column="description",
                                                         output_column="enr_status")})
    with pytest.raises(ContractError, match="enr_status"):
        load_rules(CFG / "silver_rules.yml", bad)


@pytest.fixture
def plain(contract):
    """The fixture contract without incident wiring, which needs rule-produced columns."""
    return contract.model_copy(update={"incidents": None})


def _manual_file(tmp_path, rules):
    p = tmp_path / "manual.yml"
    p.write_text(yaml.safe_dump({"rules": rules}, sort_keys=False))
    return p


def test_manual_rules_run_after_agent_rules(plain, tmp_path):
    agent = _rules_file(tmp_path, [_rule(id="a1")])
    manual = _manual_file(tmp_path, [_rule(id="m1", type="range", params={"min": 0}, proposed_by="manual")])
    assert [r.id for r in load_rules(agent, plain, manual).rules] == ["a1", "m1"]


def test_missing_manual_file_is_ignored(plain, tmp_path):
    agent = _rules_file(tmp_path, [_rule(id="a1")])
    assert [r.id for r in load_rules(agent, plain, tmp_path / "absent.yml").rules] == ["a1"]
    assert load_manual_rules(tmp_path / "absent.yml") == []


def test_rule_id_in_both_files_is_rejected(plain, tmp_path):
    agent = _rules_file(tmp_path, [_rule(id="same")])
    manual = _manual_file(tmp_path, [_rule(id="same", proposed_by="manual")])
    with pytest.raises(ContractError, match="same: defined in both"):
        load_rules(agent, plain, manual)


def test_manual_rules_are_validated_with_the_contract(plain, tmp_path):
    agent = _rules_file(tmp_path, [_rule(id="a1")])
    manual = _manual_file(tmp_path, [_rule(id="m1", columns=["no_such_column"], proposed_by="manual")])
    with pytest.raises(ContractError, match="m1"):
        load_rules(agent, plain, manual)


def _wiring_file(tmp_path, data):
    p = tmp_path / "wiring.yml"
    p.write_text(yaml.safe_dump(data, sort_keys=False))
    return p


def _split(contract, tmp_path):
    """The fixture contract saved without wiring, plus a wiring file holding it."""
    cp = tmp_path / "schema.yml"
    save_contract(contract, cp, include_wiring=False)
    w = contract.model_dump(mode="json", exclude_none=True, include={"enrichments", "incidents"})
    return cp, _wiring_file(tmp_path, w)


def test_wiring_file_is_merged_into_contract(contract, tmp_path):
    cp, wp = _split(contract, tmp_path)
    assert "incidents" not in yaml.safe_load(cp.read_text())
    assert load_contract(cp, wp) == contract
    assert load_contract(cp).incidents is None  # without the wiring file, nothing is wired


def test_inline_wiring_is_rejected_when_wiring_file_exists(contract, tmp_path):
    _, wp = _split(contract, tmp_path)
    cp = tmp_path / "inline.yml"
    save_contract(contract, cp)  # wiring inline as well
    with pytest.raises(ContractError, match="wiring belongs in"):
        load_contract(cp, wp)


def test_missing_wiring_file_keeps_inline_wiring(contract, tmp_path):
    cp = tmp_path / "schema.yml"
    save_contract(contract, cp)
    assert load_contract(cp, tmp_path / "absent.yml") == contract


def test_wiring_file_rejects_other_keys(contract, tmp_path):
    cp, _ = _split(contract, tmp_path)
    wp = _wiring_file(tmp_path, {"columns": []})
    with pytest.raises(ContractError, match="unknown top-level keys"):
        load_contract(cp, wp)


def test_load_wiring(contract, tmp_path):
    _, wp = _split(contract, tmp_path)
    enrichments, incidents = load_wiring(wp)
    assert enrichments == contract.enrichments and incidents == contract.incidents
