import json
from xml.etree import ElementTree as ET

import pytest
import yaml

from pipeline.common.lineage import (
    Dataset, Edge, Graph, LineageError, add_dbt_graph, main, pipeline_graph,
    render_mermaid, render_svg,
)
from pipeline.common.settings import get_settings


@pytest.fixture
def project(tmp_path):
    settings = get_settings(tmp_path)
    settings.agent_config_dir.mkdir(parents=True)
    (settings.agent_config_dir / "silver_schema.yml").write_text(yaml.safe_dump({
        "version": 1, "source": "events", "key": "id",
        "columns": [
            {"name": "id", "type": "string", "semantic_type": "identifier"},
            {"name": "category", "type": "string", "semantic_type": "enum"},
            {"name": "description", "type": "string", "semantic_type": "free_text"},
        ],
        "enrichments": [{"seed": "details", "source_column": "description", "key_kind": "normalized_hash",
                         "seed_key": "hash", "columns": ["detail_label"]}],
    }))
    (settings.agent_config_dir / "silver_rules.yml").write_text(yaml.safe_dump({"rules": [{
        "id": "map_category", "type": "enum_map", "columns": ["category"],
        "params": {"seed": "labels", "output_column": "canonical"},
        "action": "fix", "why": "Normalize categories", "proposed_by": "human",
    }]}))
    return settings


def pairs(graph):
    return {(e.upstream, e.downstream) for e in graph.edges}


def write_manifest(settings):
    def node(name, kind="model", **kwargs):
        return {"resource_type": kind, "name": name, "alias": name, "schema": "gold",
                "original_file_path": f"models/gold/{name}.sql", "config": {}, **kwargs}

    source_id = "source.example.silver.logical_events"
    seed_id = "seed.example.kinds"
    dim_id = "model.example.dim"
    fact_id = "model.example.fact"
    doc = {
        "metadata": {"generated_at": "2026-12-01T00:00:00Z"},
        "sources": {source_id: node("logical_events", "source", schema="silver", identifier="events",
                                    original_file_path="models/sources.yml")},
        "nodes": {
            seed_id: node("kinds", "seed", alias="kind_lookup", original_file_path="../../config/human/seeds/kinds.csv"),
            dim_id: node("dim", depends_on={"nodes": [seed_id]}),
            fact_id: node("fact", alias="fact_actual", depends_on={"nodes": [source_id, dim_id]}),
            "test.example.rel": node("relationship", "test", depends_on={"nodes": [source_id, dim_id]}),
            "model.example.proposal": node("proposal", schema="gold_proposal", original_file_path="models/proposals/proposal.sql",
                                           depends_on={"nodes": [fact_id]}),
            "model.example.unrelated": node("unrelated"),
        },
    }
    path = settings.state_dir / "dbt_target" / "manifest.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(doc))
    return path


def test_silver_inputs_come_from_contract_and_rules(project):
    graph, silver = pipeline_graph(project)
    assert silver == "silver.events"
    expected = {"bronze.events", "config/agent/seeds/details.csv", "config/agent/seeds/labels.csv"}
    for output in (silver, "silver.events_quarantine"):
        assert {a for a, b in pairs(graph) if b == output} == expected
    assert ("data/raw/*.csv", "bronze.events") in pairs(graph)
    # Missing files are still declared dependencies; this command never builds or queries them.
    assert not project.seeds_dir.exists()
    assert set(graph.nodes[silver].defined_in) == {
        "pipeline/silver/engine.py", "config/agent/silver_schema.yml", "config/agent/silver_rules.yml",
    }


def test_upstream_depth_and_both_do_not_include_siblings(project):
    graph, silver = pipeline_graph(project)
    direct = graph.select(silver, "upstream", 1)
    assert "bronze.events" in direct.nodes and "data/raw/*.csv" not in direct.nodes
    assert set(graph.select(silver, "upstream", 0).nodes) == {silver}
    assert not graph.select(silver, "upstream", 0).edges
    assert "data/raw/*.csv" in graph.select(silver, "upstream").nodes
    assert "silver.events_quarantine" not in graph.select(silver, "both").nodes
    assert set(graph.select("bronze.events", "downstream").nodes) == {
        "bronze.events", "silver.events", "silver.events_quarantine",
    }


def test_manifest_connects_aliases_and_seed_files_but_not_tests_or_proposals(project):
    write_manifest(project)
    graph, _ = pipeline_graph(project)
    add_dbt_graph(graph, project)
    assert ("silver.events", "gold.fact_actual") in pairs(graph)
    assert ("config/human/seeds/kinds.csv", "gold.kind_lookup") in pairs(graph)
    assert ("gold.kind_lookup", "gold.dim") in pairs(graph)
    assert ("gold.dim", "gold.fact_actual") in pairs(graph)
    assert "silver.logical_events" not in graph.nodes
    assert not any("proposal" in name or "relationship" in name for name in graph.nodes)
    assert ("silver.events", "gold.dim") not in pairs(graph)
    upstream = graph.select("gold.fact_actual", "upstream")
    assert "data/raw/*.csv" in upstream.nodes
    assert "gold.unrelated" not in upstream.nodes
    assert "silver.events_quarantine" not in upstream.nodes
    assert "2026-12-01T00:00:00Z" in graph.notes[0]


def test_default_silver_command_needs_no_manifest_or_database(project, capsys, monkeypatch):
    monkeypatch.setenv("PG_HOST", "nonexistent.invalid")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    assert main([], settings=project) == 0
    output = capsys.readouterr().out
    assert "Table lineage: silver.events (upstream)" in output
    assert "data/raw/*.csv -> bronze.events" in output
    assert "config/agent/seeds/labels.csv -> silver.events" in output
    assert "quarantine" not in output


def test_downstream_requires_manifest_instead_of_silently_omitting_gold(project, capsys):
    assert main(["--table", "silver.events", "--direction", "downstream"], settings=project) == 1
    assert 'make dbt cmd="parse"' in capsys.readouterr().err


def test_json_output_includes_only_requested_dependencies(project, capsys):
    write_manifest(project)
    assert main(["--table", "gold.fact_actual", "--format", "json", "--depth", "1"], settings=project) == 0
    output = json.loads(capsys.readouterr().out)
    assert {n["name"] for n in output["nodes"]} == {"gold.fact_actual", "silver.events", "gold.dim"}
    assert output["basis"] == "configured dependencies, not execution history"
    assert output["notes"]


def test_all_and_unknown_table(project, capsys):
    write_manifest(project)
    assert main(["--table", "all"], settings=project) == 0
    assert "gold.unrelated (no dependencies in this selection)" in capsys.readouterr().out
    assert main(["--table", "gold.missing"], settings=project) == 1
    assert "unknown dataset" in capsys.readouterr().err


@pytest.mark.parametrize("content", ["not json", "[]", '{"sources": [], "nodes": {}}',
                                    '{"sources": {}, "nodes": {"x": null}}'])
def test_invalid_manifest_is_actionable(project, capsys, content):
    path = write_manifest(project)
    path.write_text(content)
    assert main(["--table", "all"], settings=project) == 1
    assert "lineage error:" in capsys.readouterr().err


def test_missing_config_reports_error(project, capsys):
    (project.agent_config_dir / "silver_rules.yml").unlink()
    assert main([], settings=project) == 1
    assert "silver_rules.yml" in capsys.readouterr().err


def test_negative_depth_rejected(project):
    with pytest.raises(SystemExit) as exc:
        main(["--depth", "-1"], settings=project)
    assert exc.value.code == 2


def test_graph_exports_are_valid_escaped_and_deterministic(project, capsys):
    graph, silver = pipeline_graph(project)
    graph = graph.select(silver, "upstream")
    name = 'seed"<script>&.csv'
    graph.add(name, "file")
    graph.edges.add(Edge(name, silver, "test"))
    svg = render_svg(graph, 'Test <lineage> "graph"')
    root = ET.fromstring(svg)
    assert root.tag == "{http://www.w3.org/2000/svg}svg"
    assert "<script>" not in svg
    assert "&lt;script&gt;" in render_mermaid(graph)
    reordered = Graph(dict(reversed(list(graph.nodes.items()))), set(reversed(sorted(graph.edges))))
    assert render_svg(graph, "title") == render_svg(reordered, "title")
    output = project.state_dir / "silver-lineage.svg"
    assert main(["--format", "svg", "--output", str(output)], settings=project) == 0
    assert output.is_file() and ET.fromstring(output.read_text()) is not None
    assert capsys.readouterr().out == ""


def test_cyclic_input_does_not_loop():
    graph = Graph({n: Dataset(n, "table") for n in ("a", "b")}, {Edge("a", "b", "test"), Edge("b", "a", "test")})
    assert set(graph.select("a", "upstream").nodes) == {"a", "b"}
    with pytest.raises(LineageError, match="cyclic"):
        render_svg(graph, "cycle")
