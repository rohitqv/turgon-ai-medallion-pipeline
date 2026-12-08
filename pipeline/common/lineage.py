"""Configured dataset lineage: raw files -> bronze -> silver -> dbt models.

This describes dependencies, not execution history or proof a table has been built.
Silver-only upstream queries need neither a dbt manifest nor a database connection.
"""
from __future__ import annotations

import argparse
import html
import json
import sys
import textwrap
from collections import deque
from dataclasses import asdict, dataclass, field
from pathlib import Path

from pipeline.common.settings import Settings, get_settings
from pipeline.silver.contracts import ContractError, load_contract, load_rules


class LineageError(ValueError):
    pass


@dataclass(frozen=True)
class Dataset:
    name: str
    kind: str
    defined_in: tuple[str, ...] = ()


@dataclass(frozen=True, order=True)
class Edge:
    upstream: str
    downstream: str
    via: str


@dataclass
class Graph:
    nodes: dict[str, Dataset] = field(default_factory=dict)
    edges: set[Edge] = field(default_factory=set)
    notes: list[str] = field(default_factory=list)

    def add(self, name: str, kind: str, *defined_in: str) -> None:
        old = self.nodes.get(name)
        definitions = set(defined_in) | (set(old.defined_in) if old else set())
        self.nodes[name] = Dataset(name, old.kind if old else kind, tuple(sorted(definitions)))

    def select(self, table: str, direction: str, depth: int | None = None) -> Graph:
        if table == "all":
            return self
        if table not in self.nodes:
            raise LineageError(f"unknown dataset {table!r}; use schema.table or table=all")
        selected = {table}
        for traverse in ("upstream", "downstream") if direction == "both" else (direction,):
            adjacency: dict[str, set[str]] = {}
            for edge in self.edges:
                start, end = (edge.downstream, edge.upstream) if traverse == "upstream" else (edge.upstream, edge.downstream)
                adjacency.setdefault(start, set()).add(end)
            seen = {table}
            queue = deque([(table, 0)])
            while queue:
                current, distance = queue.popleft()
                if depth is not None and distance >= depth:
                    continue
                for neighbour in sorted(adjacency.get(current, ())):
                    if neighbour not in seen:
                        seen.add(neighbour)
                        queue.append((neighbour, distance + 1))
            selected.update(seen)
        return Graph(
            {name: self.nodes[name] for name in sorted(selected)},
            {e for e in self.edges if e.upstream in selected and e.downstream in selected},
            list(self.notes),
        )


def _path(path: Path, settings: Settings) -> str:
    path = path.resolve()
    try:
        return path.relative_to(settings.root).as_posix()
    except ValueError:
        return str(path)


def pipeline_graph(settings: Settings) -> tuple[Graph, str]:
    schema_path, rules_path, manual_path = settings.contract_path, settings.rules_path, settings.manual_rules_path
    wiring_path = settings.wiring_path
    contract = load_contract(schema_path, wiring_path)
    rules = load_rules(rules_path, contract, manual_path)
    graph = Graph()
    raw = _path(settings.raw_dir / "*.csv", settings)
    bronze = f"bronze.{contract.source}"
    silver = f"silver.{contract.source}"
    quarantine = f"{silver}_quarantine"
    graph.add(raw, "file_pattern")
    graph.add(bronze, "table", "pipeline/bronze/ingest.py")
    graph.edges.add(Edge(raw, bronze, "pipeline/bronze/ingest.py"))
    seeds = {e.seed for e in contract.enrichments}
    seeds.update(r.params["seed"] for r in rules.rules if isinstance(r.params.get("seed"), str))
    parents = {bronze}
    for seed in sorted(seeds):
        name = _path(settings.seeds_dir / f"{seed}.csv", settings)
        graph.add(name, "file")
        parents.add(name)
    for output in (silver, quarantine):
        optional = (manual_path, wiring_path)
        defined = [_path(p, settings) for p in (schema_path, wiring_path, rules_path, manual_path)
                   if p not in optional or p.exists()]
        graph.add(output, "table", "pipeline/silver/engine.py", *defined)
        graph.edges.update(Edge(parent, output, "pipeline/silver/engine.py") for parent in parents)
    return graph, silver


def add_dbt_graph(graph: Graph, settings: Settings) -> None:
    path = settings.state_dir / "dbt_target" / "manifest.json"
    try:
        manifest = json.loads(path.read_text())
        sources, nodes = manifest["sources"], manifest["nodes"]
        if not isinstance(sources, dict) or not isinstance(nodes, dict):
            raise ValueError("sources and nodes must be objects")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise LineageError("dbt manifest unavailable or invalid; run `make dbt cmd=\"parse\"` first") from exc
    names: dict[str, str] = {}
    for uid, node in {**sources, **nodes}.items():
        if not isinstance(node, dict):
            raise LineageError(f"invalid dbt manifest node {uid}")
        if node.get("resource_type") not in {"source", "model", "seed"}:
            continue  # test relationships are validation dependencies, not table data flow
        origin = node.get("original_file_path", "")
        if not isinstance(origin, str) or not isinstance(node.get("config", {}), dict):
            raise LineageError(f"invalid dbt manifest node {uid}")
        if origin.startswith("models/proposals/") or node.get("schema") == "gold_proposal":
            continue
        schema = node.get("schema")
        alias = (node.get("identifier") if node["resource_type"] == "source" else node.get("alias")) or node.get("name")
        if not isinstance(schema, str) or not isinstance(alias, str):
            raise LineageError(f"dbt manifest has no relation name for {uid}")
        name = f"{schema}.{alias}"
        names[uid] = name
        kind = "ephemeral_model" if node.get("config", {}).get("materialized") == "ephemeral" else "table"
        definition = _path(settings.dbt_dir / origin, settings)
        graph.add(name, kind, definition)
        if node["resource_type"] == "seed":
            source_file = _path((settings.dbt_dir / origin).resolve(), settings)
            graph.add(source_file, "file")
            graph.edges.add(Edge(source_file, name, "dbt seed"))
    for uid, node in nodes.items():
        if uid not in names:
            continue
        dependencies = node.get("depends_on", {})
        if not isinstance(dependencies, dict) or not isinstance(dependencies.get("nodes", []), list):
            raise LineageError(f"invalid dbt manifest dependencies for {uid}")
        for parent in dependencies.get("nodes", []):
            if parent in names:
                graph.edges.add(Edge(names[parent], names[uid], _path(settings.dbt_dir / node["original_file_path"], settings)))
    generated = manifest.get("metadata", {}).get("generated_at", "unknown time")
    graph.notes.append(f"Gold dependencies use the dbt manifest generated at {generated}.")
    graph.notes.append('After changing dbt models, refresh with `make dbt cmd="parse"`.')


def render_text(graph: Graph, table: str, direction: str) -> str:
    lines = [f"Table lineage: {table} ({direction})", "Configured dependencies; not execution history."]
    lines.extend(f"  {e.upstream} -> {e.downstream}" for e in sorted(graph.edges))
    connected = {name for e in graph.edges for name in (e.upstream, e.downstream)}
    lines.extend(f"  {name} (no dependencies in this selection)" for name in sorted(graph.nodes.keys() - connected))
    lines.extend(graph.notes)
    return "\n".join(lines)


def render_mermaid(graph: Graph) -> str:
    ids = {name: f"n{i}" for i, name in enumerate(sorted(graph.nodes))}
    lines = ["flowchart LR"]
    lines.extend(f'    {ids[name]}["{html.escape(name, quote=True)}"]' for name in ids)
    lines.extend(f"    {ids[e.upstream]} --> {ids[e.downstream]}" for e in sorted(graph.edges))
    return "\n".join(lines)


def render_svg(graph: Graph, title: str) -> str:
    """A self-contained layered graph; no network, renderer or JavaScript required."""
    parents = {name: {e.upstream for e in graph.edges if e.downstream == name} for name in graph.nodes}
    remaining = set(graph.nodes)
    ranks: dict[str, int] = {}
    while remaining:
        ready = sorted(name for name in remaining if parents[name] <= ranks.keys())
        if not ready:
            raise LineageError("cannot render a cyclic dependency graph")
        for name in ready:
            ranks[name] = max((ranks[p] + 1 for p in parents[name]), default=0)
        remaining.difference_update(ready)
    # Place short input branches beside their consumer, rather than drawing a seed
    # edge through an unrelated intermediate table in a skipped column.
    children = {name: {e.downstream for e in graph.edges if e.upstream == name} for name in graph.nodes}
    for name in sorted(ranks, key=lambda n: (ranks[n], n), reverse=True):
        if children[name]:
            ranks[name] = min(ranks[child] for child in children[name]) - 1
    labels = {}
    for name, node in graph.nodes.items():
        pieces = name.rsplit("/", 1) if node.kind in {"file", "file_pattern"} and "/" in name else [name]
        if len(pieces) == 2:
            pieces[0] += "/"
        labels[name] = [line for piece in pieces for line in textwrap.wrap(piece, width=38)] or [name]
    heights = {name: 42 + 18 * len(labels[name]) for name in graph.nodes}
    groups = {rank: sorted(n for n in ranks if ranks[n] == rank) for rank in set(ranks.values())}
    totals = {rank: sum(heights[n] + 24 for n in group) for rank, group in groups.items()}
    height = max(totals.values(), default=100) + 140
    width = (max(groups, default=0) + 1) * 360 + 40
    positions = {}
    for rank, group in sorted(groups.items()):
        y = 100 + (height - 140 - totals[rank]) / 2
        for name in group:
            positions[name] = (20 + rank * 360, y)
            y += heights[name] + 24
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" role="img" aria-label="{html.escape(title, quote=True)}">',
        '<defs><marker id="arrow" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8" fill="#64748b"/></marker></defs>',
        f'<rect width="{width}" height="{height}" fill="#f8fafc"/>',
        f'<text x="20" y="32" font-family="sans-serif" font-size="20" fill="#0f172a">{html.escape(title)}</text>',
        '<text x="20" y="58" font-family="sans-serif" font-size="13" fill="#475569">Configured dependencies, not execution history. Arrows point from input to output.</text>',
    ]
    for edge in sorted(graph.edges):
        x1, y1 = positions[edge.upstream]
        x2, y2 = positions[edge.downstream]
        x1 += 300
        y1 += heights[edge.upstream] / 2
        y2 += heights[edge.downstream] / 2
        mid = (x1 + x2) / 2
        parts.append(f'<path d="M{x1},{y1} C{mid},{y1} {mid},{y2} {x2},{y2}" fill="none" stroke="#64748b" stroke-width="1.5" marker-end="url(#arrow)"/>')
    for name in sorted(graph.nodes):
        x, y = positions[name]
        node = graph.nodes[name]
        colour = "#e0f2fe" if node.kind == "table" else "#f1f5f9"
        parts.append(f'<g><title>{html.escape(name + chr(10) + chr(10).join(node.defined_in))}</title>')
        parts.append(f'<rect x="{x}" y="{y}" width="300" height="{heights[name]}" rx="8" fill="{colour}" stroke="#94a3b8"/>')
        parts.append(f'<text x="{x + 12}" y="{y + 19}" font-family="sans-serif" font-size="11" fill="#475569">{node.kind}</text>')
        for i, line in enumerate(labels[name]):
            parts.append(f'<text x="{x + 12}" y="{y + 40 + i * 18}" font-family="monospace" font-size="12" fill="#0f172a">{html.escape(line)}</text>')
        parts.append('</g>')
    parts.append('</svg>')
    return "\n".join(parts)


def main(argv: list[str] | None = None, settings: Settings | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", help="schema.table, file path, or all (default: configured silver table)")
    parser.add_argument("--direction", choices=("upstream", "downstream", "both"), default="upstream")
    parser.add_argument("--depth", type=int, help="maximum dependency hops (default: unlimited)")
    parser.add_argument("--format", choices=("text", "json", "mermaid", "svg"), default="text")
    parser.add_argument("--output", type=Path, help="write to a file instead of stdout")
    args = parser.parse_args(argv)
    if args.depth is not None and args.depth < 0:
        parser.error("--depth must be non-negative")
    settings = settings or get_settings()
    try:
        graph, default_table = pipeline_graph(settings)
        table = args.table or default_table
        if table == "all" or args.direction != "upstream" or table not in graph.nodes:
            add_dbt_graph(graph, settings)
        graph = graph.select(table, args.direction, args.depth)
        if args.format == "json":
            output = json.dumps({"table": table, "direction": args.direction, "depth": args.depth,
                                 "basis": "configured dependencies, not execution history",
                                 "nodes": [asdict(graph.nodes[n]) for n in sorted(graph.nodes)],
                                 "edges": [asdict(e) for e in sorted(graph.edges)], "notes": graph.notes}, indent=2)
        elif args.format == "mermaid":
            output = render_mermaid(graph)
        elif args.format == "svg":
            output = render_svg(graph, f"Table lineage: {table} ({args.direction})")
        else:
            output = render_text(graph, table, args.direction)
        if args.format in {"mermaid", "svg"}:
            for note in graph.notes:
                print(note, file=sys.stderr)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(output + "\n")
            print(f"Lineage written to {args.output}", file=sys.stderr)
        else:
            print(output)
    except (ContractError, LineageError, OSError) as exc:
        print(f"lineage error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
