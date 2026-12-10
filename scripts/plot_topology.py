"""Render network_sim topology JSON files as figures with Graphviz.

Data flows bottom-up (sources at the bottom, the sink at the top). Nodes are colored by location; labels show the
node id, its machine (on-prem id) or instance type, and its CPU cap ("speed"). Edges show their bandwidth limit
("speed", Mbit/s) and, for edges from the source node, the streams they carry (split-source topologies).
`network_type: all-to-all` groups are drawn as a box instead of all their edges.

Usage: python scripts/plot_topology.py config/topologies/*.json [-o config/topologies/plots] [-f pdf|png|svg]
"""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path

PALETTE = ["#dbeafe", "#fde68a", "#e9d5ff", "#fecaca", "#ccfbf1", "#fed7aa"]
ON_PREM = "#d1fae5"


def location_of(node: dict) -> str:
    location = str(node.get("location", "cloud")).strip().lower().replace("_", "-")
    return "on-prem" if location in ("onprem", "on-prem") else location


def to_dot(topology: dict, title: str) -> str:
    nodes, edges = topology["nodes"], topology.get("edges", [])
    locations = sorted({location_of(n) for n in nodes} - {"on-prem"})
    colors = {"on-prem": ON_PREM, **{loc: PALETTE[i % len(PALETTE)] for i, loc in enumerate(locations)}}

    lines = [
        "digraph topology {",
        f'  label="{title}"; labelloc=t; fontsize=18; fontname="Helvetica";',
        "  rankdir=BT; nodesep=0.5; ranksep=0.7;",
        '  node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=11];',
        '  edge [fontname="Helvetica", fontsize=9, color="#555555"];',
    ]

    def node_line(n: dict) -> str:
        kind = str(n.get("node_type", "compute")).lower()
        where = n.get("on-prem-id") or n.get("cloud_instance_type") or n.get("instance_type") or ""
        details = [d for d in (where, f"cpu {n['speed']}%" if n.get("speed") else "", n.get("address", "")) if d]
        label = f"{n['id']}\\n" + "\\n".join(details)
        shape = {"source": "invhouse", "sink": "house"}.get(kind, "box")
        style = '"filled"' if kind in ("source", "sink") else '"rounded,filled"'
        penwidth = 2 if kind in ("source", "sink") else 1
        return (f'"{n["id"]}" [label="{label}", shape={shape}, style={style}, penwidth={penwidth}, '
                f'fillcolor="{colors[location_of(n)]}"];')

    # all-to-all groups (cloud nodes of one location without explicit edges) as clusters
    groups: dict[str, list[dict]] = {}
    for n in nodes:
        if str(n.get("network_type", "")).lower() == "all-to-all" and location_of(n) != "on-prem":
            groups.setdefault(location_of(n), []).append(n)
    grouped = {n["id"] for members in groups.values() for n in members}
    for i, (loc, members) in enumerate(groups.items()):
        lines.append(f'  subgraph cluster_{i} {{ label="{loc}: all-to-all"; style="dashed,rounded"; color="#888888"; fontsize=10;')
        lines += [f"    {node_line(n)}" for n in members]
        lines.append("  }")
    lines += [f"  {node_line(n)}" for n in nodes if n["id"] not in grouped]

    for e in edges:
        parts = []
        if e.get("speed"):
            parts.append(f"{e['speed']} Mbit/s")
        if e.get("streams"):
            parts.append(", ".join(e["streams"]))
        attrs = [f'label="{"\\n".join(parts)}"'] if parts else []
        if e.get("streams"):
            attrs += ['color="#b45309"', 'fontcolor="#b45309"', "penwidth=2"]
        lines.append(f'  "{e["source"]}" -> "{e["target"]}" [{", ".join(attrs)}];')
    lines.append("}")
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("topologies", nargs="+", type=Path)
    parser.add_argument("-o", "--out", type=Path, default=Path("config/topologies/plots"))
    parser.add_argument("-f", "--format", default="pdf", choices=["pdf", "png", "svg"])
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for path in args.topologies:
        dot = to_dot(json.loads(path.read_text()), path.stem)
        dot_path = args.out / f"{path.stem}.dot"
        dot_path.write_text(dot)
        target = args.out / f"{path.stem}.{args.format}"
        subprocess.run(["dot", f"-T{args.format}", str(dot_path), "-o", str(target)], check=True)
        print(target)


if __name__ == "__main__":
    main()
