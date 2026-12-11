"""Generate nes-cli setup files for the placement benchmark.

One setup per (topology, query, number of sources, strategy). Topologies are synthetic layered edge-to-cloud DAGs
(see make_topology) plus the real edge-to-cloud topology of network_sim. Strategies differ only in the optimizer section.

Usage: python gen_setups.py <config.yml> <out_dir>
"""

from __future__ import annotations

import copy
import csv
import itertools
import json
import random
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent
NETWORK_SIM = ROOT.parent
QUERIES_DIR = NETWORK_SIM / "exp_management/queries/nes_oss"
GRPC_PORT, DATA_PORT = 18080, 19090

# Strategy name in the benchmark -> optimizer section of the setup. An ODP-style optimal ILP is to be added later.
STRATEGIES = {
    "ILP": {"placement_strategy": "ILP"},  # NES default: HiGHS, 5 s time limit, 1 % gap
    "BFS_TD": {"placement_strategy": "BFS_TOP_DOWN"},
    "BFS_BU": {"placement_strategy": "BFS_BOTTOM_UP"},
}


def address(i: int) -> str:
    """Worker i -> a unique IPv4 address (10.20.x.y); only used as an identifier, nes-cli dump does not connect."""
    return f"10.20.{i // 250}.{i % 250 + 1}"


def make_topology(workers: int, degree: int, seed: int) -> dict:
    """A layered edge-to-cloud DAG with the given number of workers.

    Tiers from the edge to the cloud hold ~50 % / 25 % / 15 % / 10 % of the workers (at least one each). Every worker
    sends to `degree` random workers of the next tier (fewer if that tier is smaller); every cloud worker sends to the
    sink worker, the last cloud worker. Sources sit on edge workers, the sink on the sink worker.
    """
    rng = random.Random(seed)
    shares = [0.5, 0.25, 0.15, 0.10]
    sizes = [max(1, round(workers * s)) for s in shares]
    while sum(sizes) > workers:
        sizes[sizes.index(max(sizes))] -= 1
    while sum(sizes) < workers:
        sizes[0] += 1
    tiers, next_id = [], 0
    for size in sizes:
        tiers.append(list(range(next_id, next_id + size)))
        next_id += size
    edges = set()
    for lower, upper in zip(tiers, tiers[1:]):
        for node in lower:
            for target in rng.sample(upper, min(degree, len(upper))):
                edges.add((node, target))
    cloud = tiers[-1]
    sink_worker = cloud[-1]
    for node in cloud[:-1]:
        edges.add((node, sink_worker))
    return {"workers": list(range(workers)), "edges": sorted(edges), "edge_tier": tiers[0], "sink_worker": sink_worker}


def e2c_topology() -> dict:
    """network_sim's edge-to-cloud topology (workers N1..N5 -> 0..4): source on N5, sink on N2."""
    topo = json.loads((NETWORK_SIM / "config/topologies/edge-to-cloud-unsplit.json").read_text())
    ids = {f"N{i}": i - 1 for i in range(1, 6)}
    edges = sorted((ids[e["source"]], ids[e["target"]]) for e in topo["edges"] if e["source"] in ids and e["target"] in ids)
    return {"workers": list(range(5)), "edges": edges, "edge_tier": [ids["N5"]], "sink_worker": ids["N2"]}


def e2c_capacity(query: str) -> int:
    per_query = yaml.safe_load((NETWORK_SIM / "exp_management/configs/flink/query_config.yml").read_text()).get(query, {})
    return int(per_query.get("nes_max_operators", 10000))


def build_setup(topo: dict, query: str, sources: int, capacity: int, optimizer: dict, seed: int) -> str:
    base = yaml.safe_load((QUERIES_DIR / "setup.yaml").read_text())
    query_file = yaml.safe_load((QUERIES_DIR / f"{query}.yaml").read_text())
    rng = random.Random(seed)
    edge_tier = topo["edge_tier"]
    physical = []
    for logical in base["physical"]:
        # every logical source gets `sources` physical sources on distinct edge workers (fewer if the edge tier is smaller)
        for k, worker in enumerate(rng.sample(edge_tier, min(sources, len(edge_tier)))):
            source = copy.deepcopy(logical)
            source["host"] = f"{address(worker)}:{GRPC_PORT}"
            source["source_config"]["socket_host"] = "10.99.0.1"
            source["source_config"]["socket_port"] = 20000 + 100 * k + base["physical"].index(logical)
            physical.append(source)
    sinks = []
    for sink in query_file["sinks"]:
        sink = copy.deepcopy(sink)
        sink["host"] = f"{address(topo['sink_worker'])}:{GRPC_PORT}"
        sink["config"] = {"socket_host": "10.99.0.2", "socket_port": 9000}
        sinks.append(sink)
    downstream = {w: [] for w in topo["workers"]}
    for s, t in topo["edges"]:
        downstream[s].append(t)
    workers = []
    for w in topo["workers"]:
        entry = {"host": f"{address(w)}:{GRPC_PORT}", "data_address": f"{address(w)}:{DATA_PORT}", "max_operators": capacity}
        if downstream[w]:
            entry["downstream"] = [f"{address(t)}:{GRPC_PORT}" for t in downstream[w]]
        workers.append(entry)
    setup = {"query": query_file["query"], "logical": base["logical"], "physical": physical, "sinks": sinks,
             "workers": workers, "optimizer": optimizer}
    return yaml.safe_dump(setup, sort_keys=False, width=1000)


def main() -> None:
    config = yaml.safe_load(Path(sys.argv[1]).read_text())
    out = Path(sys.argv[2])
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    topologies = [("e2c", 5, 0, e2c_topology())] if config.get("include_e2c", True) else []
    for workers, degree in itertools.product(config["workers"], config["degrees"]):
        topologies.append((f"layered_w{workers}_d{degree}", workers, degree, make_topology(workers, degree, config["seed"])))
    for (name, workers, degree, topo), query, sources, strategy in itertools.product(
        topologies, config["queries"], config["sources"], config["strategies"]
    ):
        if name == "e2c" and sources > 1:
            continue  # the real topology has a single source node
        optimizer = dict(STRATEGIES[strategy])
        case = f"{name}_{query}_s{sources}_{strategy}"
        # e2c uses the per-query nes_max_operators of the cluster runs, so its placements match those runs
        capacity = e2c_capacity(query) if name == "e2c" else config["capacity"]
        (out / f"{case}.yaml").write_text(build_setup(topo, query, sources, capacity, optimizer, config["seed"]))
        rows.append({"case": case, "topology": name, "workers": workers, "degree": degree, "edges": len(topo["edges"]),
                     "query": query, "sources": sources, "strategy": strategy})
    with open(out / "manifest.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"{len(rows)} setups in {out}")


if __name__ == "__main__":
    main()
