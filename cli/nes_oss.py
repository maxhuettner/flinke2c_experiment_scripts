"""OSS NebulaStream (system: nes_oss): worker commands and the nes-cli setup file.

OSS NES has no coordinator process: every compute node runs one `nes-single-node-worker`, and `nes-cli` (run on the
sink node) plans a query against a setup file that lists the workers, the sources, the sink and the query, and deploys
the query fragments to the workers. The workers are started with their engine options on the command line.

Placement mirrors the Flink setup: NES workers run on the compute nodes only (where Flink runs its taskmanagers).
The NES source operators run on the worker next to the source node and read the Rust TCP sources there; the NES sink
runs on the worker next to the sink node and writes to the Rust TCP sink there. NES places all other operators with
its own placement, bounded by `max_operators` per worker. NES does not count sources and sinks towards that bound, Flink
counts every task towards its slots; so that the same `slots` value means the same per-node capacity, every source the
query reads and the sink take one of a worker's `max_operators` (see build_setup). Without placement_method that is NES's default (an ILP that
minimizes the operators' distance to the sources); placement_method TOP_DOWN / BOTTOM_UP selects the same BFS-layered greedy
placement as FlinkE2C (NES optimizer.placement_strategy BFS_TOP_DOWN / BFS_BOTTOM_UP).
"""

from __future__ import annotations

import copy
import re
from pathlib import Path
from typing import Optional

import yaml

NES_OSS_WORKER_IMAGE = "maxhue/nes-oss-worker"
NES_OSS_CLI_IMAGE = "maxhue/nes-oss-cli"
NES_OSS_QUERIES_DIR = Path("exp_management/queries/nes_oss")

# Ports of the NES workers (host network). Not 8080/9090, which other containers use (e.g. Prometheus on 9090).
NES_OSS_GRPC_PORT = 18080
NES_OSS_DATA_PORT = 19090

# Experiment placement_method -> NES optimizer.placement_strategy. "" keeps NES's default (ILP); TOP_DOWN / BOTTOM_UP are
# FlinkE2C's BFS placement, implemented in NES as BFS_TOP_DOWN / BFS_BOTTOM_UP.
NES_OSS_PLACEMENT_STRATEGIES = {"": None, "TOP_DOWN": "BFS_TOP_DOWN", "BOTTOM_UP": "BFS_BOTTOM_UP"}


def placement_strategy(placement_method: str) -> Optional[str]:
    """The NES placement strategy for an experiment's placement_method; rejects methods NES does not have."""
    key = (placement_method or "").strip().upper()
    if key not in NES_OSS_PLACEMENT_STRATEGIES:
        supported = ", ".join(k for k in NES_OSS_PLACEMENT_STRATEGIES if k)
        raise ValueError(f"placement_method {placement_method!r} is not supported for nes_oss (supported: {supported})")
    return NES_OSS_PLACEMENT_STRATEGIES[key]


# Ports of the Rust TCP sink on the sink node (the Rust sources' ports are in queries/nes_oss/setup.yaml).
NES_OSS_SINK_PORT = 9000

# Engine options, tested locally with all queries (see queries/nes_oss/README.md):
#   - 256 KiB operator buffers: the TCP source and sink move whole buffers; 4 KiB buffers cap string-heavy queries
#     at ~0.1M tuples/s.
#   - 512 B pages without tuple-buffer inlining: the hash join keeps a paged vector per key (~200k keys in q8),
#     pages of operator-buffer size would need ~50 GB.
#   - 80 % of the memory for operator state (unpooled), 20 % for the buffer pool.
NES_OSS_ENGINE_OPTIONS = {
    "worker.default_query_execution.operator_buffer_size": 262144,
    "worker.default_query_execution.page_size": 512,
    "worker.default_query_execution.tuple_buffer_inlining": "false",
    "worker.unpooled_memory_fraction": 0.8,
}


def grpc_address(address: str) -> str:
    return f"{address}:{NES_OSS_GRPC_PORT}"


def worker_args(address: str, total_memory_bytes: int, worker_threads: int) -> str:
    """The command-line arguments of a nes-single-node-worker on the node with the given (overlay) address."""
    options = {
        "grpc": f"0.0.0.0:{NES_OSS_GRPC_PORT}",
        "data_address": f"{address}:{NES_OSS_DATA_PORT}",
        "worker.query_engine.number_of_worker_threads": worker_threads,
        "worker.total_memory_in_bytes": total_memory_bytes,
        **NES_OSS_ENGINE_OPTIONS,
    }
    return "-- " + " ".join(f"--{key}={value}" for key, value in options.items())


def _downstream_links(
    edges: list[tuple[str, str]],
    worker_ids: list[str],
    source_worker: str,
    sink_worker: str,
) -> dict[str, list[str]]:
    """Worker -> downstream workers (toward the sink), from the topology's source->sink edges between workers.

    A topology without edges between workers (all-to-all) gets a total order instead, which NES needs as a DAG:
    the source worker first, the sink worker last, every worker linked to all workers after it.
    """
    links: dict[str, list[str]] = {w: [] for w in worker_ids}
    worker_edges = [(s, t) for s, t in edges if s in links and t in links and s != t]
    if worker_edges:
        for s, t in worker_edges:
            if t not in links[s]:
                links[s].append(t)
        return links
    others = [w for w in worker_ids if w not in (source_worker, sink_worker)]
    order = [source_worker] + others + ([sink_worker] if sink_worker != source_worker else [])
    for i, w in enumerate(order):
        links[w] = order[i + 1:]
    return links


def _upstream_count(edges: list[tuple[str, str]], node_id: str) -> int:
    """The number of nodes from which data can reach the node."""
    seen: set[str] = set()
    todo = [node_id]
    while todo:
        current = todo.pop()
        for s, t in edges:
            if t == current and s not in seen:
                seen.add(s)
                todo.append(s)
    return len(seen)


def _source_worker(edges: list[tuple[str, str]], worker_ids: list[str], src_id: str) -> str:
    """The first worker that the source node sends to, else the first worker."""
    for s, t in edges:
        if s == src_id and t in worker_ids:
            return t
    return worker_ids[0]


def _sink_worker(edges: list[tuple[str, str]], worker_ids: list[str], snk_id: str) -> str:
    """Of the workers that send to the sink node, the one that the most nodes can reach (so that NES can use every
    worker on the way to the sink, e.g. N2 rather than N1 in edge-to-cloud, where N1 sends to N2), else the last worker."""
    candidates = [s for s, t in edges if t == snk_id and s in worker_ids]
    if not candidates:
        return worker_ids[-1]
    return max(candidates, key=lambda w: _upstream_count(edges, w))


def build_setup(
    *,
    query: str,
    edges: list[tuple[str, str]],
    workers: dict[str, str],
    src: tuple[str, str],
    snk: tuple[str, str],
    max_operators: int,
    placement_method: str = "",
    source_attachment: Optional[dict[str, str]] = None,
    source_hosts: Optional[dict[str, str]] = None,
    queries_dir: Path = NES_OSS_QUERIES_DIR,
    sink_port: int = NES_OSS_SINK_PORT,
) -> str:
    """The nes-cli setup file (YAML) for a query.

    edges: the topology's (source, target) edges, in the direction data flows (source -> sink).
    workers: compute node id -> overlay address; src/snk: (node id, overlay address) of the source and sink nodes.
    source_attachment: logical source (bids, auctions, persons) -> the worker its stream enters the topology at (the
    topology's `streams` on the source node's edges, see source_attachment()); the others go to the first worker that the
    source node sends to. source_hosts: logical source -> address of the source node whose generator produces it (a
    topology can have several source nodes); the others read from the src node.
    """
    worker_ids = list(workers)
    if not worker_ids:
        raise ValueError("nes_oss needs at least one compute node for a NES worker")
    setup = yaml.safe_load((queries_dir / "setup.yaml").read_text())
    query_file = yaml.safe_load((queries_dir / f"{query}.yaml").read_text())

    src_id, src_address = src
    snk_id, snk_address = snk
    source_worker = _source_worker(edges, worker_ids, src_id)
    sink_worker = _sink_worker(edges, worker_ids, snk_id)

    attachment = source_attachment or {}
    physical = []
    for source in setup["physical"]:
        source = copy.deepcopy(source)
        source["host"] = grpc_address(workers[attachment.get(source["logical"], source_worker)])
        source["source_config"]["socket_host"] = (source_hosts or {}).get(source["logical"], src_address)
        physical.append(source)

    sinks = []
    for sink in query_file["sinks"]:
        sink = copy.deepcopy(sink)
        sink["host"] = grpc_address(workers[sink_worker])
        sink["config"] = {"socket_host": snk_address, "socket_port": sink_port}
        sinks.append(sink)

    # Sources and sinks are pinned and do not count towards NES's max_operators, but in Flink every task (sources and
    # sink included) takes a slot. So that `slots` means the same capacity in both systems, each source the query reads
    # and each sink take one of their worker's max_operators.
    pinned = {worker_id: 0 for worker_id in worker_ids}
    for source in physical:
        if source["logical"] in query_sources(query_file["query"], [l["name"] for l in setup["logical"]]):
            pinned[_worker_of(workers, source["host"])] += 1
    pinned[sink_worker] += len(sinks)

    links = _downstream_links(edges, worker_ids, source_worker, sink_worker)
    worker_entries = []
    for worker_id in worker_ids:
        entry = {
            "host": grpc_address(workers[worker_id]),
            "data_address": f"{workers[worker_id]}:{NES_OSS_DATA_PORT}",
            "max_operators": max(0, max_operators - pinned[worker_id]),
        }
        if links[worker_id]:
            entry["downstream"] = [grpc_address(workers[w]) for w in links[worker_id]]
        worker_entries.append(entry)

    result = {
        "query": query_file["query"],
        "logical": setup["logical"],
        "physical": physical,
        "sinks": sinks,
        "workers": worker_entries,
    }
    strategy = placement_strategy(placement_method)
    if strategy is not None:
        result["optimizer"] = {"placement_strategy": strategy}
    return yaml.safe_dump(result, sort_keys=False, width=1000)


def query_sources(query: str, logical_sources: list[str]) -> set[str]:
    """The logical sources a NES SQL query reads (`FROM <name>` or `JOIN <name>`)."""
    return {
        name for name in logical_sources
        if re.search(rf"\b(FROM|JOIN)\s+{re.escape(name)}\b", query, flags=re.IGNORECASE)
    }


def _worker_of(workers: dict[str, str], host: str) -> str:
    return next(worker_id for worker_id, address in workers.items() if grpc_address(address) == host)


def implicit_all_to_all_edges(raw_nodes: list[dict]) -> list[tuple[str, str]]:
    """Directed edges for the topology's `network_type: all-to-all` groups (cloud nodes of one location, see
    cli/topology.py), which have no explicit edges. NES needs a DAG, so each group is ordered (source node first, then
    the other nodes by id, the sink node last) and every node sends to all nodes after it."""
    groups: dict[str, list[dict]] = {}
    for node in raw_nodes:
        location = str(node.get("location", "cloud")).strip().lower().replace("_", "-")
        if str(node.get("network_type", "")).strip().lower() == "all-to-all" and location not in ("onprem", "on-prem"):
            groups.setdefault(location, []).append(node)
    edges: list[tuple[str, str]] = []
    rank = {"source": 0, "sink": 2}
    for members in groups.values():
        ordered = sorted(members, key=lambda n: (rank.get(str(n.get("node_type", "")).lower(), 1), n["id"]))
        for i, a in enumerate(ordered):
            for b in ordered[i + 1:]:
                edges.append((a["id"], b["id"]))
    return edges


def source_attachment(raw_edges: list[dict], src_ids, worker_ids: list[str]) -> dict[str, str]:
    """Logical source -> worker, from the topology's edges from the source node(s) (an id or a list of ids) that list
    `streams`, e.g. {"source": "src_auctions", "target": "N4", "streams": ["auctions"]}. Edges without `streams` attach
    nothing explicitly."""
    src_ids = [src_ids] if isinstance(src_ids, str) else list(src_ids)
    attachment: dict[str, str] = {}
    for edge in raw_edges:
        if edge.get("source") not in src_ids or not edge.get("streams"):
            continue
        target = edge.get("target")
        if target not in worker_ids:
            raise ValueError(f"source edge {edge.get('source')} -> {target} with streams must end at a compute node")
        for stream in edge["streams"]:
            if stream in attachment and attachment[stream] != target:
                raise ValueError(f"stream {stream!r} is attached to both {attachment[stream]} and {target}")
            attachment[stream] = target
    return attachment


def resolve_max_operators(exp_value: Optional[int], per_query: dict) -> int:
    """max_operators per worker: the experiment's nes_max_operators, else query_config.yml's, else unlimited."""
    if exp_value is not None:
        return int(exp_value)
    if per_query.get("nes_max_operators") is not None:
        return int(per_query["nes_max_operators"])
    return 10000
