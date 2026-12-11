import json
import unittest
from pathlib import Path

import yaml

from cli import nes_oss
from cli.experiment import load_experiments

ROOT = Path(__file__).resolve().parents[1]
E2C = ROOT / "config/topologies/edge-to-cloud-unsplit.json"
QUERIES = ROOT / "exp_management/queries/nes_oss"


def _e2c_setup(query: str, max_operators: int = 3) -> dict:
    topo = json.loads(E2C.read_text())
    edges = [(e["source"], e["target"]) for e in topo["edges"]]
    addresses = {n["id"]: n["address"] for n in topo["nodes"]}
    workers = {n["id"]: n["address"] for n in topo["nodes"] if n["node_type"] == "compute"}
    text = nes_oss.build_setup(
        query=query,
        edges=edges,
        workers=workers,
        src=("src", addresses["src"]),
        snk=("snk", addresses["snk"]),
        max_operators=max_operators,
        queries_dir=QUERIES,
    )
    return yaml.safe_load(text)


class NesOssSetupTests(unittest.TestCase):
    def test_sources_on_worker_after_source_node_and_read_from_source_node(self):
        setup = _e2c_setup("q8")
        self.assertEqual({s["host"] for s in setup["physical"]}, {"10.10.0.15:18080"})  # N5
        self.assertEqual({s["source_config"]["socket_host"] for s in setup["physical"]}, {"10.10.0.16"})
        self.assertEqual(
            {s["logical"]: s["source_config"]["socket_port"] for s in setup["physical"]},
            {"bids": 10000, "auctions": 10001, "persons": 10002},
        )

    def test_sink_on_most_downstream_worker_before_sink_node(self):
        # N1 and N2 both send to snk, but N1 also sends to N2: the sink goes to N2 so that NES can use N1, too.
        sink = _e2c_setup("q1")["sinks"][0]
        self.assertEqual(sink["host"], "10.10.0.12:18080")
        self.assertEqual(sink["config"], {"socket_host": "10.10.0.10", "socket_port": 9000})

    def test_workers_follow_topology_edges(self):
        workers = {w["host"]: w for w in _e2c_setup("q2", max_operators=2)["workers"]}
        self.assertEqual(len(workers), 5)
        self.assertEqual(workers["10.10.0.15:18080"]["downstream"], ["10.10.0.13:18080", "10.10.0.14:18080"])
        self.assertEqual(workers["10.10.0.11:18080"]["downstream"], ["10.10.0.12:18080"])
        self.assertNotIn("downstream", workers["10.10.0.12:18080"])
        # The bids source (N5) and the sink (N2) each take one of their worker's max_operators, as a Flink task takes a slot.
        self.assertEqual(
            {host: w["max_operators"] for host, w in workers.items()},
            {"10.10.0.11:18080": 2, "10.10.0.12:18080": 1, "10.10.0.13:18080": 2, "10.10.0.14:18080": 2,
             "10.10.0.15:18080": 1},
        )
        self.assertEqual(workers["10.10.0.13:18080"]["data_address"], "10.10.0.13:19090")

    def test_all_to_all_topology_gets_a_chain(self):
        text = nes_oss.build_setup(
            query="q2", edges=[], workers={"N1": "a", "N2": "b", "N3": "c"}, src=("src", "s"), snk=("snk", "k"),
            max_operators=1, queries_dir=QUERIES,
        )
        workers = {w["host"]: w.get("downstream", []) for w in yaml.safe_load(text)["workers"]}
        self.assertEqual(workers, {"a:18080": ["b:18080", "c:18080"], "b:18080": ["c:18080"], "c:18080": []})

    def test_every_query_file_has_query_and_sink(self):
        for query in ("q1", "q2", "q3n", "q4n", "q5", "q7n", "q8"):
            setup = _e2c_setup(query)
            self.assertIn(f"INTO {setup['sinks'][0]['name']}", setup["query"], query)

    def test_worker_args(self):
        args = nes_oss.worker_args("10.10.0.11", 1024, 3)
        self.assertTrue(args.startswith("-- --grpc=0.0.0.0:18080 --data_address=10.10.0.11:19090"))
        self.assertIn("--worker.query_engine.number_of_worker_threads=3", args)
        self.assertIn("--worker.total_memory_in_bytes=1024", args)
        self.assertIn("--worker.default_query_execution.tuple_buffer_inlining=false", args)

    def test_pinned_sources_count_per_query(self):
        # q3n reads auctions and persons (both on N5 in the unsplit topology), not bids.
        workers = {w["host"]: w["max_operators"] for w in _e2c_setup("q3n", max_operators=6)["workers"]}
        self.assertEqual(workers["10.10.0.15:18080"], 4)
        self.assertEqual(workers["10.10.0.12:18080"], 5)
        self.assertEqual(workers["10.10.0.11:18080"], 6)
        self.assertEqual(nes_oss.query_sources("SELECT * FROM bids INNER JOIN auctions ON a = b", ["bids", "auctions", "persons"]),
                         {"bids", "auctions"})

    def test_max_operators(self):
        self.assertEqual(nes_oss.resolve_max_operators(5, {"nes_max_operators": 3}), 5)
        self.assertEqual(nes_oss.resolve_max_operators(None, {"nes_max_operators": 3}), 3)
        self.assertEqual(nes_oss.resolve_max_operators(None, {}), 10000)


class OssExperimentFileTests(unittest.TestCase):
    def test_oss_experiments(self):
        experiments = load_experiments(str(ROOT / "exp_management/experiments.oss.yml"), suffix="e2c")
        systems = {e.system for e in experiments}
        self.assertEqual(systems, {"flink", "nes_oss"})
        queries = {e.query for e in experiments if e.system == "nes_oss"}
        self.assertEqual(queries, {"q1", "q2", "q3n", "q4n", "q8"})
        for e in experiments:
            if e.system == "flink":
                self.assertIn(e.placement_method, ("", "TOP_DOWN", "BOTTOM_UP"), e.name)
                self.assertTrue((ROOT / "exp_management/queries/flink" / f"{e.query}.sql").exists(), e.query)


class MultiSourceTests(unittest.TestCase):
    """Split topologies run the auctions generator on its own machine (src_auctions -> N4)."""

    SPLIT = ROOT / "config/topologies/edge-to-cloud.json"

    def test_streams_map_to_their_source_machine(self):
        from cli.experiment import stream_source_nodes

        topo = json.loads(self.SPLIT.read_text())
        sources = [n["id"] for n in topo["nodes"] if n["node_type"] == "source"]
        self.assertEqual(sorted(sources), ["src", "src_auctions"])
        self.assertEqual(
            stream_source_nodes(topo["edges"], sources, "src"),
            {"bids": "src", "auctions": "src_auctions", "persons": "src"},
        )
        unsplit = json.loads(E2C.read_text())
        self.assertEqual(set(stream_source_nodes(unsplit["edges"], ["src"], "src").values()), {"src"})

    def test_a_stream_cannot_come_from_two_machines(self):
        from cli.experiment import stream_source_nodes

        edges = [
            {"source": "src", "target": "N5", "streams": ["bids"]},
            {"source": "src_auctions", "target": "N4", "streams": ["bids"]},
        ]
        with self.assertRaises(ValueError):
            stream_source_nodes(edges, ["src", "src_auctions"], "src")

    def test_nes_sources_read_from_their_machine(self):
        topo = json.loads(self.SPLIT.read_text())
        addresses = {n["id"]: n["address"] for n in topo["nodes"]}
        workers = {n["id"]: n["address"] for n in topo["nodes"] if n["node_type"] == "compute"}
        sources = ["src", "src_auctions"]
        setup = yaml.safe_load(nes_oss.build_setup(
            query="q8",
            edges=[(e["source"], e["target"]) for e in topo["edges"]],
            workers=workers,
            src=("src", addresses["src"]),
            snk=("snk", addresses["snk"]),
            max_operators=6,
            source_attachment=nes_oss.source_attachment(topo["edges"], sources, list(workers)),
            source_hosts={"bids": addresses["src"], "persons": addresses["src"], "auctions": addresses["src_auctions"]},
            queries_dir=QUERIES,
        ))
        by_logical = {s["logical"]: s for s in setup["physical"]}
        self.assertEqual(by_logical["auctions"]["source_config"]["socket_host"], addresses["src_auctions"])
        self.assertEqual(by_logical["auctions"]["host"], f"{addresses['N4']}:18080")
        self.assertEqual(by_logical["bids"]["source_config"]["socket_host"], addresses["src"])
        self.assertEqual(by_logical["bids"]["host"], f"{addresses['N5']}:18080")

    def test_flink_sql_sources_read_from_their_machine(self):
        from cli.experiment import _rewrite_sql_tcp_source_hosts

        sql = (ROOT / "exp_management/queries/flink/setup.sql").read_text()
        out, count = _rewrite_sql_tcp_source_hosts(sql, {10000: "10.0.0.1", 10001: "10.0.0.2", 10002: "10.0.0.1"})
        self.assertEqual(count, 3)
        self.assertIn("'host' = '10.0.0.2',\n        'port' = '10001'", out)
        self.assertNotIn("10.10.0.16", out)
