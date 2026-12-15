import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import click
import yaml

import cli.__main__ as sim
from cli.experiment import (
    ExperimentSpec, experiment_output_dir, load_experiments, placement_label, select_experiments, topology_short_name,
)

ROOT = Path(__file__).resolve().parents[1]
TOPOS = ROOT / "config/topologies"
OSS = ROOT / "exp_management/experiments.oss.yml"


class MatrixTests(unittest.TestCase):
    def test_matrix_expands_queries_times_variants(self):
        exps = load_experiments(str(OSS), suffix="wans")
        self.assertEqual(len(exps), 5 * 6 + 2 * 3)  # q5, q7n: Flink variants only
        e = next(e for e in exps if e.name == "flinke2c_td_q3n_wans")
        reps = yaml.safe_load(OSS.read_text())["repetitions"]
        self.assertEqual((e.system, e.query, e.placement_method, e.repetitions), ("flink", "q3n", "TOP_DOWN", reps))
        self.assertEqual(e.graphml_file, "")  # flinke2c uses <topology stem>.graphml

    def test_output_dir_is_topology_query_variant(self):
        exps = {e.name: e for e in load_experiments(str(OSS), suffix="e2c")}
        base = Path("results")
        self.assertEqual(experiment_output_dir(base, exps["flinke2c_td_q1_e2c"]), base / "e2c" / "q1" / "flinke2c_td")
        self.assertEqual(experiment_output_dir(base, exps["nes_oss_q4n_e2c"]), base / "e2c" / "q4n" / "nes_oss")
        legacy = ExperimentSpec(name="old_exp", query="q1")
        self.assertEqual(experiment_output_dir(base, legacy), base / "old_exp")

    def test_variant_query_restrictions_and_legacy_list(self):
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write(
                "repetitions: 2\nqueries: [q1, q5]\n"
                "systems:\n  flink: {system: flink}\n  nes_oss: {system: nes_oss, skip_queries: [q5]}\n"
                "experiments:\n  - {name: extra, system: flink, query: q2, repetitions: 7}\n"
            )
        exps = {e.name: e for e in load_experiments(f.name, suffix="x")}
        self.assertEqual(set(exps), {"flink_q1_x", "flink_q5_x", "nes_oss_q1_x", "extra"})
        self.assertEqual((exps["flink_q1_x"].repetitions, exps["extra"].repetitions), (2, 7))

    def test_unknown_setting_is_rejected(self):
        with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
            f.write("queries: [q1]\nsystems:\n  flink: {system: flink, placment_method: TOP_DOWN}\n")
        with self.assertRaises(KeyError):
            load_experiments(f.name)

    def test_filters(self):
        exps = load_experiments(str(OSS), suffix="e2c")
        names = lambda **kw: sorted(e.name for e in select_experiments(exps, **kw))
        self.assertEqual(names(queries=("q3n",), systems=("flinke2c",), placements=("td",)), ["flinke2c_td_q3n_e2c"])
        self.assertEqual(names(queries=("q1",), placements=("ILP",)), ["nes_oss_q1_e2c"])
        self.assertEqual(names(queries=("q1",), placements=("default",)), ["flink_q1_e2c", "nes_oss_q1_e2c"])
        self.assertEqual(len(names(systems=("flink",))), 21)          # engine: flink + flinke2c, 7 queries
        self.assertEqual(names(queries=("q5",), systems=("nes_oss",)), [])  # Flink-only query
        self.assertEqual(len(names(systems=("bfs",), queries=("q8",))), 4)
        self.assertEqual(names(names=("nes_oss_bu_q4n_*",)), ["nes_oss_bu_q4n_e2c"])
        self.assertEqual(placement_label(next(e for e in exps if e.name == "flink_q1_e2c")), "DEFAULT")

    def test_short_names(self):
        self.assertEqual(topology_short_name(str(TOPOS / "wan.json")), "wan")
        self.assertEqual(topology_short_name(str(TOPOS / "edge-heavy-unsplit.json")), "eh_unsplit")
        self.assertEqual(topology_short_name(str(TOPOS / "1.json")), "1")


class DeployedTopologyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.patch = mock.patch.object(sim, "DEPLOYED_TOPOLOGY", self.tmp / "deployed-topology.json")
        self.patch.start()

    def tearDown(self):
        self.patch.stop()

    def test_unsplit_runs_on_split_deployment_but_not_vice_versa(self):
        sim._record_deployed_topology(str(TOPOS / "wan.json"))
        self.assertEqual(sim._resolve_topology(None), str(TOPOS / "wan.json"))
        self.assertEqual(sim._resolve_topology(str(TOPOS / "wan-unsplit.json")), str(TOPOS / "wan-unsplit.json"))
        with self.assertRaises(click.ClickException):
            sim._resolve_topology(str(TOPOS / "edge-to-cloud-unsplit.json"))
        sim._record_deployed_topology(str(TOPOS / "wan-unsplit.json"))
        problems = sim._deployment_mismatches(str(TOPOS / "wan.json"))
        self.assertEqual(problems, ["node src_auctions is not deployed", "link src_auctions - N4 is not deployed"])

    def test_without_record(self):
        with self.assertRaises(click.ClickException):
            sim._resolve_topology(None)
        self.assertEqual(sim._resolve_topology("x.json"), "x.json")
        with self.assertRaises(click.ClickException):
            sim._destroy_topology(None)
        self.assertEqual(sim._destroy_topology("x.json"), "x.json")

    def test_destroy_uses_the_deployed_topology(self):
        source = self.tmp / "e2c.json"
        source.write_text((TOPOS / "edge-to-cloud.json").read_text())
        sim._record_deployed_topology(str(source))
        self.assertEqual(sim._destroy_topology(None), str(source))
        with self.assertRaises(click.ClickException):
            sim._destroy_topology(str(TOPOS / "wan-unsplit.json"))
        # The source file changed or is gone: fall back to the copy 'sim setup' recorded.
        source.unlink()
        self.assertEqual(sim._destroy_topology(None), str(sim.DEPLOYED_TOPOLOGY))
        self.assertEqual(len(sim.load_topology(sim._destroy_topology(None)).nodes),
                         len(sim.load_topology(str(TOPOS / "edge-to-cloud.json")).nodes))


if __name__ == "__main__":
    unittest.main()


class ResumeTests(unittest.TestCase):
    def test_complete_only_when_every_repetition_has_its_sink_timing_file(self):
        from cli.experiment import ExperimentSpec, experiment_complete

        with tempfile.TemporaryDirectory() as d:
            base = Path(d)
            exp = ExperimentSpec(name="nes_oss_q4n_eh", query="q4n", repetitions=3, variant="nes_oss", topology="eh")
            sink = base / "eh/q4n/nes_oss/snk/sink/nes_oss_q4n_eh"
            self.assertFalse(experiment_complete(base, exp))
            sink.mkdir(parents=True)
            for i in range(2):
                (sink / f"time_nes_oss_q4n_eh_{i}.csv").write_text("x")
            self.assertFalse(experiment_complete(base, exp))  # failed in repetition 3
            (sink / "time_nes_oss_q4n_eh_2.parquet").write_text("x")
            self.assertTrue(experiment_complete(base, exp))
