import tempfile
import unittest
from pathlib import Path
from unittest import mock

from cli import progress
from cli.experiment import ExperimentSpec


def exp(name, query, system, reps, state="pending", started=None, finished=None, rep_starts=()):
    return {"name": name, "query": query, "system": system, "variant": name, "reps": reps, "state": state,
            "started": started, "finished": finished, "rep_starts": list(rep_starts)}


class EtaTests(unittest.TestCase):
    def test_unknown_before_anything_finished(self):
        state = {"experiments": [exp("a", "q1", "flink", 2, "running", started=0, rep_starts=[5])]}
        self.assertIsNone(progress.remaining_seconds(state, now=10))

    def test_running_experiment_uses_its_own_pace(self):
        # 2 of 4 reps done in 200 s (rep 3 started at 200): 100 s per rep, 400 s total, 250 s elapsed.
        state = {"experiments": [exp("a", "q1", "flink", 4, "running", started=0, rep_starts=[10, 100, 200])]}
        self.assertAlmostEqual(progress.remaining_seconds(state, now=250), 150)

    def test_pending_experiments_use_the_closest_finished_match(self):
        state = {"experiments": [
            exp("flink_q1", "q1", "flink", 2, "done", started=0, finished=100),      # 50 s/rep for q1 on flink
            exp("nes_q1", "q1", "nes_oss", 2, "done", started=100, finished=140),    # 20 s/rep for q1 on nes
            exp("flinke2c_q1", "q1", "flink", 3),                                    # same query + engine: 150
            exp("nes_td_q1", "q1", "nes_oss", 1),                                    # same query + engine: 20
            exp("flink_q2", "q2", "flink", 2),                                       # same engine: 100
        ]}
        self.assertAlmostEqual(progress.remaining_seconds(state, now=140), 150 + 20 + 100)

    def test_progress_file_records_the_run(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "progress.json"
            exps = [ExperimentSpec(name="a", query="q1", repetitions=2), ExperimentSpec(name="b", query="q2")]
            with mock.patch("time.time", side_effect=[0, 0, 0] + list(range(1, 100))):
                p = progress.Progress(exps, "t.json", path=path)
                p.start_experiment("a")
                p.start_repetition()
                p.start_repetition()
                p.finish_experiment()
                p.start_experiment("b")
                p.finish("interrupted")
            state = progress.load(path)
            self.assertEqual([e["state"] for e in state["experiments"]], ["done", "failed"])
            self.assertEqual(len(state["experiments"][0]["rep_starts"]), 2)
            self.assertEqual(state["status"], "interrupted")
            self.assertIn("experiments: 1/2 done", progress.format_status(state, now=100))


if __name__ == "__main__":
    unittest.main()
