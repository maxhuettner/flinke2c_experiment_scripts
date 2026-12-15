import asyncio
import unittest
from unittest import mock

from cli import experiment

ERR = ("Remote command failed (exit 1): 'docker run ... start'\nstdout: \nstderr: Error: 1 query/queries failed: "
       "the wait timed out: query 2 did not reach Running within 15s (state Started)\n")


class SlowStartTests(unittest.TestCase):
    def test_waits_for_a_query_that_misses_nes_clis_15s(self):
        states = iter(["Started", "Running"])
        with mock.patch.object(experiment, "_run", side_effect=RuntimeError(ERR)), \
                mock.patch.object(experiment, "_nes_oss_query_state", side_effect=lambda *a: next(states)), \
                mock.patch.object(experiment.asyncio, "sleep", new=mock.AsyncMock()):
            self.assertEqual(asyncio.run(experiment._nes_oss_start_query(None, "/h")), "2")

    def test_a_failed_query_still_fails(self):
        with mock.patch.object(experiment, "_run", side_effect=RuntimeError(ERR)), \
                mock.patch.object(experiment, "_nes_oss_query_state", side_effect=lambda *a: "Failed"), \
                mock.patch.object(experiment.asyncio, "sleep", new=mock.AsyncMock()):
            with self.assertRaises(experiment.NesOssStartTimeout) as ctx:
                asyncio.run(experiment._nes_oss_start_query(None, "/h"))
            self.assertEqual(ctx.exception.query_id, "2")  # the runner stops it and retries the repetition

    def test_other_errors_are_not_swallowed(self):
        with mock.patch.object(experiment, "_run", side_effect=RuntimeError("connection refused")):
            with self.assertRaisesRegex(RuntimeError, "connection refused"):
                asyncio.run(experiment._nes_oss_start_query(None, "/h"))

    def test_normal_start_returns_the_printed_id(self):
        with mock.patch.object(experiment, "_run", new=mock.AsyncMock(return_value="7\n")):
            self.assertEqual(asyncio.run(experiment._nes_oss_start_query(None, "/h")), "7")


if __name__ == "__main__":
    unittest.main()
