"""Progress of a `sim experiment` run, written to .sim/progress.json, and its ETA.

The run records when each experiment and each repetition starts and when each experiment ends. `sim status` (local)
and `sim remote status` (a run on another machine) read the file and estimate the remaining time from the experiments
that are done, so the estimate includes everything an experiment does besides its repetitions (cluster start, log
download, ...).
"""

import json
import os
import socket
import sys
import time
from pathlib import Path
from statistics import mean
from typing import Optional

PROGRESS_FILE = Path(".sim/progress.json")


class Progress:
    """Writes the progress of one run. Every update rewrites the file atomically (readers never see half a file)."""

    def __init__(self, experiments: list, topology_file: str, path: Path = PROGRESS_FILE):
        self.path = path
        self.state = {
            "pid": os.getpid(),
            "host": socket.gethostname(),
            "argv": sys.argv[1:],
            "topology": topology_file,
            "status": "running",
            "started": time.time(),
            "updated": time.time(),
            "experiments": [
                {
                    "name": e.name, "query": e.query, "system": e.system, "variant": e.variant,
                    "reps": e.repetitions, "state": "pending", "started": None, "finished": None, "rep_starts": [],
                }
                for e in experiments
            ],
        }
        self._current: Optional[dict] = None
        self._write()

    def start_experiment(self, name: str) -> None:
        self._current = next(e for e in self.state["experiments"] if e["name"] == name)
        self._current.update(state="running", started=time.time(), finished=None, rep_starts=[])
        self._write()

    def start_repetition(self) -> None:
        if self._current is not None:
            self._current["rep_starts"].append(time.time())
            self._write()

    def finish_experiment(self, ok: bool = True) -> None:
        if self._current is not None:
            self._current.update(state="done" if ok else "failed", finished=time.time())
            self._current = None
            self._write()

    def finish(self, status: str) -> None:
        if self._current is not None:
            self.finish_experiment(ok=False)
        self.state["status"] = status
        self._write()

    def _write(self) -> None:
        self.state["updated"] = time.time()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, indent=1))
        tmp.replace(self.path)


# The run in progress (set by run_experiments), so the repetition loops can report without passing it around.
current: Optional[Progress] = None


def repetition_started() -> None:
    if current is not None:
        current.start_repetition()


# --- ETA ---------------------------------------------------------------------------------------------------------


def _engine(system: str) -> str:
    return "nes" if system.startswith("nes") else system


def per_rep_estimate(experiments: list[dict], exp: dict) -> Optional[float]:
    """Seconds per repetition of `exp` (incl. its share of the experiment's setup), from the finished experiments:
    the same query on the same engine, else the same query, else the same engine, else all of them."""
    done = [e for e in experiments if e["state"] == "done" and e["finished"] and e["reps"]]
    for match in (
        lambda e: e["query"] == exp["query"] and _engine(e["system"]) == _engine(exp["system"]),
        lambda e: e["query"] == exp["query"],
        lambda e: _engine(e["system"]) == _engine(exp["system"]),
        lambda e: True,
    ):
        same = [(e["finished"] - e["started"]) / e["reps"] for e in done if match(e)]
        if same:
            return mean(same)
    return None


def remaining_seconds(state: dict, now: Optional[float] = None) -> Optional[float]:
    """Estimated seconds until the run is done; None while nothing is known to estimate from."""
    now = time.time() if now is None else now
    exps = state["experiments"]
    total = 0.0
    for e in exps:
        if e["state"] in ("done", "failed"):
            continue
        if e["state"] == "running":
            reps_done = max(len(e["rep_starts"]) - 1, 0)
            if reps_done:
                # This experiment's own pace: time to the start of its last repetition over the repetitions before.
                per_rep = (e["rep_starts"][-1] - e["started"]) / reps_done
            else:
                per_rep = per_rep_estimate(exps, e)
                if per_rep is None:
                    return None
            total += max(per_rep * e["reps"] - (now - e["started"]), 0.0)
        else:
            per_rep = per_rep_estimate(exps, e)
            if per_rep is None:
                return None
            total += per_rep * e["reps"]
    return total


def _fmt_duration(seconds: float) -> str:
    seconds = int(seconds)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h}h{m:02d}m" if h else f"{m}m{s:02d}s"


def format_status(state: dict, now: Optional[float] = None, alive: Optional[bool] = None) -> str:
    """A human-readable summary: overall progress, the running experiment and the ETA."""
    now = time.time() if now is None else now
    exps = state["experiments"]
    done = sum(e["state"] == "done" for e in exps)
    failed = [e["name"] for e in exps if e["state"] == "failed"]
    reps_total = sum(e["reps"] for e in exps)
    reps_done = sum(e["reps"] if e["state"] in ("done", "failed") else max(len(e["rep_starts"]) - 1, 0)
                    for e in exps)
    status = state["status"]
    if status == "running" and alive is False:
        status = "died (the process is gone without finishing)"
    lines = [
        f"Run on {state['host']} (pid {state['pid']}): {status}",
        f"  command    : sim {' '.join(state['argv'])}",
        f"  started    : {time.strftime('%Y-%m-%d %H:%M', time.localtime(state['started']))}"
        f"  ({_fmt_duration(now - state['started'])} ago)",
        f"  experiments: {done}/{len(exps)} done   repetitions: {reps_done}/{reps_total}",
    ]
    running = next((e for e in exps if e["state"] == "running"), None)
    if running and state["status"] == "running":
        rep = len(running["rep_starts"])
        lines.append(f"  current    : {running['name']}  rep {rep}/{running['reps']}"
                     f"  ({_fmt_duration(now - running['started'])} in)")
    if failed:
        lines.append(f"  failed     : {', '.join(failed)}")
    if state["status"] == "running" and alive is not False:
        left = remaining_seconds(state, now)
        if left is None:
            lines.append("  ETA        : unknown until the first experiment finishes")
        else:
            lines.append(f"  ETA        : {_fmt_duration(left)} left, done around "
                         f"{time.strftime('%a %H:%M', time.localtime(now + left))}")
    elif state["status"] != "running":
        lines.append(f"  finished   : {time.strftime('%Y-%m-%d %H:%M', time.localtime(state['updated']))}")
    return "\n".join(lines)


def load(path: Path = PROGRESS_FILE) -> Optional[dict]:
    try:
        return json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return None
