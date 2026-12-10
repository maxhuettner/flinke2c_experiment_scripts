"""Run the placement benchmark: nes-cli dump on every generated setup, `reps` times, collecting the PLACEMENT_BENCH lines.

nes-cli prints one PLACEMENT_BENCH line (placement timings, solver details, hop cost) per placement when
NES_PLACEMENT_BENCH is set (nes-query-optimizer/src/Phases/OperatorPlacer.cpp). Every run gets a fresh nes-cli state
directory. Reps are interleaved (rep 0 of all cases, then rep 1, ...), so drift of the machine spreads over all cases.

Usage:
  python run_bench.py <setups_dir> <results.jsonl> --reps 3 --timeout 300 \\
      --docker-image nebulastream/nes-development:<hash> --nes-cli <nebulastream>/build-release/nes-frontend/nebucli/nes-cli
  (without --docker-image, --nes-cli is run directly)
"""

from __future__ import annotations

import argparse
import csv
import json
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPT = r"""#!/bin/bash
set -u
setups={setups}; out={raw}; cli={cli}; timeout_s={timeout}
work=$(mktemp -d)
: > "$out"
for rep in $(seq 0 $(({reps} - 1))); do
  for case in {cases}; do
    mkdir -p "$work/state"
    NES_PLACEMENT_BENCH=1 XDG_STATE_HOME="$work/state" timeout "$timeout_s" "$cli" -s "$setups/$case.yaml" dump > /dev/null 2> "$work/err"
    code=$?
    line=$(grep -m1 '^PLACEMENT_BENCH ' "$work/err" | cut -d' ' -f2-)
    [ -z "$line" ] && line=null
    echo "{{\"case\":\"$case\",\"rep\":$rep,\"exit\":$code,\"bench\":$line}}" >> "$out"
    rm -rf "$work/state"
  done
  echo "rep $rep done" >&2
done
rm -rf "$work"
"""


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("setups", type=Path)
    parser.add_argument("results", type=Path)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=300, help="seconds per nes-cli run")
    parser.add_argument("--nes-cli", required=True)
    parser.add_argument("--docker-image")
    parser.add_argument("--platform", default="linux/arm64")
    parser.add_argument("--filter", default="", help="only cases containing this string")
    args = parser.parse_args()

    setups = args.setups.resolve()
    with open(setups / "manifest.csv") as f:
        manifest = {row["case"]: row for row in csv.DictReader(f)}
    cases = [c for c in manifest if args.filter in c]
    raw = setups / "raw.jsonl"
    script = SCRIPT.format(setups=shlex.quote(str(setups)), raw=shlex.quote(str(raw)), cli=shlex.quote(args.nes_cli),
                           timeout=args.timeout, reps=args.reps, cases=" ".join(shlex.quote(c) for c in cases))
    script_path = setups / "run.sh"
    script_path.write_text(script)
    print(f"{len(cases)} cases x {args.reps} reps", file=sys.stderr)

    if args.docker_image:
        cli_dir = str(Path(args.nes_cli).resolve().parents[3])  # the nebulastream checkout with build-release
        command = ["docker", "run", "--rm", "--platform", args.platform, "-v", f"{cli_dir}:{cli_dir}",
                   "-v", f"{setups}:{setups}", args.docker_image, "bash", str(script_path)]
    else:
        command = ["bash", str(script_path)]
    subprocess.run(command, check=True)

    # Join with the manifest; one flat JSON object per run.
    args.results.parent.mkdir(parents=True, exist_ok=True)
    with open(raw) as f, open(args.results, "w") as out:
        for line in f:
            run = json.loads(line)
            bench = run.pop("bench") or {}
            if run["exit"] == 124:
                bench.setdefault("error", "timeout")
            out.write(json.dumps({**manifest[run["case"]], **run, **bench}) + "\n")
    print(f"results in {args.results}", file=sys.stderr)


if __name__ == "__main__":
    main()
