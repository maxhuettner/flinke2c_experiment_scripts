"""Summarize placement benchmark results.

Per (topology, query, sources, strategy): median placement time over the reps (with min/max), the BFS reachability
share, ILP model build / solve time and solver status, and the placement quality as hop cost relative to NES's ILP
placement of the same case.

Usage: python analyze.py <results.jsonl> [--csv summary.csv]
"""

from __future__ import annotations

import argparse
import json

import pandas as pd


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("results")
    parser.add_argument("--csv")
    parser.add_argument("--common", action="store_true",
                        help="only cases (topology, query, sources) that every strategy placed in every rep")
    args = parser.parse_args()
    runs = pd.DataFrame([json.loads(line) for line in open(args.results)])
    runs["ok"] = runs["ok"].fillna(False).astype(bool)
    keys = ["topology", "workers", "degree", "edges", "query", "sources", "strategy"]
    for col in ["workers", "degree", "edges", "sources"]:
        runs[col] = runs[col].astype(int)

    def summarize(group: pd.DataFrame) -> pd.Series:
        ok = group[group.ok]
        return pd.Series({
            "reps": len(group),
            "failed": int((~group.ok).sum()),
            "error": next((e for e in group.get("error", pd.Series(dtype=object)).dropna()), ""),
            "total_ms": ok.total_ms.median() if len(ok) else float("nan"),
            "total_ms_min": ok.total_ms.min() if len(ok) else float("nan"),
            "total_ms_max": ok.total_ms.max() if len(ok) else float("nan"),
            "reach_ms": ok.reachability_ms.median() if len(ok) else float("nan"),
            "build_ms": ok.model_build_ms.median() if len(ok) else float("nan"),
            "solve_ms": ok.solve_ms.median() if len(ok) else float("nan"),
            "status": ",".join(sorted(set(ok.status.dropna()) - {""})),
            "variables": ok.variables.max() if len(ok) else 0,
            "constraints": ok.constraints.max() if len(ok) else 0,
            "hop_cost": ok.hop_cost.median() if len(ok) else float("nan"),
            "hop_cost_varies": bool(ok.hop_cost.nunique() > 1),
        })

    summary = runs.groupby(keys).apply(summarize, include_groups=False).reset_index()
    case_keys = [k for k in keys if k != "strategy"]
    if args.common:
        strategies = summary.strategy.nunique()
        good = summary[summary.failed == 0].groupby(case_keys).strategy.nunique()
        good = good[good == strategies].reset_index()[case_keys]
        dropped = summary.drop_duplicates(case_keys).shape[0] - len(good)
        summary = summary.merge(good, on=case_keys)
        print(f"--common: {len(good)} cases that every strategy placed, {dropped} dropped\n")
    ilp = summary[summary.strategy == "ILP"][case_keys + ["hop_cost"]]
    summary = summary.merge(ilp.rename(columns={"hop_cost": "ilp_hop_cost"}), on=case_keys, how="left")
    summary["vs_ilp"] = summary.hop_cost / summary.ilp_hop_cost  # 1.0 = as good as NES's ILP on its own objective

    pd.set_option("display.width", 250)
    pd.set_option("display.max_rows", 1000)
    cols = ["topology", "query", "sources", "strategy", "failed", "total_ms", "total_ms_min", "total_ms_max", "reach_ms",
            "build_ms", "solve_ms", "status", "variables", "constraints", "hop_cost", "vs_ilp", "error"]
    print(summary[cols].round(2).to_string(index=False))

    # Compact view: median placement time per strategy and topology (over queries and source counts).
    print("\nMedian placement time [ms] per topology and strategy (over queries and source counts; failed runs excluded):")
    pivot = summary.pivot_table(index=["workers", "degree", "edges"], columns="strategy", values="total_ms", aggfunc="median")
    print(pivot.round(2).to_string())
    print("\nHop cost relative to NES's ILP (1.0 = same; < 1 better, > 1 worse), median / min / max over cases:")
    print(summary.groupby("strategy").vs_ilp.agg(["median", "min", "max", "count"]).round(3).to_string())
    print("\nILP solver status over cases (Optimal = within the 1 % gap; Time limit reached = stopped after 5 s):")
    print(summary[summary.strategy == "ILP"].status.value_counts().to_string())
    print("\nFailed or timed-out cases per strategy:")
    print(summary.groupby("strategy").failed.apply(lambda f: int((f > 0).sum())).to_string())
    if args.csv:
        summary.to_csv(args.csv, index=False)


if __name__ == "__main__":
    main()
