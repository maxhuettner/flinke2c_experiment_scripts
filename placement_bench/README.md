# Placement benchmark: BFS placement vs. NES's ILP placement

Measures how long operator placement takes and how good the placements are, for FlinkE2C's BFS placement
(`BFS_TOP_DOWN`, `BFS_BOTTOM_UP`) and NebulaStream's default ILP placement, on topologies of growing size.
No cluster is needed: placement runs inside `nes-cli dump`, which plans a query against a setup file without
contacting any worker.

## Strategies

| Name       | NES optimizer setting                                          | What it is                                          |
|------------|----------------------------------------------------------------|-----------------------------------------------------|
| `ILP`      | `placement_strategy: ILP`                                      | NES default: HiGHS, 5 s time limit, 1 % MIP gap     |
| `BFS_TD`   | `placement_strategy: BFS_TOP_DOWN`                             | BFS placement, starting at the sink                 |
| `BFS_BU`   | `placement_strategy: BFS_BOTTOM_UP`                            | BFS placement, starting at the sources              |

Planned: an ODP-style optimal ILP (Cardellini et al., DEBS 2016) with a cost model (operator costs, selectivities,
node speeds, link latency/bandwidth) as the optimal baseline.

## What is measured

With `NES_PLACEMENT_BENCH` set, nes-cli prints one `PLACEMENT_BENCH {json}` line per placement
(`nes-query-optimizer/src/Phases/OperatorPlacer.cpp`):

- `total_ms`: the whole placement call (`steady_clock`, inside the process: no process or container start-up).
- `reachability_ms` (BFS): computing the reachability sets R. The paper computes R once per topology; NES computes it
  per call, so `total_ms - reachability_ms` is the per-query cost with R precomputed.
- `model_build_ms`, `solve_ms`, `status`, `objective`, `mip_gap`, `variables`, `constraints` (ILP).
- `hop_cost`: placement quality on the ILP's own objective, computed the same way for every strategy: for every
  operator, the hops from each source below it to the operator's worker, summed up. The ILP minimizes the same sum
  with path lengths in nodes (hops + 1 per operator/source pair), so within its 1 % gap the ILP has the minimal
  `hop_cost`. `vs_ilp = hop_cost / hop_cost(ILP)` of the same case; 1.0 is as good as NES's ILP. This objective is a
  proxy: the cluster runs showed that throughput depends on CPU of weak nodes and data volume, which neither
  strategy models (that is what the ODP baseline adds).
- Failed placements are recorded with `ok: false` and the error (e.g. the BFS greedy finding no feasible worker).

## Topologies

`gen_setups.py` generates layered edge-to-cloud DAGs: four tiers from the edge to the cloud with ~50/25/15/10 % of
the workers; every worker links to `degree` random workers of the next tier; every cloud worker links to the sink
worker. Each logical source (bids, auctions, persons) gets `sources` physical sources on distinct edge workers.
`max_operators` per worker is `capacity`. The real `edge-to-cloud` topology of network_sim is included as `e2c`
(single source, the per-query `nes_max_operators` of the cluster runs) as a sanity check.

## Running

Needs the NES build with the benchmark instrumentation (nebulastream branch `fe2c-connector`: `PlacementStats.hpp`,
the timing in `OperatorPlacer.cpp`, `BFSPlacement.cpp` and `BottomUpPlacement.cpp`).

```bash
cd /Users/max/dev/work/network_sim
venv/bin/python placement_bench/gen_setups.py placement_bench/configs/smoke.yml placement_bench/setups/smoke

# locally, in the NES development container with the local build-release
cd /Users/max/dev/work/nebulastream
HASH=$(bash scripts/hash_dependencies.sh | tail -1)
/Users/max/dev/work/network_sim/venv/bin/python /Users/max/dev/work/network_sim/placement_bench/run_bench.py \
    /Users/max/dev/work/network_sim/placement_bench/setups/smoke \
    /Users/max/dev/work/network_sim/placement_bench/results/smoke_local.jsonl \
    --reps 3 --timeout 150 --docker-image nebulastream/nes-development:$HASH \
    --nes-cli $PWD/build-release/nes-frontend/nebucli/nes-cli

/Users/max/dev/work/network_sim/venv/bin/python /Users/max/dev/work/network_sim/placement_bench/analyze.py \
    /Users/max/dev/work/network_sim/placement_bench/results/smoke_local.jsonl
```

For the numbers in the paper, run on an otherwise idle server (e.g. zs08, which only the on-prem topology uses), always
on the same machine. Without `--docker-image`, `run_bench.py` runs `--nes-cli` directly.

## Caveats

- One process per placement: timings are of a cold run (no warm caches across placements).
- The ILP's model building enumerates all topology paths (`NetworkTopology::findPaths`) for its connectivity constraints
  and objective; on dense topologies that dominates its time. This is NES's implementation, measured as is.
- The BFS greedy can fail where the ILP finds a placement (joins whose inputs come from different edge workers need a
  worker that all inputs reach; the greedy may have filled those workers already). Reported as failures.
