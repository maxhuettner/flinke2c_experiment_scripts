# Queries for OSS NebulaStream (`system: nes_oss`)

NES version: branch `fe2c-connector` of the OSS NebulaStream repository, based on `origin/main` `ac7c61af54`, plus
- the FE2C connectors: TCP source option `FRAMING = 'LENGTH_PREFIX'`, FE2C input formatter, FE2C output formatter;
- `patches/0001-paged-vector-varsized-buffers.patch` (needed for q8, explained in the patch).

Images: `maxhue/nes-oss-worker` (compute nodes) and `maxhue/nes-oss-cli` (sink node), amd64 and arm64.

## Files

- `setup.yaml`: the three sources with the same full schemas as `../flink/setup.sql`.
- `<query>.yaml`: the query and its sink schema. `cli/nes_oss.py` combines both with the topology into the nes-cli
  setup file (placement of sources and sink, workers, `max_operators`).

## Queries

All queries compute the same results as the Flink query of the same name (checked row by row against Flink, locally on
one node and on a 5-worker cluster shaped like edge-to-cloud).

| Query | Status on NES |
|-------|---------------|
| q1, q2, q8 | same query as Flink |
| q3n, q4n | windowed variants (24 h windows) of q3 and q4, which Flink runs too: NES has no unwindowed joins |
| q5 | wrong results: NES breaks joins whose inputs come from the same source (bids with an aggregate of bids) |
| q7n | windowed variant of q7, wrong results for the same reason as q5 |

## Settings (see `cli/nes_oss.py` and `configs/flink/query_config.yml`)

- Memory per worker: as Flink's taskmanager (`_worker_memory_mb`), as container limit and NES memory budget.
- CPU per worker: the same `--cpus` cap from the topology's `speed` as Flink.
- Worker threads: `num_task_slots` of the query (Flink's slots per taskmanager), or `nes_worker_threads`.
- `nes_max_operators`: operator cap per worker, the analogue of Flink's slot limit, chosen so that each node gets a
  similar share of the query as under Flink (formula in `query_config.yml`). Without a cap, NES places everything on
  the worker next to the source.
- Engine: 256 KiB operator buffers, 512 B pages, no tuple-buffer inlining, 80 % of the memory for operator state.
