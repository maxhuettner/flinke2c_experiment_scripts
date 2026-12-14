# Network Sim Experiments

Run all commands from the repository root.

## Install

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e .
```

Also needed locally: `terraform`, `ansible-playbook`, `ssh`, `rsync`, `docker`.

## Environment

```bash
export SSH_KEY_PATH=~/.ssh/id_ed25519
export ANSIBLE_SSH_KEY_PATH=~/.ssh/id_ed25519
export ANSIBLE_CLOUD_SSH_USER=ubuntu
export AWS_REGION=eu-central-1
```

For on-prem nodes, check the hosts in `exp_management/ansible/inventory/onprem.yml`.

## Commands

```bash
sim setup -f <topology.json>
sim experiment -f <topology.json> -e <experiments.yml> -o results/<name>
```

If the source data is already on the remote nodes, add `--skip-data-upload`:

```bash
sim experiment -f <topology.json> -e <experiments.yml> -o results/<name> --skip-data-upload
```

Tear down cloud nodes afterwards:

```bash
sim destroy -f <topology.json>
```

## Examples

### On-Prem

```bash
sim setup -f config/topologies/on-prem.json
sim experiment -f config/topologies/on-prem.json -e exp_management/experiments.on_prem.yml -o results/on_prem
```

### Edge-to-Cloud

```bash
sim setup -f config/topologies/edge-to-cloud.json
sim experiment -f config/topologies/edge-to-cloud.json -e exp_management/experiments.e2c.yml -o results/e2c
sim destroy -f config/topologies/edge-to-cloud.json
```

### Cloud

```bash
sim setup -f config/topologies/cloud.json
sim experiment -f config/topologies/cloud.json -e exp_management/experiments.cloud.yml -o results/cloud
sim destroy -f config/topologies/cloud.json
```

### Edge-Heavy

```bash
sim setup -f config/topologies/edge-heavy.json
sim experiment -f config/topologies/edge-heavy.json -e exp_management/experiments.edge_heavy.yml -o results/edge_heavy
sim destroy -f config/topologies/edge-heavy.json
```

## Notes

- `sim setup` provisions cloud machines if needed, generates the Ansible inventory and runs Ansible.
- `sim experiment` uploads `exp_management/source_data/` before the first run unless `--skip-data-upload` is set.
- Logs go to `<output-dir>/<experiment-name>/` for an explicit `experiments:` list, and to
  `<output-dir>/<topology>/<query>/<system>/` (e.g. `results/e2c/q1/flinke2c_td/`) for a matrix file with `queries:` and
  `systems:` such as `experiments.oss.yml`. The files inside keep the full experiment name (`flinke2c_td_q1_e2c`).
- Per-query settings such as `num_task_slots` are in `exp_management/configs/flink/query_config.yml` and can be overridden in the experiment YAML.
