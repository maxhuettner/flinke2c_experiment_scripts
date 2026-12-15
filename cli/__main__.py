"""Network-sim experiment environment manager.

Usage (after `pip install -e .`):

    sim setup      -f config/topologies/1.json
    sim destroy    [-f config/topologies/1.json]
    sim run        -f config/topologies/1.json -c "uname -a"
    sim run        -f config/topologies/1.json -c "ping -c3 10.10.10.3" -n a -n b
    sim experiment [-f config/topologies/edge-to-cloud.json] \\
                   -e exp_management/experiments.oss.yml \\
                   [-q q3n] [-s flinke2c] [-p TD] [--dry-run] [-o results/] [--skip-data-upload]
                   (-f defaults to the topology the last `sim setup` deployed)

Environment variables (can be placed in .env):
    SSH_KEY_PATH            Private key for SSH/Ansible (default: ~/.ssh/id_ed25519)
    SSH_PUBLIC_KEY_PATH     Public key uploaded to AWS (derived from above if absent)
    SSH_USER                Username for the experiment 'run' command
    SSH_KEY_PASSPHRASE      Passphrase for the private key (optional)
    ANSIBLE_CLOUD_SSH_USER  Username Ansible uses on cloud nodes (default: ubuntu)
    ANSIBLE_SSH_KEY_PATH    Override SSH key path used by Ansible inventory
    AWS_REGION              Override the target AWS region
"""

import asyncio
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

import click
import yaml
from dotenv import load_dotenv

from cli.inventory import write_inventory
from cli.terraform import build_tfvars_by_region, write_tfvars
from cli.topology import load_topology

# Fixed paths, relative to the repo root (run the CLI from there)
TERRAFORM_DIR = Path("resource_management/terraform")
TERRAFORM_REGION_ROOT = TERRAFORM_DIR / ".regions"
TERRAFORM_TFVARS_NAME = "generated.auto.tfvars.json"
TERRAFORM_MODULE_FILES = (
    "main.tf",
    "outputs.tf",
    "provider.tf",
    "variables.tf",
    "versions.tf",
)
ANSIBLE_DIR = Path("exp_management/ansible")
ANSIBLE_INVENTORY = ANSIBLE_DIR / "inventory/generated_hosts.yml"
ANSIBLE_ONPREM = ANSIBLE_DIR / "inventory/onprem.yml"
PROMETHEUS_TEMPLATE = Path("config/prometheus/prometheus.yml.j2")
PROMETHEUS_CONFIG = Path("config/prometheus/prometheus.yml")
# Copy of the topology the last `sim setup` deployed (+ deployed_from / deployed_at), so that later commands can omit -f.
DEPLOYED_TOPOLOGY = Path(".sim/deployed-topology.json")


# Helpers

def _expand(path: str) -> str:
    return str(Path(path).expanduser())


def _read_if_exists(p: Path) -> Optional[str]:
    return p.read_text().strip() if p.exists() else None


REPO_ROOT = Path(__file__).resolve().parents[1]


def _key_path(path: str) -> Path:
    """A key path from the environment; relative paths (e.g. .ssh/network_sim_ed25519, the repo's git-ignored runner
    key) are relative to the repo root, so the same .env works on every machine the repo is copied to."""
    p = Path(path).expanduser()
    return p if p.is_absolute() else REPO_ROOT / p


def _pub_from_priv(priv: str) -> Path:
    p = _key_path(priv)
    return p if p.suffix == ".pub" else Path(str(p) + ".pub")


def _load_ssh_public_key() -> Optional[str]:
    """Try several env-var conventions and fall back to ~/.ssh/id_ed25519.pub."""
    for var in ("SSH_PUBLIC_KEY_PATH", "ANSIBLE_SSH_PUBLIC_KEY_PATH"):
        if p_str := os.environ.get(var):
            if key := _read_if_exists(_key_path(p_str)):
                return key

    for var in ("SSH_KEY_PATH", "ANSIBLE_SSH_KEY_PATH"):
        if priv := os.environ.get(var):
            if key := _read_if_exists(_pub_from_priv(priv)):
                return key

    return _read_if_exists(Path.home() / ".ssh" / "id_ed25519.pub")


def _load_ssh_key_path() -> Optional[str]:
    for var in ("ANSIBLE_SSH_KEY_PATH", "SSH_KEY_PATH"):
        p = os.environ.get(var)
        if p:
            return str(_key_path(p))
    default = Path.home() / ".ssh" / "id_ed25519"
    return str(default) if default.exists() else None


def _run(cmd: list[str], cwd: Optional[Path] = None) -> None:
    result = subprocess.run(cmd, cwd=cwd)
    if result.returncode != 0:
        print(f"Command failed: {' '.join(str(c) for c in cmd)}", file=sys.stderr)
        sys.exit(result.returncode)


def _terraform_workdir(region: str) -> Path:
    safe_region = region.replace("/", "_")
    return TERRAFORM_REGION_ROOT / safe_region


def _ensure_terraform_workdir(region: str) -> Path:
    workdir = _terraform_workdir(region)
    workdir.mkdir(parents=True, exist_ok=True)

    for filename in TERRAFORM_MODULE_FILES:
        source = TERRAFORM_DIR / filename
        target = workdir / filename
        contents = source.read_text()
        if not target.exists() or target.read_text() != contents:
            target.write_text(contents)

    return workdir


def _region_tfvars_path(region: str) -> Path:
    return _terraform_workdir(region) / TERRAFORM_TFVARS_NAME


def _has_terraform_state(workdir: Path) -> bool:
    return any(
        (workdir / filename).exists()
        for filename in ("terraform.tfstate", "terraform.tfstate.backup")
    )


def _existing_terraform_workdir(region: str, region_count: int) -> Path:
    regional = _terraform_workdir(region)
    if _has_terraform_state(regional):
        return regional
    if region_count == 1 and _has_terraform_state(TERRAFORM_DIR):
        return TERRAFORM_DIR
    return regional


def _terraform(workdir: Path, *args: str) -> None:
    _run(["terraform", f"-chdir={workdir}", *args])


def _fetch_terraform_outputs(workdir: Path) -> dict:
    result = subprocess.run(
        ["terraform", f"-chdir={workdir}", "output", "-json"],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        print("terraform output -json failed", file=sys.stderr)
        sys.exit(1)
    return json.loads(result.stdout)


def _prepare_tfvars_by_region(topology_file: str) -> dict[str, dict]:
    """Write per-region Terraform variable files from the topology file."""
    graph = load_topology(topology_file)
    ssh_public_key = _load_ssh_public_key()
    default_region = os.environ.get("AWS_REGION", "eu-central-1")
    try:
        tfvars_by_region = build_tfvars_by_region(
            graph,
            ssh_public_key=ssh_public_key,
            aws_region=default_region,
        )
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc

    for region, tfvars in tfvars_by_region.items():
        _ensure_terraform_workdir(region)
        path = _region_tfvars_path(region)
        write_tfvars(path, tfvars)
        print(f"  wrote {path}")

    return tfvars_by_region


def _has_cloud_instances(tfvars_by_region: dict[str, dict]) -> bool:
    """Return True when any region has EC2 instances to provision."""
    return any((tfvars or {}).get("ec2_instances") for tfvars in tfvars_by_region.values())


def _fetch_all_terraform_outputs(regions: list[str]) -> dict[str, dict]:
    instance_map: dict[str, dict] = {}
    region_count = len(regions)
    for region in regions:
        workdir = _existing_terraform_workdir(region, region_count)
        outputs = _fetch_terraform_outputs(workdir)
        for node_id, meta in outputs.get("instances", {}).get("value", {}).items():
            if node_id in instance_map:
                raise click.ClickException(
                    f"duplicate Terraform output for node {node_id!r} across regions"
                )
            instance_map[node_id] = meta
    return instance_map


def _write_prometheus_config(graph) -> None:
    """Render the local Prometheus config for capsys taskmanager scraping."""
    if not PROMETHEUS_TEMPLATE.exists():
        raise click.ClickException(
            f"Prometheus template not found at {PROMETHEUS_TEMPLATE}"
        )

    taskmanager_ips = [
        attrs["data"].address
        for _, attrs in graph.nodes(data=True)
        if attrs["data"].node_type.lower() == "compute"
    ]
    rendered_targets = "\n".join(
        f'          - "{ip}:9100"'
        for ip in taskmanager_ips
    ) or "          []"

    template = PROMETHEUS_TEMPLATE.read_text()
    placeholder = "{{ taskmanager_targets }}"
    if placeholder not in template:
        raise click.ClickException(
            f"Prometheus template at {PROMETHEUS_TEMPLATE} is missing {placeholder}"
        )

    PROMETHEUS_CONFIG.parent.mkdir(parents=True, exist_ok=True)
    PROMETHEUS_CONFIG.write_text(template.replace(placeholder, rendered_targets))
    print(f"  wrote {PROMETHEUS_CONFIG}")


# Deployed topology

def _record_deployed_topology(topology_file: str) -> None:
    raw = json.loads(Path(topology_file).read_text())
    raw["deployed_from"] = str(Path(topology_file))
    raw["deployed_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    DEPLOYED_TOPOLOGY.parent.mkdir(parents=True, exist_ok=True)
    DEPLOYED_TOPOLOGY.write_text(json.dumps(raw, indent=2) + "\n")
    print(f"  recorded the deployed topology in {DEPLOYED_TOPOLOGY} (later commands can omit -f)")


def _deployment_mismatches(topology_file: str) -> list[str]:
    """What topology_file needs that the deployed topology does not provide: nodes (same id and address) and links
    (same endpoints and speed, incl. the implicit all-to-all links). Empty if it runs on the deployment, e.g. the
    unsplit topology on a deployed split topology (which only adds links)."""
    want, have = load_topology(topology_file), load_topology(str(DEPLOYED_TOPOLOGY))
    problems = []
    for n, d in want.nodes(data=True):
        if n not in have:
            problems.append(f"node {n} is not deployed")
        elif d["data"].address != have.nodes[n]["data"].address:
            problems.append(f"node {n}: address {d['data'].address}, deployed {have.nodes[n]['data'].address}")
    for a, b, d in want.edges(data=True):
        if not have.has_edge(a, b):
            problems.append(f"link {a} - {b} is not deployed")
        elif d.get("speed") != have.edges[a, b].get("speed"):
            problems.append(f"link {a} - {b}: speed {d.get('speed')}, deployed {have.edges[a, b].get('speed')}")
    return problems


def _resolve_topology(topology_file: Optional[str]) -> str:
    """-f if given (checked against the deployment, if one is recorded), else the topology `sim setup` deployed."""
    if not DEPLOYED_TOPOLOGY.exists():
        if topology_file is None:
            raise click.ClickException(f"No -f given and no deployed topology recorded ({DEPLOYED_TOPOLOGY}): run 'sim setup -f ...' or pass -f.")
        return topology_file
    deployed_from = json.loads(DEPLOYED_TOPOLOGY.read_text()).get("deployed_from", "")
    if topology_file is None:
        if not Path(deployed_from).exists():
            raise click.ClickException(f"The deployed topology {deployed_from} no longer exists; pass -f.")
        topology_file = deployed_from
        print(f"Topology: {topology_file} (deployed by 'sim setup')")
    problems = _deployment_mismatches(topology_file)
    if problems:
        raise click.ClickException(
            f"{topology_file} does not fit the deployed topology {deployed_from}:\n  " + "\n  ".join(problems)
            + "\nRun 'sim setup -f " + topology_file + "' first."
        )
    if Path(topology_file).resolve() != Path(deployed_from).resolve():
        print(f"Topology: {topology_file} (runs on the deployed {deployed_from})")
    return topology_file


def _destroy_topology(topology_file: Optional[str]) -> str:
    """-f if given (it must fit the deployment, if one is recorded), else the topology `sim setup` deployed: the file it was
    deployed from if that still fits, otherwise the copy `sim setup` recorded."""
    if not DEPLOYED_TOPOLOGY.exists():
        if topology_file is None:
            raise click.ClickException(f"No -f given and no deployed topology recorded ({DEPLOYED_TOPOLOGY}): pass -f.")
        return topology_file
    deployed_from = json.loads(DEPLOYED_TOPOLOGY.read_text()).get("deployed_from", "")
    if topology_file is not None:
        problems = _deployment_mismatches(topology_file)
        if problems:
            raise click.ClickException(
                f"{topology_file} does not fit the deployed topology {deployed_from}:\n  " + "\n  ".join(problems)
                + "\nOmit -f to destroy the deployed topology."
            )
        return topology_file
    if deployed_from and Path(deployed_from).exists() and not _deployment_mismatches(deployed_from):
        print(f"Topology: {deployed_from} (deployed by 'sim setup')")
        return deployed_from
    print(f"Topology: {DEPLOYED_TOPOLOGY} (the copy 'sim setup' recorded; {deployed_from or 'its source'} changed or is gone)")
    return str(DEPLOYED_TOPOLOGY)


# CLI

@click.group()
def main() -> None:
    """Network-sim experiment environment manager."""
    load_dotenv()


@main.command()
@click.option("-f", "--topology-file", required=True, help="Path to topology JSON")
def setup(topology_file: str) -> None:
    """Provision cloud infrastructure and configure all nodes."""
    graph = load_topology(topology_file)
    default_region = os.environ.get("AWS_REGION", "eu-central-1")

    # Generate and write Terraform variables.
    tfvars_by_region = _prepare_tfvars_by_region(topology_file)

    # Provision EC2 instances when the topology includes cloud nodes.
    instance_map: dict = {}
    if _has_cloud_instances(tfvars_by_region):
        for region in sorted(tfvars_by_region):
            workdir = _ensure_terraform_workdir(region)
            _terraform(workdir, "init")
            _terraform(
                workdir,
                "apply",
                "-auto-approve",
                f"-var-file={TERRAFORM_TFVARS_NAME}",
            )

        # Fetch instance IPs from Terraform outputs.
        instance_map = _fetch_all_terraform_outputs(sorted(tfvars_by_region))
    else:
        print("  no cloud nodes to provision; skipping Terraform apply")

    # Build Ansible inventory with WireGuard routing config.
    ansible_user = (
        os.environ.get("ANSIBLE_CLOUD_SSH_USER")
        or os.environ.get("CLOUD_SSH_USER")
        or "ubuntu"
    )
    ansible_key = _load_ssh_key_path()

    write_inventory(
        graph=graph,
        instance_map=instance_map,
        ansible_user=ansible_user,
        ansible_key=ansible_key,
        output_path=ANSIBLE_INVENTORY,
        onprem_path=ANSIBLE_ONPREM if ANSIBLE_ONPREM.exists() else None,
        default_cloud_region=default_region,
    )
    print(f"  wrote {ANSIBLE_INVENTORY}")
    _write_prometheus_config(graph)

    # Run Ansible to install packages, enable IP forwarding, and configure WireGuard.
    _run(["ansible-playbook", "playbooks/site.yml"], cwd=ANSIBLE_DIR)

    # Reboot only cloud nodes after setup, on-prem hosts are left alone.
    if instance_map:
        _run(["ansible-playbook", "playbooks/reboot-cloud.yml"], cwd=ANSIBLE_DIR)
    _record_deployed_topology(topology_file)


@main.command("deployed")
@click.option("-f", "--topology-file", default=None,
              help="Record this topology as deployed, without provisioning (e.g. for a setup done before the record existed)")
def deployed_cmd(topology_file: Optional[str]) -> None:
    """Show the topology the last 'sim setup' deployed, or record one with -f."""
    if topology_file:
        load_topology(topology_file)
        _record_deployed_topology(topology_file)
        return
    if not DEPLOYED_TOPOLOGY.exists():
        raise click.ClickException(f"No deployed topology recorded ({DEPLOYED_TOPOLOGY}).")
    raw = json.loads(DEPLOYED_TOPOLOGY.read_text())
    print(f"{raw.get('deployed_from')} (short name {raw.get('short_name', '-')}, deployed {raw.get('deployed_at')})")


@main.command("gen-inventory")
@click.option("-f", "--topology-file", required=True, help="Path to topology JSON")
def gen_inventory(topology_file: str) -> None:
    """Regenerate the Ansible inventory after changing the topology or onprem.yml,
    without re-provisioning. Requires Terraform state ('setup' run at least once)."""
    graph = load_topology(topology_file)
    default_region = os.environ.get("AWS_REGION", "eu-central-1")
    try:
        tfvars_by_region = build_tfvars_by_region(
            graph,
            ssh_public_key=None,
            aws_region=default_region,
        )
    except ValueError as exc:
        raise click.ClickException(str(exc)) from exc
    instance_map: dict = {}
    if _has_cloud_instances(tfvars_by_region):
        instance_map = _fetch_all_terraform_outputs(sorted(tfvars_by_region))

    ansible_user = (
        os.environ.get("ANSIBLE_CLOUD_SSH_USER")
        or os.environ.get("CLOUD_SSH_USER")
        or "ubuntu"
    )
    ansible_key = _load_ssh_key_path()

    write_inventory(
        graph=graph,
        instance_map=instance_map,
        ansible_user=ansible_user,
        ansible_key=ansible_key,
        output_path=ANSIBLE_INVENTORY,
        onprem_path=ANSIBLE_ONPREM if ANSIBLE_ONPREM.exists() else None,
        default_cloud_region=default_region,
    )
    print(f"  wrote {ANSIBLE_INVENTORY}")
    _write_prometheus_config(graph)


@main.command()
@click.option("-f", "--topology-file", default=None,
              help="Path to topology JSON (default: the topology the last 'sim setup' deployed)")
def destroy(topology_file: Optional[str]) -> None:
    """Remove on-prem WireGuard state and tear down cloud infrastructure."""
    topology_file = _destroy_topology(topology_file)
    graph = load_topology(topology_file)
    default_region = os.environ.get("AWS_REGION", "eu-central-1")
    tfvars_by_region = _prepare_tfvars_by_region(topology_file)

    instance_map: dict = {}
    if _has_cloud_instances(tfvars_by_region):
        try:
            instance_map = _fetch_all_terraform_outputs(sorted(tfvars_by_region))
        except SystemExit:
            print("  warning: could not fetch Terraform outputs; continuing with on-prem cleanup only")
            instance_map = {}

    ansible_user = (
        os.environ.get("ANSIBLE_CLOUD_SSH_USER")
        or os.environ.get("CLOUD_SSH_USER")
        or "ubuntu"
    )
    ansible_key = _load_ssh_key_path()

    write_inventory(
        graph=graph,
        instance_map=instance_map,
        ansible_user=ansible_user,
        ansible_key=ansible_key,
        output_path=ANSIBLE_INVENTORY,
        onprem_path=ANSIBLE_ONPREM if ANSIBLE_ONPREM.exists() else None,
        default_cloud_region=default_region,
    )
    print(f"  wrote {ANSIBLE_INVENTORY}")

    _run(["ansible-playbook", "playbooks/wireguard-cleanup.yml"], cwd=ANSIBLE_DIR)

    if not _has_cloud_instances(tfvars_by_region):
        print("  no cloud nodes in topology; skipping Terraform destroy")
    else:
        _terraform_destroy(tfvars_by_region)
    # Only now: if a step above fails, a rerun of 'sim destroy' still finds the deployed topology.
    if DEPLOYED_TOPOLOGY.exists():
        DEPLOYED_TOPOLOGY.unlink()
        print(f"  removed {DEPLOYED_TOPOLOGY}")


def _terraform_destroy(tfvars_by_region: dict[str, dict]) -> None:
    region_count = len(tfvars_by_region)
    for region in sorted(tfvars_by_region):
        workdir = _existing_terraform_workdir(region, region_count)
        if workdir == TERRAFORM_DIR:
            write_tfvars(TERRAFORM_DIR / TERRAFORM_TFVARS_NAME, tfvars_by_region[region])
            print(f"  wrote {TERRAFORM_DIR / TERRAFORM_TFVARS_NAME}")
        else:
            workdir = _ensure_terraform_workdir(region)
        _terraform(workdir, "init")
        _terraform(
            workdir,
            "destroy",
            "-auto-approve",
            f"-var-file={TERRAFORM_TFVARS_NAME}",
        )


@main.command("run")
@click.option("-f", "--topology-file", default=None, help="Ignored; the nodes come from the Ansible inventory")
@click.option("-c", "--command", required=True, help="Shell command to run on nodes")
@click.option(
    "-n", "--node", "nodes",
    multiple=True,
    help="Limit to specific node ids (repeatable, default: all)",
)
def run_cmd(topology_file: Optional[str], command: str, nodes: tuple[str, ...]) -> None:
    """Run a shell command on all (or selected) nodes via SSH and stream output."""
    from cli.ssh import run_command

    if not ANSIBLE_INVENTORY.exists():
        print(
            f"Inventory not found at {ANSIBLE_INVENTORY}. Run 'setup' first.",
            file=sys.stderr,
        )
        sys.exit(1)

    with open(ANSIBLE_INVENTORY) as f:
        inv = yaml.safe_load(f) or {}

    all_hosts: dict = {}
    children = inv.get("all", {}).get("children", {})
    for group in children.values():
        all_hosts.update(group.get("hosts", {}))

    # SSH key and passphrase come from env; username is read per-host from the
    # inventory (ansible_user) so cloud nodes use "ubuntu" and on-prem nodes
    # can have their own user without touching .env.
    default_ssh_user = os.environ.get("SSH_USER", "ubuntu")
    ssh_key = _load_ssh_key_path()
    ssh_passphrase = os.environ.get("SSH_KEY_PASSPHRASE")

    if not ssh_key:
        print("No SSH key found. Set SSH_KEY_PATH in .env or environment.", file=sys.stderr)
        sys.exit(1)

    # Build per-node connection specs, optionally filtered by -n.
    targets: list[dict] = []
    for nid, vars_ in sorted(all_hosts.items()):
        if nodes and nid not in nodes:
            continue
        ip = vars_.get("ansible_host")
        if not ip:
            continue
        targets.append({
            "id": nid,
            "host": ip,
            "user": vars_.get("ansible_user", default_ssh_user),
        })

    if not targets:
        print("No matching hosts found.", file=sys.stderr)
        sys.exit(1)

    print(f"Running on: {', '.join(t['id'] for t in targets)}")

    # ANSI colours for per-node prefixes (imported lazily to keep startup fast)
    from cli.ssh import _colour, _RESET

    async def _run_all() -> dict[str, int]:
        tasks = [
            run_command(
                host=t["host"],
                command=command,
                username=t["user"],
                key_path=ssh_key,
                passphrase=ssh_passphrase,
                node_label=t["id"],
                colour=_colour(i),
            )
            for i, t in enumerate(targets)
        ]
        results_list = await asyncio.gather(*tasks, return_exceptions=True)
        out = {}
        for t, res in zip(targets, results_list):
            if isinstance(res, int):
                out[t["id"]] = res
            else:
                print(f"[{t['id']}] unhandled error: {res!r}", file=sys.stderr)
                out[t["id"]] = 1
        return out

    results = asyncio.run(_run_all())

    failed = [n for n, rc in results.items() if rc != 0]
    if failed:
        print(f"\nFailed on: {', '.join(failed)}", file=sys.stderr)
        sys.exit(1)


@main.command("discover-edges")
@click.option("-f", "--topology-file", required=True, help="Path to topology JSON")
@click.option(
    "--apply", is_flag=True,
    help="Write discovered edges into the topology file (preserves existing 'speed' values)",
)
@click.option(
    "--direct", is_flag=True,
    help="Report only single-hop edges (TTL=1 ping), not full reachability",
)
@click.option(
    "--probe-port", default=22, show_default=True,
    help="TCP port to probe (ignored with --direct)",
)
@click.option(
    "--timeout", default=3, show_default=True,
    help="Per-probe timeout in seconds",
)
def discover_edges_cmd(topology_file: str, apply: bool, direct: bool, probe_port: int, timeout: int) -> None:
    """Probe real connectivity between provisioned nodes and derive topology edges.

    Without --direct: raw reachability, typically a full mesh on this infra.
    With --direct: single-hop neighbors only, via TTL=1 ping hop-counting.
    See TopologyDiscovery.md.
    """
    from cli.discover import discover_direct_edges, discover_edges

    if not ANSIBLE_INVENTORY.exists():
        print(
            f"Inventory not found at {ANSIBLE_INVENTORY}. Run 'setup' first.",
            file=sys.stderr,
        )
        sys.exit(1)

    with open(ANSIBLE_INVENTORY) as f:
        inv = yaml.safe_load(f) or {}

    all_hosts: dict = {}
    children = inv.get("all", {}).get("children", {})
    for group in children.values():
        all_hosts.update(group.get("hosts", {}))

    default_ssh_user = os.environ.get("SSH_USER", "ubuntu")
    ssh_key = _load_ssh_key_path()
    ssh_passphrase = os.environ.get("SSH_KEY_PASSPHRASE")
    if not ssh_key:
        raise click.ClickException("No SSH key found. Set SSH_KEY_PATH in .env or environment.")

    with open(topology_file) as f:
        topo = json.load(f)

    # On-prem hosts are keyed by real hostname ("on-prem-id"), not node id.
    topo_nodes = {nd["id"]: nd for nd in topo.get("nodes", [])}
    hosts: dict[str, dict] = {}
    for node_id, node_data in topo_nodes.items():
        inv_key = node_data.get("on-prem-id") or node_id
        vars_ = all_hosts.get(inv_key)
        if not vars_:
            continue
        ip = vars_.get("ansible_host")
        if not ip:
            continue
        hosts[node_id] = {"host": ip, "user": vars_.get("ansible_user", default_ssh_user)}

    if not hosts:
        raise click.ClickException("No hosts in the inventory match this topology's node ids.")

    if direct:
        addresses = {
            nd["id"]: nd["address"] for nd in topo.get("nodes", [])
            if nd.get("address")
        }
        print(f"Probing direct (single-hop) links from {len(hosts)} node(s)...")
        edges = asyncio.run(
            discover_direct_edges(
                hosts,
                addresses,
                key_path=ssh_key,
                passphrase=ssh_passphrase,
                timeout=timeout,
            )
        )
    else:
        print(f"Probing connectivity from {len(hosts)} node(s)...")
        edges = asyncio.run(
            discover_edges(
                hosts,
                key_path=ssh_key,
                passphrase=ssh_passphrase,
                probe_port=probe_port,
                timeout=timeout,
            )
        )

    print(f"\nDiscovered {len(edges)} edge(s):")
    for u, v in edges:
        print(f"  {u} -- {v}")

    undeployed = set(topo_nodes) - set(hosts)
    if undeployed:
        print(
            f"\nWarning: {len(undeployed)} node(s) from {topology_file} are not in the "
            f"currently deployed inventory, so they were NOT probed: {', '.join(sorted(undeployed))}"
        )
        print(
            "  (their edges below are left untouched either way -- run 'sim setup' "
            "with this exact topology file first to test them)"
        )

    # Diff against the expanded graph, not raw JSON, so implicit
    # all-to-all edges aren't reported as new ones.
    existing_graph = load_topology(topology_file)
    existing_speed = {
        tuple(sorted((u, v))): attrs.get("speed")
        for u, v, attrs in existing_graph.edges(data=True)
    }

    # Edges touching an undeployed node are never exercised.
    testable_pairs = {
        pair for pair in existing_speed
        if pair[0] not in undeployed and pair[1] not in undeployed
    }
    untested_pairs = set(existing_speed) - testable_pairs
    discovered_pairs = set(edges)

    added = discovered_pairs - testable_pairs
    removed = testable_pairs - discovered_pairs
    if added:
        print(f"\nNew edges not in {topology_file}:")
        for u, v in sorted(added):
            print(f"  + {u} -- {v}")
    if removed:
        print(f"\nEdges in {topology_file} that were tested and are NOT actually reachable:")
        for u, v in sorted(removed):
            print(f"  - {u} -- {v}")
    if untested_pairs:
        print(f"\nEdges in {topology_file} left untested (endpoint not currently deployed):")
        for u, v in sorted(untested_pairs):
            print(f"  ? {u} -- {v}")

    if not apply:
        print("\n(dry run -- pass --apply to write these edges into the topology file)")
        return

    if undeployed:
        raise click.ClickException(
            "Refusing to --apply: some topology nodes were never probed (see warning "
            "above), so overwriting 'edges' would silently drop untested links. Deploy "
            "this exact topology with 'sim setup' first, or edit the file by hand using "
            "the discovered/untested lists above."
        )

    new_edges = []
    for u, v in edges:
        edge = {"source": u, "target": v}
        speed = existing_speed.get((u, v))
        if speed is not None:
            edge["speed"] = speed
        new_edges.append(edge)

    topo["edges"] = new_edges
    with open(topology_file, "w") as f:
        json.dump(topo, f, indent=2)
        f.write("\n")
    print(f"\nWrote {len(new_edges)} edge(s) to {topology_file}")
    print("Run tools/topology_to_graphml.py to regenerate the .graphml file.")


_TOPOLOGY_OPTION = click.option(
    "-f", "--topology-file", default=None,
    help="Path to topology JSON (default: the topology the last 'sim setup' deployed). It must fit the deployment: "
         "e.g. the unsplit topology on a deployed split topology works, the other way round does not.",
)


def _selection_options(fn):
    """--query/--system/--placement/--name/--dry-run, see cli.experiment.select_experiments."""
    for opt in reversed([
        click.option("-q", "--query", "queries", multiple=True, help="Only these queries (repeatable)."),
        click.option("-s", "--system", "systems", multiple=True,
                     help="Only these systems: variant (flinke2c_td), engine (flink, nes_oss) or tag; globs allowed "
                          "(repeatable)."),
        click.option("-p", "--placement", "placements", multiple=True,
                     help="Only these placements: TOP_DOWN|TD, BOTTOM_UP|BU, ILP (NES default), DEFAULT (no "
                          "placement_method: Flink default and NES ILP), CAPSYS, ... (repeatable)."),
        click.option("-n", "--name", "names", multiple=True, help="Only experiments whose name matches (glob, repeatable)."),
        click.option("--dry-run", is_flag=True, help="List the selected experiments and exit."),
    ]):
        fn = opt(fn)
    return fn


def _load_selected_experiments(experiments_file, topology_file, queries, systems, placements, names, dry_run):
    from cli.experiment import load_experiments, placement_label, select_experiments, topology_short_name

    try:
        experiments = load_experiments(experiments_file, suffix=topology_short_name(topology_file))
    except (FileNotFoundError, KeyError, yaml.YAMLError) as exc:
        raise click.ClickException(f"Failed to load experiments file: {exc}") from exc
    if not experiments:
        raise click.ClickException("No experiments defined in the experiments file.")
    selected = select_experiments(experiments, queries, systems, placements, names)
    print(f"Selected {len(selected)} of {len(experiments)} experiment(s) from {experiments_file}")
    if not selected:
        raise click.ClickException("No experiment matches the given --query/--system/--placement/--name filters.")
    if dry_run or len(selected) < len(experiments):
        for e in selected:
            print(f"  {e.name:28s} {e.query:4s} {e.system:8s} {placement_label(e):10s} reps={e.repetitions}")
    if dry_run:
        raise SystemExit(0)
    return selected


@main.command("experiment")
@_TOPOLOGY_OPTION
@click.option(
    "-e", "--experiments-file", required=True,
    help="Path to experiments YAML (see exp_management/experiments.oss.yml)",
)
@click.option(
    "-o", "--output-dir", default="results", show_default=True,
    help="Local directory where downloaded logs are saved",
)
@click.option(
    "--skip-data-upload", is_flag=True,
    help="Skip uploading source data files (already present on remote node)",
)
@click.option(
    "--start-with-rep",
    type=click.IntRange(min=1),
    default=None,
    help="Optional repetition number forwarded to source/sink containers",
)
@click.option(
    "--latency/--no-latency",
    default=True,
    show_default=True,
    help="Forward --latency to source/sink containers",
)
@click.option(
    "--resume", is_flag=True,
    help="Skip experiments whose results are already complete in OUTPUT_DIR (every repetition's sink timing file)",
)
@_selection_options
def experiment_cmd(
    topology_file: Optional[str],
    experiments_file: str,
    output_dir: str,
    skip_data_upload: bool,
    start_with_rep: int | None,
    latency: bool,
    resume: bool,
    queries: tuple[str, ...],
    systems: tuple[str, ...],
    placements: tuple[str, ...],
    names: tuple[str, ...],
    dry_run: bool,
) -> None:
    """Run a batch of streaming experiments on the provisioned nodes.

    For each experiment in EXPERIMENTS_FILE: starts sources/sink and a Flink
    cluster, runs the query for the given repetitions, downloads logs to
    OUTPUT_DIR/<experiment-name>/. Uploads source data on the first run
    unless --skip-data-upload.
    """
    from cli.experiment import run_experiments

    topology_file = _resolve_topology(topology_file)
    experiments = _load_selected_experiments(
        experiments_file, topology_file, queries, systems, placements, names, dry_run and not resume
    )
    if resume:
        from cli.experiment import experiment_complete

        done = [e for e in experiments if experiment_complete(Path(output_dir), e)]
        experiments = [e for e in experiments if e not in done]
        print(f"Resume: {len(done)} experiment(s) already complete in {output_dir}/, {len(experiments)} to run")
        for e in experiments:
            print(f"  {e.name}")
        if dry_run:
            raise SystemExit(0)
        if not experiments:
            print("Nothing left to run.")
            return

    ssh_key = _load_ssh_key_path()
    if not ssh_key:
        raise click.ClickException(
            "No SSH key found. Set SSH_KEY_PATH (or ANSIBLE_SSH_KEY_PATH) in .env."
        )
    passphrase = os.environ.get("SSH_KEY_PASSPHRASE")

    try:
        asyncio.run(
            run_experiments(
                experiments=experiments,
                topology_file=topology_file,
                output_base=Path(output_dir),
                key_path=ssh_key,
                passphrase=passphrase,
                skip_data_upload=skip_data_upload,
                start_with_rep=start_with_rep,
                latency=latency,
            )
        )
    except RuntimeError as exc:
        raise click.ClickException(str(exc)) from exc


@main.command("profile")
@_TOPOLOGY_OPTION
@click.option(
    "-e", "--experiments-file", required=True,
    help="Path to experiments YAML used to choose the Flink queries to profile",
)
@click.option(
    "--skip-data-upload", is_flag=True,
    help="Skip uploading source data files (already present on remote node)",
)
@click.option(
    "--latency/--no-latency",
    default=True,
    show_default=True,
    help="Forward --latency to source/sink containers",
)
@_selection_options
def profile_cmd(
    topology_file: Optional[str],
    experiments_file: str,
    skip_data_upload: bool,
    latency: bool,
    queries: tuple[str, ...],
    systems: tuple[str, ...],
    placements: tuple[str, ...],
    names: tuple[str, ...],
    dry_run: bool,
) -> None:
    """Generate CAPSys schedulercfg files for the Flink queries in EXPERIMENTS_FILE."""
    from cli.experiment import run_profiles

    topology_file = _resolve_topology(topology_file)
    experiments = _load_selected_experiments(
        experiments_file, topology_file, queries, systems, placements, names, dry_run
    )

    ssh_key = _load_ssh_key_path()
    if not ssh_key:
        raise click.ClickException(
            "No SSH key found. Set SSH_KEY_PATH (or ANSIBLE_SSH_KEY_PATH) in .env."
        )
    passphrase = os.environ.get("SSH_KEY_PASSPHRASE")

    graph = load_topology(topology_file)
    _write_prometheus_config(graph)

    try:
        asyncio.run(
            run_profiles(
                experiments=experiments,
                topology_file=topology_file,
                key_path=ssh_key,
                passphrase=passphrase,
                skip_data_upload=skip_data_upload,
                latency=latency,
            )
        )
    except RuntimeError as exc:
        raise click.ClickException(str(exc)) from exc


from cli.remote import local_status_cmd, remote  # noqa: E402

main.add_command(remote)
main.add_command(local_status_cmd)


if __name__ == "__main__":
    main()
