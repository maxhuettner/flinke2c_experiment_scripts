"""`sim remote ...`: run `sim experiment` on another machine (e.g. a lab server) so it keeps running without the laptop.

The repo is copied there with rsync (so uncommitted changes go along), the run starts in a tmux session, and status,
log and results are read back over SSH. The remote host is reached with your own SSH config (`ssh <host>`), the
experiment nodes from there with the repo's runner key (.ssh/network_sim_ed25519, see the remote .env).

Settings (environment or .env): SIM_REMOTE_HOST (default zs08), SIM_REMOTE_DIR (default network_sim, relative to the
remote home).
`sim setup` / `destroy` stay on this machine: the Terraform state is not copied.
"""

import json
import os
import shlex
import subprocess
import sys
from pathlib import Path

import click

from cli import progress

TMUX_SESSION = "sim"
REMOTE_LOG = ".sim/run.log"
RUNNER_KEY = ".ssh/network_sim_ed25519"
LAST_ARGS = ".sim/remote-args.json"  # the arguments of the last `sim remote start`, for `sim remote resume`

# Not copied: machine-local or large things the remote does not need. results/ is fetched the other way.
RSYNC_EXCLUDES = [
    ".git/", "venv/", ".venv/", "target/", "results/", ".env", ".DS_Store", "__pycache__/", "*.egg-info/",
    ".terraform/", "*.tfstate", "*.tfstate.*", ".sim/progress.json", ".sim/run.log", ".sim/remote-args.json", ".claude/",
]


def _host() -> str:
    return os.environ.get("SIM_REMOTE_HOST", "zs08")


def _dir() -> str:
    return os.environ.get("SIM_REMOTE_DIR", "network_sim")


def _ssh(cmd: str, check: bool = True, capture: bool = False, tty: bool = False) -> subprocess.CompletedProcess:
    """Run `cmd` in the remote repo directory."""
    full = f"cd {shlex.quote(_dir())} && {cmd}"
    args = ["ssh"] + (["-t"] if tty else ["-o", "BatchMode=yes"]) + [_host(), full]
    res = subprocess.run(args, text=True, capture_output=capture)
    if check and res.returncode != 0:
        detail = (res.stderr or "").strip() if capture else ""
        raise click.ClickException(f"ssh {_host()} failed (exit {res.returncode}): {cmd}\n{detail}")
    return res


def _running() -> bool:
    res = subprocess.run(["ssh", "-o", "BatchMode=yes", _host(), f"tmux has-session -t {TMUX_SESSION}"],
                         capture_output=True, text=True)
    return res.returncode == 0


def _sync(data: bool) -> None:
    host, rdir = _host(), _dir()
    subprocess.run(["ssh", "-o", "BatchMode=yes", host, f"mkdir -p {shlex.quote(rdir)}/.sim"], check=True)
    excludes = RSYNC_EXCLUDES + ([] if data else ["exp_management/source_data/"])
    cmd = ["rsync", "-az", "--info=stats1" if sys.platform != "darwin" else "--stats"]
    cmd += [f"--exclude={e}" for e in excludes]
    cmd += ["./", f"{host}:{rdir}/"]
    print(f"Syncing the repo to {host}:{rdir} ...")
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise click.ClickException(f"rsync failed:\n{res.stderr}")
    # The remote .env: the runner key instead of a personal key (never copy the local .env, it may hold a passphrase).
    user = os.environ.get("SSH_USER", "")
    env = f"SSH_USER={user}\\nSSH_KEY_PATH={RUNNER_KEY}\\n"
    _ssh(f"test -f .env || printf '{env}' > .env")
    _ssh(f"test -f {RUNNER_KEY} || echo 'warning: {RUNNER_KEY} is missing on the remote'")
    # A venv with the CLI, installed editable once (later syncs update the code in place).
    print("Checking the remote venv ...")
    _ssh("test -x venv/bin/sim || (python3 -m venv venv && venv/bin/pip install -q --upgrade pip "
         "&& venv/bin/pip install -q -e .)")
    print("Synced.")


@click.group("remote")
def remote() -> None:
    """Run experiments on a remote machine (SIM_REMOTE_HOST, default zs08) in the background."""
    if not Path("pyproject.toml").exists() or not Path("cli/remote.py").exists():
        raise click.ClickException("Run `sim remote` from the network_sim repo root (it syncs the current directory).")


@remote.command("sync")
@click.option("--data/--no-data", default=True, show_default=True,
              help="Also copy exp_management/source_data (1 GB; rsync only sends changes)")
def sync_cmd(data: bool) -> None:
    """Copy the repo (code, configs, inventory, deployed topology, runner key) to the remote and set up its venv."""
    _sync(data)


@remote.command("start", context_settings={"ignore_unknown_options": True, "allow_extra_args": True})
@click.option("--sync/--no-sync", default=True, show_default=True, help="Sync the repo first")
@click.argument("experiment_args", nargs=-1, type=click.UNPROCESSED)
def start_cmd(sync: bool, experiment_args: tuple[str, ...]) -> None:
    """Start `sim experiment EXPERIMENT_ARGS...` on the remote in a tmux session and return.

    Example: sim remote start -e exp_management/experiments.oss.yml -s flink
    """
    if not experiment_args:
        raise click.ClickException("Give the `sim experiment` arguments, e.g. -e exp_management/experiments.oss.yml")
    _start(list(experiment_args), sync)


def _start(experiment_args: list[str], sync: bool) -> None:
    if _running():
        raise click.ClickException(f"A run is already active on {_host()} (sim remote status / stop).")
    if sync:
        _sync(data=True)
    args = " ".join(shlex.quote(a) for a in experiment_args)
    inner = (f"PYTHONUNBUFFERED=1 venv/bin/sim experiment {args} 2>&1 | tee {REMOTE_LOG}; "
             f"echo; echo '[sim remote] run ended'; sleep 5")
    saved = shlex.quote(json.dumps(["experiment", *experiment_args]))
    _ssh(f"rm -f .sim/progress.json && printf %s {saved} > {LAST_ARGS} && "
         f"tmux new-session -d -s {TMUX_SESSION} {shlex.quote(inner)}")
    print(f"Started on {_host()}: sim experiment {args}")
    print("  sim remote status    progress and ETA")
    print("  sim remote logs -f   follow the output")
    print("  sim remote attach    open the tmux session (detach: Ctrl-b d)")
    print("  sim remote fetch     download the results")
    print("  sim remote resume    after a failure: rerun what is not complete yet")


@remote.command("resume")
@click.option("--sync/--no-sync", default=True, show_default=True, help="Sync the repo first (e.g. to ship a fix)")
def resume_cmd(sync: bool) -> None:
    """Restart the last remote run with the same arguments plus --resume: experiments whose results are already
    complete are skipped, the rest (including the one that failed) run again."""
    if _running():
        raise click.ClickException(f"The run on {_host()} is still active (sim remote status / stop).")
    res = _ssh(f"cat {LAST_ARGS} 2>/dev/null || cat .sim/progress.json 2>/dev/null || true", capture=True, check=False)
    try:
        saved = json.loads(res.stdout) if res.stdout.strip() else None
    except json.JSONDecodeError:
        saved = None
    if saved is None:
        raise click.ClickException(f"No run recorded on {_host()} to resume.")
    argv = list(saved if isinstance(saved, list) else saved["argv"])
    if not argv or argv[0] != "experiment":
        raise click.ClickException(f"The last run was not `sim experiment`: sim {' '.join(argv)}")
    args = [a for a in argv[1:] if a != "--resume"] + ["--resume"]
    print(f"Resuming: sim experiment {' '.join(args)}")
    _start(args, sync)


def _remote_state() -> tuple[dict | None, bool]:
    res = _ssh("cat .sim/progress.json 2>/dev/null || true", capture=True, check=False)
    try:
        state = json.loads(res.stdout) if res.stdout.strip() else None
    except json.JSONDecodeError:
        state = None
    return state, _running()


@remote.command("status")
@click.option("-n", "--lines", default=5, show_default=True, help="Also show the last N log lines (0: none)")
def status_cmd(lines: int) -> None:
    """Progress and ETA of the remote run."""
    state, alive = _remote_state()
    if state is None:
        print(f"No run recorded on {_host()}" + (" (a tmux session is active, starting up?)" if alive else "."))
    else:
        print(progress.format_status(state, alive=alive))
    if lines:
        res = _ssh(f"tail -n {int(lines)} {REMOTE_LOG} 2>/dev/null || true", capture=True, check=False)
        if res.stdout.strip():
            print("\n" + res.stdout.rstrip())


@remote.command("logs")
@click.option("-f", "--follow", is_flag=True, help="Keep following the log (Ctrl-C to stop)")
@click.option("-n", "--lines", default=50, show_default=True)
def logs_cmd(follow: bool, lines: int) -> None:
    """The output of the remote run."""
    try:
        _ssh(f"tail -n {int(lines)} {'-f' if follow else ''} {REMOTE_LOG}", check=False)
    except KeyboardInterrupt:
        pass


@remote.command("attach")
def attach_cmd() -> None:
    """Open the remote tmux session (detach again with Ctrl-b d; Ctrl-c there stops the run)."""
    _ssh(f"tmux attach -t {TMUX_SESSION}", tty=True, check=False)


@remote.command("stop")
@click.confirmation_option(prompt="Stop the remote run?")
def stop_cmd() -> None:
    """Stop the remote run (Ctrl-C to the experiment, then close the session)."""
    if not _running():
        print(f"No active run on {_host()}.")
        return
    _ssh(f"tmux send-keys -t {TMUX_SESSION} C-c; sleep 10; tmux kill-session -t {TMUX_SESSION} 2>/dev/null || true",
         check=False)
    print("Stopped. The nodes may still run containers of the interrupted repetition; the next run cleans them up.")


@remote.command("fetch")
@click.option("-o", "--output-dir", default="results", show_default=True, help="Local directory for the results")
@click.option("--remote-dir", default="results", show_default=True,
              help="The run's -o directory on the remote (relative to the remote repo)")
def fetch_cmd(output_dir: str, remote_dir: str) -> None:
    """Download the remote results (only what changed) into OUTPUT_DIR."""
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    src = f"{_host()}:{_dir()}/{remote_dir.rstrip('/')}/"
    res = subprocess.run(["rsync", "-az", "--stats", src, f"{output_dir.rstrip('/')}/"], text=True,
                         capture_output=True)
    if res.returncode != 0:
        raise click.ClickException(f"rsync failed:\n{res.stderr}")
    moved = [l for l in res.stdout.splitlines() if "files transferred" in l]
    print(f"Fetched {src} -> {output_dir}/" + (f" ({moved[0].strip()})" if moved else ""))


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


@click.command("status")
def local_status_cmd() -> None:
    """Progress and ETA of the `sim experiment` run on this machine (from .sim/progress.json)."""
    state = progress.load()
    if state is None:
        print("No run recorded here (.sim/progress.json). For a remote run: sim remote status")
        return
    alive = _pid_alive(state["pid"]) if state.get("host") == os.uname().nodename else None
    print(progress.format_status(state, alive=alive))
