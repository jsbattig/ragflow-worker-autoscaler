"""Effectful docker/container I/O — the only module in this package that
touches subprocess, the filesystem, or the network. Deliberately NOT
unit-mocked (anti-mock rule): faking `subprocess.run` to pretend docker
behaved a certain way would validate nothing real. The thin shell helpers
(`sh`/`sh_argv`) and the pure argv-builder functions below are unit tested
against real commands; the docker-exec-driving functions are validated
live against a real container by the operator.

Every function here takes an `AutoscalerConfig` (see config.py) so the
container name, worker-match pattern, spawn command template, and cgroup
path are all deployment-specific data, not hardcoded product strings."""
import logging
import subprocess
import time

from ragflow_worker_autoscaler import core

log = logging.getLogger(__name__)


# ── thin shell helpers ────────────────────────────────────────

def sh(cmd):
    """String/shell=True helper — used only for simple host-side commands
    with no dynamically-derived content."""
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    return (r.stdout.strip(), r.returncode)


def sh_argv(argv):
    """List-form subprocess call (no shell=True) — used for every docker
    exec invocation, several of which embed dynamically-derived strings
    (host id, consumer id, pid). List form means there is no shell
    quoting/injection surface at all."""
    r = subprocess.run(argv, capture_output=True, text=True)
    return (r.stdout.strip(), r.stderr.strip(), r.returncode)


# ── pure argv builders (unit tested, zero I/O) ────────────────

def build_ps_argv(container):
    return [
        "docker", "exec", container,
        "ps", "-eo", "pid,ppid,rss,etime,cmd", "--no-headers",
    ]


def build_kill_argv(container, pid, signal):
    return ["docker", "exec", container, "kill", signal, str(pid)]


def build_respawn_argv(container, workdir, cmd):
    return ["docker", "exec", "-d", "-w", workdir, container, "bash", "-c", cmd]


def build_inspect_running_argv(container):
    return ["docker", "inspect", "-f", "{{.State.Running}}", container]


def build_libdir_lookup_argv(container, lookup_command):
    return ["docker", "exec", container, "bash", "-c", " ".join(lookup_command)]


# ── docker/container I/O (effectful — validated live, not unit tested) ──

def list_workers(cfg):
    stdout, stderr, rc = sh_argv(build_ps_argv(cfg.container))
    if rc != 0:
        log.error("list_workers: docker exec ps failed (rc=%s): %s", rc, stderr)
        return []
    return core.parse_ps_output(stdout, cfg.worker_pattern)


def lookup_libdir(cfg):
    if not cfg.libdir_lookup_command:
        return None
    stdout, stderr, rc = sh_argv(build_libdir_lookup_argv(cfg.container, cfg.libdir_lookup_command))
    if rc != 0 or not stdout:
        log.error("lookup_libdir: lookup failed (rc=%s): %s", rc, stderr)
        return None
    return stdout


def container_anon_mb(cfg):
    out, rc = sh(f"cat {cfg.memory_stat_path}")
    if rc != 0 or not out:
        log.warning("container_anon_mb: could not read %s", cfg.memory_stat_path)
        return None
    anon_mb = core.parse_memory_stat_anon_mb(out)
    if anon_mb is None:
        log.warning("container_anon_mb: no 'anon' field found in %s", cfg.memory_stat_path)
    return anon_mb


def container_is_running(cfg):
    stdout, _stderr, rc = sh_argv(build_inspect_running_argv(cfg.container))
    return rc == 0 and stdout == "true"


def kill_worker(cfg, pid, dry_run):
    """SIGTERM the worker PID, wait, escalate to SIGKILL if still alive."""
    if dry_run:
        log.info("DRY-RUN: would SIGTERM pid %d, wait %ds, SIGKILL if still alive",
                  pid, cfg.sigterm_wait_seconds)
        return True

    log.info("kill_worker: sending SIGTERM to pid %d", pid)
    _out, stderr, rc = sh_argv(build_kill_argv(cfg.container, pid, "-TERM"))
    if rc != 0:
        log.error("kill_worker: SIGTERM failed for pid %d: %s", pid, stderr)
        return False

    deadline = time.time() + cfg.sigterm_wait_seconds
    while time.time() < deadline:
        time.sleep(1)
        _o, _e, alive_rc = sh_argv(build_kill_argv(cfg.container, pid, "-0"))
        if alive_rc != 0:
            log.info("kill_worker: pid %d exited gracefully after SIGTERM", pid)
            return True

    log.warning("kill_worker: pid %d still alive after %ds, escalating to SIGKILL",
                pid, cfg.sigterm_wait_seconds)
    sh_argv(build_kill_argv(cfg.container, pid, "-KILL"))

    def _still_alive():
        _o, _e, alive_rc = sh_argv(build_kill_argv(cfg.container, pid, "-0"))
        return alive_rc == 0

    if core.wait_until_dead(_still_alive, cfg.sigkill_wait_seconds):
        return True

    # Unreachable outside a genuinely uninterruptible (D-state) process —
    # SIGKILL cannot be trapped/ignored by any process on Linux, so this
    # can only fire for a process blocked in kernel I/O, which cannot be
    # reliably simulated in an automated test. Validated live instead
    # (see README "Validating a deployment"), matching the reference
    # RAGFlow implementation's own documented policy for this exact path.
    log.error("kill_worker: pid %d survived SIGKILL after %ds — giving up",  # pragma: no cover
               pid, cfg.sigkill_wait_seconds)
    return False  # pragma: no cover


def respawn_worker(cfg, host_id, consumer_id, dry_run):
    """Launch a replacement worker unless one has already reappeared.

    Always rechecks the live process list before spawning, so a worker
    already respawned by the container's own supervision (if any) is never
    double-spawned."""
    full_id = f"{host_id}_{consumer_id}"

    existing = [w for w in list_workers(cfg) if w["full_id"] == full_id]
    if existing:
        log.info("respawn_worker: consumer %s already reappeared (pid %d) — "
                  "not double-spawning", full_id, existing[0]["pid"])
        return True

    if dry_run:
        log.info("DRY-RUN: would respawn consumer %s", full_id)
        return True

    format_kwargs = {"host_id": host_id, "consumer_id": consumer_id}
    if cfg.libdir_lookup_command:
        libdir = lookup_libdir(cfg)
        if not libdir:
            log.error("respawn_worker: libdir lookup failed — aborting respawn "
                       "of consumer %s", full_id)
            return False
        format_kwargs["jemalloc_libdir"] = libdir

    cmd = core.build_respawn_cmd(cfg.spawn_command_template, **format_kwargs)
    log.info("respawn_worker: launching consumer %s: %s", full_id, cmd)
    _out, stderr, rc = sh_argv(build_respawn_argv(cfg.container, cfg.spawn_workdir, cmd))
    if rc != 0:
        log.error("respawn_worker: docker exec -d failed for consumer %s: %s", full_id, stderr)
        return False

    time.sleep(cfg.respawn_wait_seconds)
    reappeared = [w for w in list_workers(cfg) if w["full_id"] == full_id]
    if not reappeared:
        log.error("respawn_worker: consumer %s did not appear in process list "
                   "after respawn attempt", full_id)
        return False
    log.info("respawn_worker: consumer %s confirmed running as pid %d",
              full_id, reappeared[0]["pid"])
    return True
