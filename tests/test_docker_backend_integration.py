"""Real (non-mocked) integration tests for docker_backend.py's effectful
functions, driven against an actual disposable Docker container — per the
anti-mock rule, faking subprocess.run to pretend docker behaved a certain
way would validate nothing real, so instead these tests spin up a real
`alpine` container (procps + bash + python3 installed at start) and drive
list_workers / respawn_worker / kill_worker / container_is_running /
container_anon_mb against it for real.

Skipped automatically (module-level) if the `docker` CLI or daemon isn't
available in the current environment — CI machines without a docker socket
still get the rest of the (mocked-free, pure) test suite."""
import shutil
import subprocess
import time

import pytest

import ragflow_worker_autoscaler.config as config
import ragflow_worker_autoscaler.docker_backend as backend

CONTAINER_NAME = "ragflow-worker-autoscaler-test-container"
WORKER_PATTERN = r'^python3 -c import time; time\.sleep\(9999\) --id (?P<full_id>\S+)$'
SPAWN_TEMPLATE = 'python3 -c "import time; time.sleep(9999)" --id {host_id}_{consumer_id}'


def _docker_available():
    if shutil.which("docker") is None:
        return False
    try:
        r = subprocess.run(["docker", "info"], capture_output=True, timeout=10)
        return r.returncode == 0
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not _docker_available(),
    reason="docker CLI/daemon not available in this environment",
)


@pytest.fixture(scope="module")
def running_container():
    subprocess.run(["docker", "rm", "-f", CONTAINER_NAME], capture_output=True)
    subprocess.run([
        "docker", "run", "-d", "--name", CONTAINER_NAME, "alpine:latest",
        "sh", "-c",
        "apk add --no-cache procps bash python3 >/dev/null 2>&1 && sleep infinity",
    ], check=True, capture_output=True)

    # Bounded poll (max 30s) for the package install to finish rather than
    # a blind sleep — anti-unbounded-loop: capped iteration count.
    for _ in range(30):
        r = subprocess.run(
            ["docker", "exec", CONTAINER_NAME, "which", "python3", "bash", "ps"],
            capture_output=True, text=True,
        )
        if r.returncode == 0:
            break
        time.sleep(1)
    else:
        pytest.fail("test container never finished installing procps/bash/python3")

    yield CONTAINER_NAME
    subprocess.run(["docker", "rm", "-f", CONTAINER_NAME], capture_output=True)


@pytest.fixture
def cfg(running_container):
    return config.AutoscalerConfig(
        container=running_container,
        worker_pattern=WORKER_PATTERN,
        spawn_command_template=SPAWN_TEMPLATE,
        spawn_workdir="/",
        sigterm_wait_seconds=5,
        sigkill_wait_seconds=5,
        respawn_wait_seconds=1,
    )


# ── container_is_running ──────────────────────────────────────────

def test_container_is_running_true_for_real_running_container(cfg):
    assert backend.container_is_running(cfg) is True


def test_container_is_running_false_for_nonexistent_container(cfg):
    bogus = config.AutoscalerConfig(
        container="definitely-does-not-exist-xyz",
        worker_pattern=WORKER_PATTERN,
        spawn_command_template=SPAWN_TEMPLATE,
    )
    assert backend.container_is_running(bogus) is False


# ── list_workers / respawn_worker ─────────────────────────────────

def test_list_workers_empty_when_no_matching_processes(cfg):
    # nothing spawned yet under this full_id in a fresh container
    workers = backend.list_workers(cfg)
    assert all(w["full_id"] != "integrationhost_9" for w in workers)


def test_respawn_worker_spawns_and_list_workers_finds_it(cfg):
    ok = backend.respawn_worker(cfg, "integrationhost", "0", dry_run=False)
    assert ok is True

    workers = backend.list_workers(cfg)
    matching = [w for w in workers if w["full_id"] == "integrationhost_0"]
    assert len(matching) == 1
    assert matching[0]["host_id"] == "integrationhost"
    assert matching[0]["consumer_id"] == "0"
    assert matching[0]["rss_mb"] > 0


def test_respawn_worker_does_not_double_spawn_if_already_running(cfg):
    backend.respawn_worker(cfg, "integrationhost", "1", dry_run=False)
    before = [w for w in backend.list_workers(cfg) if w["full_id"] == "integrationhost_1"]
    assert len(before) == 1

    backend.respawn_worker(cfg, "integrationhost", "1", dry_run=False)
    after = [w for w in backend.list_workers(cfg) if w["full_id"] == "integrationhost_1"]
    assert len(after) == 1  # still exactly one — no double-spawn
    assert after[0]["pid"] == before[0]["pid"]  # same process, not a new one


def test_respawn_worker_dry_run_spawns_nothing(cfg):
    ok = backend.respawn_worker(cfg, "integrationhost", "2", dry_run=True)
    assert ok is True
    workers = [w for w in backend.list_workers(cfg) if w["full_id"] == "integrationhost_2"]
    assert workers == []


# ── kill_worker ────────────────────────────────────────────────────

def test_kill_worker_sigterm_kills_real_process(cfg):
    backend.respawn_worker(cfg, "integrationhost", "3", dry_run=False)
    workers = [w for w in backend.list_workers(cfg) if w["full_id"] == "integrationhost_3"]
    assert len(workers) == 1
    pid = workers[0]["pid"]

    ok = backend.kill_worker(cfg, pid, dry_run=False)
    assert ok is True

    remaining = [w for w in backend.list_workers(cfg) if w["full_id"] == "integrationhost_3"]
    assert remaining == []


def test_kill_worker_dry_run_kills_nothing(cfg):
    backend.respawn_worker(cfg, "integrationhost", "4", dry_run=False)
    workers = [w for w in backend.list_workers(cfg) if w["full_id"] == "integrationhost_4"]
    pid = workers[0]["pid"]

    ok = backend.kill_worker(cfg, pid, dry_run=True)
    assert ok is True

    still_there = [w for w in backend.list_workers(cfg) if w["full_id"] == "integrationhost_4"]
    assert len(still_there) == 1


# ── lookup_libdir ────────────────────────────────────────────────

def test_lookup_libdir_runs_real_command_in_container(running_container):
    cfg_with_lookup = config.AutoscalerConfig(
        container=running_container,
        worker_pattern=WORKER_PATTERN,
        spawn_command_template=SPAWN_TEMPLATE,
        libdir_lookup_command=["echo", "/usr/lib/fake-libdir"],
    )
    assert backend.lookup_libdir(cfg_with_lookup) == "/usr/lib/fake-libdir"


def test_lookup_libdir_returns_none_when_not_configured(cfg):
    assert backend.lookup_libdir(cfg) is None


# ── container_anon_mb (real file read, not docker) ─────────────────

def test_container_anon_mb_reads_real_file(tmp_path, cfg):
    stat_file = tmp_path / "memory.stat"
    stat_file.write_text("anon 2097152\nfile 1048576\n")
    local_cfg = config.AutoscalerConfig(
        container=cfg.container,
        worker_pattern=cfg.worker_pattern,
        spawn_command_template=cfg.spawn_command_template,
        memory_stat_path=str(stat_file),
    )
    assert backend.container_anon_mb(local_cfg) == 2.0


def test_container_anon_mb_missing_file_returns_none(cfg):
    local_cfg = config.AutoscalerConfig(
        container=cfg.container,
        worker_pattern=cfg.worker_pattern,
        spawn_command_template=cfg.spawn_command_template,
        memory_stat_path="/nonexistent/memory.stat",
    )
    assert backend.container_anon_mb(local_cfg) is None


def test_container_anon_mb_file_exists_but_no_anon_field_returns_none(tmp_path, cfg):
    stat_file = tmp_path / "memory.stat"
    stat_file.write_text("file 1048576\nkernel_stack 3342336\n")
    local_cfg = config.AutoscalerConfig(
        container=cfg.container,
        worker_pattern=cfg.worker_pattern,
        spawn_command_template=cfg.spawn_command_template,
        memory_stat_path=str(stat_file),
    )
    assert backend.container_anon_mb(local_cfg) is None


# ── error paths against a real (but nonexistent-target) docker exec ──

def test_list_workers_returns_empty_on_docker_exec_failure():
    bogus_cfg = config.AutoscalerConfig(
        container="definitely-does-not-exist-xyz",
        worker_pattern=WORKER_PATTERN,
        spawn_command_template=SPAWN_TEMPLATE,
    )
    assert backend.list_workers(bogus_cfg) == []


def test_lookup_libdir_returns_none_when_lookup_command_fails(running_container):
    cfg_with_bad_lookup = config.AutoscalerConfig(
        container=running_container,
        worker_pattern=WORKER_PATTERN,
        spawn_command_template=SPAWN_TEMPLATE,
        libdir_lookup_command=["nonexistent-binary-xyz"],
    )
    assert backend.lookup_libdir(cfg_with_bad_lookup) is None


def test_kill_worker_returns_false_on_sigterm_docker_exec_failure():
    bogus_cfg = config.AutoscalerConfig(
        container="definitely-does-not-exist-xyz",
        worker_pattern=WORKER_PATTERN,
        spawn_command_template=SPAWN_TEMPLATE,
        sigterm_wait_seconds=2,
        sigkill_wait_seconds=2,
    )
    assert backend.kill_worker(bogus_cfg, 99999, dry_run=False) is False


def test_kill_worker_escalates_to_sigkill_for_sigterm_ignoring_process(running_container):
    # a real process that traps and ignores SIGTERM, forcing kill_worker
    # to escalate to SIGKILL — proven live (manual check) that this bash
    # trap survives plain SIGTERM.
    trap_cfg = config.AutoscalerConfig(
        container=running_container,
        worker_pattern=r'^bash -c trap "" TERM; while true; do sleep 3600; done # (?P<full_id>\S+)$',
        spawn_command_template='trap "" TERM; while true; do sleep 3600; done # {host_id}_{consumer_id}',
        spawn_workdir="/",
        sigterm_wait_seconds=2,
        sigkill_wait_seconds=5,
    )
    ok = backend.respawn_worker(trap_cfg, "trapescalate", "0", dry_run=False)
    assert ok is True
    workers = [w for w in backend.list_workers(trap_cfg) if w["full_id"] == "trapescalate_0"]
    assert len(workers) == 1
    pid = workers[0]["pid"]

    killed = backend.kill_worker(trap_cfg, pid, dry_run=False)
    assert killed is True  # escalated to SIGKILL and confirmed dead

    remaining = [w for w in backend.list_workers(trap_cfg) if w["full_id"] == "trapescalate_0"]
    assert remaining == []


def test_respawn_worker_aborts_when_libdir_lookup_fails(running_container):
    cfg_with_bad_lookup = config.AutoscalerConfig(
        container=running_container,
        worker_pattern=WORKER_PATTERN,
        spawn_command_template='python3 -c "import time; time.sleep(9999)" --lib '
                                '{jemalloc_libdir} --id {host_id}_{consumer_id}',
        libdir_lookup_command=["nonexistent-binary-xyz"],
    )
    ok = backend.respawn_worker(cfg_with_bad_lookup, "libfailhost", "0", dry_run=False)
    assert ok is False


def test_respawn_worker_uses_successful_libdir_lookup(running_container):
    cfg_with_lookup = config.AutoscalerConfig(
        container=running_container,
        worker_pattern=r'^python3 -c import time; time\.sleep\(9999\) --lib '
                        r'(?P<libdir>\S+) --id (?P<full_id>\S+)$',
        spawn_command_template='python3 -c "import time; time.sleep(9999)" --lib '
                                '{jemalloc_libdir} --id {host_id}_{consumer_id}',
        libdir_lookup_command=["echo", "/usr/lib/real-lookup"],
    )
    ok = backend.respawn_worker(cfg_with_lookup, "libokhost", "0", dry_run=False)
    assert ok is True
    workers = [w for w in backend.list_workers(cfg_with_lookup) if w["full_id"] == "libokhost_0"]
    assert len(workers) == 1


def test_respawn_worker_returns_false_on_docker_exec_failure(running_container):
    bad_workdir_cfg = config.AutoscalerConfig(
        container=running_container,
        worker_pattern=WORKER_PATTERN,
        spawn_command_template=SPAWN_TEMPLATE,
        spawn_workdir="/definitely/not/a/real/directory",
    )
    ok = backend.respawn_worker(bad_workdir_cfg, "badworkdirhost", "0", dry_run=False)
    assert ok is False


def test_respawn_worker_returns_false_when_process_exits_immediately(running_container):
    quick_exit_cfg = config.AutoscalerConfig(
        container=running_container,
        worker_pattern=WORKER_PATTERN,
        spawn_command_template="true # {host_id}_{consumer_id}",
        respawn_wait_seconds=1,
    )
    ok = backend.respawn_worker(quick_exit_cfg, "quickexithost", "0", dry_run=False)
    assert ok is False
