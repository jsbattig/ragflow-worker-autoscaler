"""System-level end-to-end test: drives the REAL watchdog.run_cycle()
(and handle_autoscale(), for the timing-sensitive hysteresis assertions)
control-loop steps repeatedly against a real, multi-worker fake fleet
inside a real Docker container.

Nothing here is mocked. run_cycle, docker_backend's real `docker exec`
calls, and the container are all genuinely exercised. The only things
this test controls deterministically are (a) the fake worker's simulated
memory use, via a `--leak-mb` flag that holds and touches a real
bytearray so the process's real RSS actually grows, and (b) the `now`
timestamp parameter handle_autoscale() already accepts for testability
— both are the correct way to test time/memory-dependent logic without
flaky real sleeps or real memory pressure.

Individually, core.py's decision functions are unit tested and
docker_backend.py's effectful calls are integration tested (see
test_docker_backend_integration.py) — but nothing previously proved
recycle + self-heal + autoscale work together as the running system
would actually behave, cycle over cycle, against real processes. This
file closes that gap.

`memory_stat_path` deliberately points at a HOST-side file (not a path
inside the container): docker_backend.container_anon_mb() reads it with
a plain host-side `cat` (mirroring the real deployment, where the
watchdog runs alongside the container and reads its cgroup path off the
host filesystem) — so a host-side file is the only way to genuinely
exercise that real code path here.
"""
import subprocess
import time
from pathlib import Path

import pytest

import ragflow_worker_autoscaler.config as config
import ragflow_worker_autoscaler.docker_backend as backend
import ragflow_worker_autoscaler.watchdog as watchdog
from tests.conftest import docker_available

WORKER_PATTERN = r'^python3 /fakeworker\.py --id (?P<full_id>\S+)(?: --leak-mb \d+)?$'
SPAWN_TEMPLATE = "python3 /fakeworker.py --id {host_id}_{consumer_id}"

# leak_mb chosen well clear of both the ~15MB alpine-python3 baseline RSS
# (so a non-leaking worker never falsely trips the threshold) and
# MAX_WORKER_RSS_MB (so a leaking worker unambiguously does).
MAX_WORKER_RSS_MB = 50
LEAK_MB = 150

# anon_ceiling_mb / margins are independent of real process RSS (driven
# entirely by the fake memory.stat file), sized for fast, clearly
# distinguishable dead-zone / scale-up / scale-down readings.
ANON_CEILING_MB = 1000
SCALE_DOWN_MARGIN_MB = 100
SCALE_UP_HEADROOM_MB = 400
DIRECTION_CHANGE_COOLDOWN_SECONDS = 300
DEAD_ZONE_ANON_MB = 700  # headroom=300, strictly between margin(100) and up(400)

FAKEWORKER_SCRIPT = '''\
import argparse
import time

parser = argparse.ArgumentParser()
parser.add_argument("--id", required=True)
parser.add_argument("--leak-mb", type=int, default=0)
args = parser.parse_args()

_held = None
if args.leak_mb:
    _held = bytearray(args.leak_mb * 1024 * 1024)
    for i in range(0, len(_held), 4096):
        _held[i] = 1

while True:
    time.sleep(3600)
'''

pytestmark = pytest.mark.skipif(
    not docker_available(),
    reason="docker CLI/daemon not available in this environment",
)


# ── fleet/container helpers ─────────────────────────────────────────

@pytest.fixture(scope="module")
def container_with_fakeworker(running_alpine_container):
    """Write the fake-worker script into the shared container once per
    module (real `docker exec -i ... cat > /fakeworker.py`, no mocking)."""
    subprocess.run(
        ["docker", "exec", "-i", running_alpine_container, "sh", "-c", "cat > /fakeworker.py"],
        input=FAKEWORKER_SCRIPT, text=True, check=True,
    )
    return running_alpine_container


def write_fake_anon_mb(stat_path, anon_mb):
    """Write a cgroup-v2 memory.stat-shaped file (the exact `anon <bytes>`
    line format core.parse_memory_stat_anon_mb expects) to a real host
    path, giving deterministic control over what the autoscaler perceives
    as container anon memory without real memory pressure."""
    anon_bytes = int(anon_mb * 1024 * 1024)
    stat_path.write_text(f"anon {anon_bytes}\nfile 1048576\n")


def real_worker_pids(cfg, host_id):
    """consumer_id -> pid for every real, currently-alive fakeworker
    matching host_id, read fresh via the real docker_backend.list_workers."""
    return {w["consumer_id"]: w["pid"] for w in backend.list_workers(cfg) if w["host_id"] == host_id}


def kill_all_fakeworkers(cfg):
    """Force-kill every fakeworker process in the container (any
    host_id), from OUTSIDE the autoscaler, for clean per-test isolation
    on a container shared (module-scoped) across this file's tests."""
    for w in backend.list_workers(cfg):
        subprocess.run(["docker", "exec", cfg.container, "kill", "-9", str(w["pid"])],
                        capture_output=True)


def spawn_leaking_worker(cfg, host_id, consumer_id, leak_mb):
    """Directly docker-exec-launch a fakeworker with --leak-mb, bypassing
    the autoscaler's own spawn_command_template (which has no leak
    knob) — this simulates a worker that has grown into a leak, exactly
    the real-world scenario leak-recycle exists to catch."""
    full_id = f"{host_id}_{consumer_id}"
    cmd = f"python3 /fakeworker.py --id {full_id} --leak-mb {leak_mb}"
    subprocess.run(["docker", "exec", "-d", "-w", "/", cfg.container, "bash", "-c", cmd],
                    check=True, capture_output=True)

    # Bounded poll for the leaking process to land and its RSS to actually
    # reflect the held+touched bytearray (mirrors docker_backend's own
    # respawn_wait_seconds settle pattern).
    for _ in range(20):
        workers = [w for w in backend.list_workers(cfg) if w["full_id"] == full_id]
        if workers and workers[0]["rss_mb"] >= leak_mb:
            return workers[0]["pid"]
        time.sleep(0.5)
    pytest.fail(f"leaking worker {full_id} never landed with rss >= {leak_mb}MB")


# ── fixtures ─────────────────────────────────────────────────────────

@pytest.fixture
def cfg(container_with_fakeworker, tmp_path):
    stat_path = tmp_path / "fake_memory.stat"
    write_fake_anon_mb(stat_path, anon_mb=DEAD_ZONE_ANON_MB)
    return config.AutoscalerConfig(
        container=container_with_fakeworker,
        worker_pattern=WORKER_PATTERN,
        spawn_command_template=SPAWN_TEMPLATE,
        memory_stat_path=str(stat_path),
        spawn_workdir="/",
        max_worker_rss_mb=MAX_WORKER_RSS_MB,
        anon_ceiling_mb=ANON_CEILING_MB,
        cooldown_seconds=0,
        min_alive=2,
        sigterm_wait_seconds=3,
        sigkill_wait_seconds=3,
        respawn_wait_seconds=1,
        target_workers=2,
        max_workers=6,
        self_heal_max_per_cycle=2,
        scale_up_headroom_mb=SCALE_UP_HEADROOM_MB,
        scale_down_margin_mb=SCALE_DOWN_MARGIN_MB,
        direction_change_cooldown_seconds=DIRECTION_CHANGE_COOLDOWN_SECONDS,
    )


@pytest.fixture
def cooldowns():
    return {}


@pytest.fixture
def autoscale_state(cfg):
    return {
        "target": cfg.target_workers,
        "last_direction": None,
        "last_direction_change_time": float("-inf"),
    }


@pytest.fixture
def args():
    return watchdog.CycleArgs(dry_run=False, once=False)


@pytest.fixture(autouse=True)
def _clean_fleet(cfg):
    """Kill every fakeworker before AND after each test so the three
    scenarios (sharing one module-scoped container) never see each
    other's leftovers — real process cleanup, not a mock reset."""
    kill_all_fakeworkers(cfg)
    yield
    kill_all_fakeworkers(cfg)


# ── Scenario 1: self-heal ────────────────────────────────────────────

def test_self_heal_respawns_after_external_kill(cfg, cooldowns, autoscale_state, args):
    host_id = "selfheal"
    assert backend.respawn_worker(cfg, host_id, "0", dry_run=False) is True

    watchdog.run_cycle(cooldowns, autoscale_state, cfg, args, backend)

    workers = real_worker_pids(cfg, host_id)
    assert set(workers) == {"0", "1"}
    assert autoscale_state["target"] == 2  # self-heal fired, autoscale never reached

    victim_pid = workers["1"]
    subprocess.run(["docker", "exec", cfg.container, "kill", "-9", str(victim_pid)],
                    check=True, capture_output=True)

    for _ in range(10):
        if "1" not in real_worker_pids(cfg, host_id):
            break
        time.sleep(0.5)
    assert set(real_worker_pids(cfg, host_id)) == {"0"}

    watchdog.run_cycle(cooldowns, autoscale_state, cfg, args, backend)

    healed = real_worker_pids(cfg, host_id)
    assert set(healed) == {"0", "1"}
    assert healed["1"] != victim_pid  # a genuinely new real process, not the same one
    assert healed["0"] == workers["0"]  # untouched throughout


# ── Scenario 2: leak-recycle ─────────────────────────────────────────

def test_leak_recycle_replaces_over_threshold_worker(cfg, cooldowns, autoscale_state, args):
    host_id = "leakhost"
    backend.respawn_worker(cfg, host_id, "0", dry_run=False)
    backend.respawn_worker(cfg, host_id, "1", dry_run=False)
    before = real_worker_pids(cfg, host_id)
    assert set(before) == {"0", "1"}

    subprocess.run(["docker", "exec", cfg.container, "kill", "-9", str(before["1"])],
                    check=True, capture_output=True)
    leak_pid = spawn_leaking_worker(cfg, host_id, "1", leak_mb=LEAK_MB)
    assert backend.container_is_running(cfg) is True

    watchdog.run_cycle(cooldowns, autoscale_state, cfg, args, backend)

    after = real_worker_pids(cfg, host_id)
    assert set(after) == {"0", "1"}  # never dropped below min_alive=2 during recycle
    assert after["1"] != leak_pid  # the leaking pid is gone
    assert after["0"] == before["0"]  # unrelated worker untouched
    assert backend.container_is_running(cfg) is True


# ── Scenario 3: autoscale up/down + no dead-zone oscillation ────────

def test_autoscale_grows_then_shrinks_with_no_dead_zone_oscillation(
    cfg, cooldowns, autoscale_state, args,
):
    host_id = "scalehost"
    backend.respawn_worker(cfg, host_id, "0", dry_run=False)
    backend.respawn_worker(cfg, host_id, "1", dry_run=False)
    assert autoscale_state["target"] == 2

    stat_path = Path(cfg.memory_stat_path)
    now = 1_000_000.0

    # 1. generous headroom -> scale UP by one step (target only, no spawn yet)
    write_fake_anon_mb(stat_path, anon_mb=500)  # headroom=500 >= up(400)
    workers = backend.list_workers(cfg)
    anon_mb = backend.container_anon_mb(cfg)
    watchdog.handle_autoscale(anon_mb, workers, autoscale_state, cfg, args, backend, now=now)
    assert autoscale_state["target"] == 3
    assert autoscale_state["last_direction"] == "up"
    assert set(real_worker_pids(cfg, host_id)) == {"0", "1"}  # not spawned yet

    # self-heal fills the new slot on a subsequent cycle
    watchdog.run_cycle(cooldowns, autoscale_state, cfg, args, backend)
    assert set(real_worker_pids(cfg, host_id)) == {"0", "1", "2"}

    # 2. two consecutive dead-zone readings -> target must NOT change (no oscillation)
    write_fake_anon_mb(stat_path, anon_mb=DEAD_ZONE_ANON_MB)  # headroom=300, in (100, 400)
    workers = backend.list_workers(cfg)
    anon_mb = backend.container_anon_mb(cfg)
    watchdog.handle_autoscale(anon_mb, workers, autoscale_state, cfg, args, backend, now=now + 10)
    assert autoscale_state["target"] == 3
    watchdog.handle_autoscale(anon_mb, workers, autoscale_state, cfg, args, backend, now=now + 20)
    assert autoscale_state["target"] == 3

    # 3. near ceiling, past the direction-change cooldown -> scale DOWN, pool
    #    actively trimmed (no respawn)
    write_fake_anon_mb(stat_path, anon_mb=920)  # headroom=80 <= margin(100)
    workers = backend.list_workers(cfg)
    anon_mb = backend.container_anon_mb(cfg)
    later = now + DIRECTION_CHANGE_COOLDOWN_SECONDS + 10
    watchdog.handle_autoscale(anon_mb, workers, autoscale_state, cfg, args, backend, now=later)
    assert autoscale_state["target"] == 2
    assert autoscale_state["last_direction"] == "down"

    for _ in range(10):
        if len(real_worker_pids(cfg, host_id)) == 2:
            break
        time.sleep(0.5)
    trimmed = real_worker_pids(cfg, host_id)
    assert len(trimmed) == 2  # shrunk to match the new target
    assert "3" not in trimmed  # no thundering-herd respawn back to old target
