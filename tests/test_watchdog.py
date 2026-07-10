"""Tests for ragflow_worker_autoscaler.watchdog — the orchestration layer
that wires core.py's pure decisions to docker_backend.py's effectful calls.

Per the anti-mock rule these tests do NOT mock docker_backend's functions
with a mocking framework; instead run_cycle/self_heal/handle_autoscale/
handle_recycle accept an explicit `backend` object (dependency injection),
and tests pass in a small fake-but-real backend (plain functions, no
docker involved) that behaves like a real container would. This keeps
watchdog.py's own logic — the orchestration/priority-ordering — genuinely
exercised without pretending subprocess calls succeeded."""
import ragflow_worker_autoscaler.config as config
import ragflow_worker_autoscaler.watchdog as watchdog


def _cfg(**overrides):
    base = dict(
        container="c",
        worker_pattern=r"^python3 worker\.py --id (?P<full_id>\S+)$",
        spawn_command_template="python3 worker.py --id {host_id}_{consumer_id}",
        min_alive=1,
        target_workers=2,
        max_workers=4,
        self_heal_max_per_cycle=2,
    )
    base.update(overrides)
    return config.AutoscalerConfig(**base)


class FakeBackend:
    """A small, fully real (non-mock) fake standing in for docker_backend:
    plain Python state + functions with the exact same call signature as
    the real module, no docker/subprocess involved. This is a fake we
    control, not a mock framework recording call expectations."""

    def __init__(self, workers=None, anon_mb=1000, running=True):
        self.workers = workers or []
        self.anon_mb = anon_mb
        self.running = running
        self.killed = []
        self.respawned = []

    def list_workers(self, cfg):
        return list(self.workers)

    def container_anon_mb(self, cfg):
        return self.anon_mb

    def container_is_running(self, cfg):
        return self.running

    def kill_worker(self, cfg, pid, dry_run):
        self.killed.append((pid, dry_run))
        self.workers = [w for w in self.workers if w["pid"] != pid]
        return True

    def respawn_worker(self, cfg, host_id, consumer_id, dry_run):
        self.respawned.append((host_id, consumer_id, dry_run))
        if not dry_run:
            full_id = f"{host_id}_{consumer_id}"
            self.workers.append({
                "pid": 99000 + len(self.workers), "host_id": host_id,
                "consumer_id": consumer_id, "full_id": full_id,
                "rss_mb": 500, "etime": "00:00:01",
            })
        return True


class FailingBackend(FakeBackend):
    """A FakeBackend variant whose kill_worker/respawn_worker report
    failure without raising — exercises the error-logging branches in
    watchdog.py that a fully-happy-path fake never reaches."""

    def __init__(self, *args, fail_kill=False, fail_respawn=False, **kwargs):
        super().__init__(*args, **kwargs)
        self.fail_kill = fail_kill
        self.fail_respawn = fail_respawn

    def kill_worker(self, cfg, pid, dry_run):
        self.killed.append((pid, dry_run))
        if self.fail_kill:
            return False
        self.workers = [w for w in self.workers if w["pid"] != pid]
        return True

    def respawn_worker(self, cfg, host_id, consumer_id, dry_run):
        self.respawned.append((host_id, consumer_id, dry_run))
        if self.fail_respawn:
            return False
        if not dry_run:
            full_id = f"{host_id}_{consumer_id}"
            self.workers.append({
                "pid": 99000 + len(self.workers), "host_id": host_id,
                "consumer_id": consumer_id, "full_id": full_id,
                "rss_mb": 500, "etime": "00:00:01",
            })
        return True


def _w(pid, consumer_id, rss_mb, host_id="hostA"):
    return {
        "pid": pid, "host_id": host_id, "consumer_id": consumer_id,
        "full_id": f"{host_id}_{consumer_id}", "rss_mb": rss_mb, "etime": "01:00:00",
    }


# ── self_heal ────────────────────────────────────────────────────

def test_self_heal_respawns_missing_consumers():
    backend = FakeBackend(workers=[_w(1, "0", 500)])
    cfg = _cfg(min_alive=1, target_workers=2)
    args = watchdog.CycleArgs(dry_run=False)
    missing = watchdog.self_heal("hostA", 2, cfg, args, backend)
    assert missing == ["1"]
    assert backend.respawned == [("hostA", "1", False)]


def test_self_heal_none_missing_when_full():
    backend = FakeBackend(workers=[_w(1, "0", 500), _w(2, "1", 500)])
    cfg = _cfg(min_alive=1, target_workers=2)
    args = watchdog.CycleArgs(dry_run=False)
    missing = watchdog.self_heal("hostA", 2, cfg, args, backend)
    assert missing == []
    assert backend.respawned == []


def test_self_heal_none_when_host_id_is_none():
    backend = FakeBackend(workers=[])
    cfg = _cfg()
    args = watchdog.CycleArgs(dry_run=False)
    missing = watchdog.self_heal(None, 2, cfg, args, backend)
    assert missing == []
    assert backend.respawned == []


# ── handle_recycle ───────────────────────────────────────────────

def test_handle_recycle_kills_and_respawns_target():
    backend = FakeBackend(workers=[_w(1, "0", 6000), _w(2, "1", 500)], running=True)
    cfg = _cfg(min_alive=1, max_worker_rss_mb=3072)
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    target = {"pid": 1, "host_id": "hostA", "consumer_id": "0", "full_id": "hostA_0", "rss_mb": 6000}
    result = watchdog.handle_recycle(target, "over threshold", cooldowns, cfg, args, backend)
    assert result is True
    assert backend.killed == [(1, False)]
    assert backend.respawned == [("hostA", "0", False)]
    assert "0" in cooldowns


def test_handle_recycle_dry_run_takes_no_real_action():
    backend = FakeBackend(workers=[_w(1, "0", 6000)])
    cfg = _cfg(min_alive=1)
    args = watchdog.CycleArgs(dry_run=True)
    cooldowns = {}
    target = {"pid": 1, "host_id": "hostA", "consumer_id": "0", "full_id": "hostA_0", "rss_mb": 6000}
    result = watchdog.handle_recycle(target, "reason", cooldowns, cfg, args, backend)
    assert result is True
    assert backend.killed == []
    assert backend.respawned == []
    assert "0" in cooldowns


def test_handle_recycle_aborts_further_action_if_container_died():
    backend = FakeBackend(workers=[_w(1, "0", 6000)], running=False)
    cfg = _cfg(min_alive=1)
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    target = {"pid": 1, "host_id": "hostA", "consumer_id": "0", "full_id": "hostA_0", "rss_mb": 6000}
    result = watchdog.handle_recycle(target, "reason", cooldowns, cfg, args, backend)
    assert result is False
    assert backend.respawned == []


# ── handle_autoscale ─────────────────────────────────────────────

def test_handle_autoscale_scales_up_target_without_killing():
    backend = FakeBackend(workers=[_w(1, "0", 500), _w(2, "1", 500)], anon_mb=1000)
    cfg = _cfg(target_workers=2, max_workers=4, anon_ceiling_mb=10000,
               scale_up_headroom_mb=4000, scale_down_margin_mb=1000)
    args = watchdog.CycleArgs(dry_run=False)
    state = {"target": 2, "last_direction": None, "last_direction_change_time": float("-inf")}
    watchdog.handle_autoscale(1000, backend.workers, state, cfg, args, backend, now=10_000)
    assert state["target"] == 3
    assert backend.killed == []


def test_handle_autoscale_scales_down_and_kills_largest_worker():
    workers = [_w(1, "0", 3000), _w(2, "1", 1000)]
    backend = FakeBackend(workers=workers, anon_mb=9500)
    cfg = _cfg(target_workers=2, min_alive=1, anon_ceiling_mb=10000,
               scale_up_headroom_mb=4000, scale_down_margin_mb=1000)
    args = watchdog.CycleArgs(dry_run=False)
    state = {"target": 2, "last_direction": None, "last_direction_change_time": float("-inf")}
    watchdog.handle_autoscale(9500, workers, state, cfg, args, backend, now=10_000)
    assert state["target"] == 1
    assert backend.killed == [(1, False)]  # largest worker, no respawn


# ── run_cycle: priority ordering ─────────────────────────────────

def test_run_cycle_skips_everything_if_container_not_running():
    backend = FakeBackend(workers=[_w(1, "0", 500)], running=False)
    cfg = _cfg()
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    state = {"target": 2, "last_direction": None, "last_direction_change_time": float("-inf")}
    watchdog.run_cycle(cooldowns, state, cfg, args, backend)
    assert backend.killed == []
    assert backend.respawned == []


def test_run_cycle_prioritizes_recycle_over_self_heal_and_autoscale():
    # one worker is short (target=3, only 1 alive) AND the alive one is
    # over the per-worker RSS threshold — recycle must win, self-heal
    # must NOT also fire in the same cycle.
    backend = FakeBackend(workers=[_w(1, "0", 6000)], anon_mb=1000, running=True)
    cfg = _cfg(min_alive=1, max_worker_rss_mb=3072, target_workers=3, max_workers=4)
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    state = {"target": 3, "last_direction": None, "last_direction_change_time": float("-inf")}
    watchdog.run_cycle(cooldowns, state, cfg, args, backend)
    assert backend.killed == [(1, False)]
    # respawn happened as part of the recycle's own respawn step, not self-heal
    assert backend.respawned == [("hostA", "0", False)]


def test_run_cycle_self_heal_runs_when_no_recycle_needed():
    backend = FakeBackend(workers=[_w(1, "0", 500)], anon_mb=1000, running=True)
    cfg = _cfg(min_alive=1, max_worker_rss_mb=3072, target_workers=2, max_workers=4)
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    state = {"target": 2, "last_direction": None, "last_direction_change_time": float("-inf")}
    watchdog.run_cycle(cooldowns, state, cfg, args, backend)
    assert backend.killed == []
    assert backend.respawned == [("hostA", "1", False)]
    assert state["target"] == 2  # autoscale did NOT also run this cycle


def test_run_cycle_autoscale_runs_only_when_pool_full_and_healthy():
    backend = FakeBackend(workers=[_w(1, "0", 500), _w(2, "1", 500)], anon_mb=1000, running=True)
    cfg = _cfg(min_alive=1, max_worker_rss_mb=3072, target_workers=2, max_workers=4,
               anon_ceiling_mb=10000, scale_up_headroom_mb=4000, scale_down_margin_mb=1000)
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    state = {"target": 2, "last_direction": None, "last_direction_change_time": float("-inf")}
    watchdog.run_cycle(cooldowns, state, cfg, args, backend)
    assert backend.killed == []
    assert backend.respawned == []
    assert state["target"] == 3


def test_run_cycle_no_workers_at_all_skips_cycle_safely():
    backend = FakeBackend(workers=[], running=True)
    cfg = _cfg()
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    state = {"target": 2, "last_direction": None, "last_direction_change_time": float("-inf")}
    watchdog.run_cycle(cooldowns, state, cfg, args, backend)
    assert backend.killed == []
    assert backend.respawned == []


# ── self_heal / handle_recycle error branches ──────────────────────

def test_self_heal_logs_error_when_respawn_fails_but_still_reports_missing():
    backend = FailingBackend(workers=[_w(1, "0", 500)], fail_respawn=True)
    cfg = _cfg(min_alive=1, target_workers=2)
    args = watchdog.CycleArgs(dry_run=False)
    missing = watchdog.self_heal("hostA", 2, cfg, args, backend)
    assert missing == ["1"]
    assert backend.respawned == [("hostA", "1", False)]


def test_handle_recycle_aborts_and_does_not_respawn_when_kill_fails():
    backend = FailingBackend(workers=[_w(1, "0", 6000)], fail_kill=True)
    cfg = _cfg(min_alive=1)
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    target = {"pid": 1, "host_id": "hostA", "consumer_id": "0", "full_id": "hostA_0", "rss_mb": 6000}
    result = watchdog.handle_recycle(target, "reason", cooldowns, cfg, args, backend)
    assert result is True  # cycle continues, but nothing was respawned
    assert backend.killed == [(1, False)]
    assert backend.respawned == []
    assert "0" in cooldowns


def test_handle_recycle_logs_error_when_respawn_after_kill_fails():
    backend = FailingBackend(workers=[_w(1, "0", 6000)], fail_respawn=True, running=True)
    cfg = _cfg(min_alive=1)
    args = watchdog.CycleArgs(dry_run=False)
    cooldowns = {}
    target = {"pid": 1, "host_id": "hostA", "consumer_id": "0", "full_id": "hostA_0", "rss_mb": 6000}
    result = watchdog.handle_recycle(target, "reason", cooldowns, cfg, args, backend)
    assert result is True
    assert backend.killed == [(1, False)]
    assert backend.respawned == [("hostA", "0", False)]


# ── handle_autoscale extra branches ────────────────────────────────

def test_handle_autoscale_dead_zone_makes_no_change():
    backend = FakeBackend(workers=[_w(1, "0", 500), _w(2, "1", 500)], anon_mb=7000)
    cfg = _cfg(target_workers=2, max_workers=4, anon_ceiling_mb=10000,
               scale_up_headroom_mb=4000, scale_down_margin_mb=1000)
    args = watchdog.CycleArgs(dry_run=False)
    state = {"target": 2, "last_direction": None, "last_direction_change_time": float("-inf")}
    # headroom = 10000-7000 = 3000, strictly inside (margin=1000, headroom=4000)
    watchdog.handle_autoscale(7000, backend.workers, state, cfg, args, backend, now=10_000)
    assert state["target"] == 2
    assert backend.killed == []


def test_handle_autoscale_scale_down_dry_run_does_not_kill():
    workers = [_w(1, "0", 3000), _w(2, "1", 1000)]
    backend = FakeBackend(workers=workers, anon_mb=9500)
    cfg = _cfg(target_workers=2, min_alive=1, anon_ceiling_mb=10000,
               scale_up_headroom_mb=4000, scale_down_margin_mb=1000)
    args = watchdog.CycleArgs(dry_run=True)
    state = {"target": 2, "last_direction": None, "last_direction_change_time": float("-inf")}
    watchdog.handle_autoscale(9500, workers, state, cfg, args, backend, now=10_000)
    assert state["target"] == 1
    assert backend.killed == []  # dry-run: decision made, but nothing actually killed


# ── main_loop ────────────────────────────────────────────────────

def test_main_loop_runs_once_and_returns_when_args_once_true():
    backend = FakeBackend(workers=[_w(1, "0", 500)], running=True)
    cfg = _cfg(target_workers=1, min_alive=1)
    args = watchdog.CycleArgs(dry_run=False, once=True)
    watchdog.main_loop(cfg, args, backend)  # must return, not loop forever


class _AlwaysRaisingBackend(FakeBackend):
    def container_is_running(self, cfg):
        raise RuntimeError("simulated docker failure")


def test_main_loop_swallows_cycle_exceptions_and_keeps_looping(monkeypatch):
    import pytest

    backend = _AlwaysRaisingBackend()
    cfg = _cfg()
    args = watchdog.CycleArgs(dry_run=False, once=False)

    sleep_calls = []

    def fake_sleep(seconds):
        sleep_calls.append(seconds)
        raise StopIteration("stop the otherwise-infinite loop after one tick")

    monkeypatch.setattr(watchdog.time, "sleep", fake_sleep)

    with pytest.raises(StopIteration):
        watchdog.main_loop(cfg, args, backend)

    assert sleep_calls == [cfg.tick_interval_seconds]
