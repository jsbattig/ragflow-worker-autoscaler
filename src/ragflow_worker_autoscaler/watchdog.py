"""Orchestration layer: wires core.py's pure decisions to an injected
`backend` (normally docker_backend.py, or a test fake with the same call
signatures) into one watchdog cycle.

Three orthogonal responsibilities, in strict per-cycle priority order —
exactly one fires per cycle, see run_cycle():

  1. leak-recycle (safety, highest priority) — recycle a single
     over-threshold worker before it endangers the container.
  2. self-heal (restore pool health) — respawn any consumer id missing
     from the current target pool, regardless of why it's missing.
  3. autoscale (grow/shrink the pool) — only runs once the pool is
     already full and healthy. Adjusts the steady-state target worker
     count by at most one step per cycle, with hysteresis.
"""
import dataclasses
import logging
import time

from ragflow_worker_autoscaler import core

log = logging.getLogger(__name__)


@dataclasses.dataclass
class CycleArgs:
    """Per-run flags that aren't part of the deployment's persistent
    config (they change the behavior of a single invocation, not the
    tuning of the autoscaler itself)."""
    dry_run: bool = False
    once: bool = False


def self_heal(host_id, target_workers, cfg, args, backend):
    """Bring the live worker count for host_id back up to target_workers,
    regardless of why it's short. Always re-lists workers fresh so it sees
    the current state.

    Returns the list of consumer ids respawn was attempted for this cycle
    (empty if nothing was missing) — the caller uses this to decide
    whether to skip the autoscale step this cycle."""
    if host_id is None:
        return []

    live_ids = {w["consumer_id"] for w in backend.list_workers(cfg) if w["host_id"] == host_id}
    missing = core.select_self_heal_targets(live_ids, target_workers, cfg.self_heal_max_per_cycle)
    if not missing:
        return []

    log.info("self-heal: %d/%d workers alive for host_id=%s, respawning missing "
              "consumer id(s) %s", len(live_ids), target_workers, host_id, missing)
    for consumer_id in missing:
        if not backend.respawn_worker(cfg, host_id, consumer_id, args.dry_run):
            log.error("self-heal: respawn of consumer %s_%s failed — will retry "
                       "next cycle if still short", host_id, consumer_id)
    return missing


def handle_recycle(target, reason, cooldowns, cfg, args, backend):
    """Execute the kill+respawn leak-recycle for the already-selected target.

    Returns False if the caller must skip everything else this cycle
    (container confirmed down after the kill), True otherwise."""
    log.info("leak-recycle: consumer %s (pid %d, %.0fMB) — %s",
              target["full_id"], target["pid"], target["rss_mb"], reason)

    if args.dry_run:
        log.info("DRY-RUN: would kill pid %d and respawn consumer %s",
                  target["pid"], target["full_id"])
        cooldowns[target["consumer_id"]] = time.time()
        return True

    if not backend.kill_worker(cfg, target["pid"], dry_run=False):
        log.error("failed to kill pid %d — aborting recycle, NOT respawning",
                   target["pid"])
        cooldowns[target["consumer_id"]] = time.time()
        return True

    cooldowns[target["consumer_id"]] = time.time()

    if not backend.container_is_running(cfg):
        log.critical("container %s is no longer running after killing pid %d — "
                     "NOT attempting respawn or self-heal, this needs immediate "
                     "human attention", cfg.container, target["pid"])
        return False

    if not backend.respawn_worker(cfg, target["host_id"], target["consumer_id"], dry_run=False):
        log.error("respawn of consumer %s failed — worker count is now short by "
                   "one, self-heal will retry it next cycle", target["full_id"])
    return True


def handle_autoscale(anon_mb, workers, autoscale_state, cfg, args, backend, now=None):
    """Adjust the autoscaler's dynamic worker target by at most one step
    this cycle, and — only on a scale-DOWN step — actively shrink the pool
    by killing the single largest live worker (no respawn)."""
    if now is None:
        now = time.time()

    current_target = autoscale_state["target"]
    new_target, direction, reason = core.compute_next_target(
        current_target=current_target, anon_mb=anon_mb, now=now,
        last_direction=autoscale_state["last_direction"],
        last_direction_change_time=autoscale_state["last_direction_change_time"],
        min_alive=cfg.min_alive, max_workers=cfg.max_workers,
        anon_ceiling_mb=cfg.anon_ceiling_mb,
        scale_up_headroom_mb=cfg.scale_up_headroom_mb,
        scale_down_margin_mb=cfg.scale_down_margin_mb,
        direction_change_cooldown_seconds=cfg.direction_change_cooldown_seconds,
    )

    if direction is None:
        log.info("autoscale: no change (target=%d) — %s", current_target, reason)
        return

    log.info("autoscale: %s", reason)

    if direction != autoscale_state["last_direction"]:
        autoscale_state["last_direction_change_time"] = now
    autoscale_state["last_direction"] = direction
    autoscale_state["target"] = new_target

    if direction == "down" and len(workers) > new_target:
        target_worker = max(workers, key=lambda w: w["rss_mb"])
        log.info("autoscale scale-down: killing largest worker %s (pid %d, %.0fMB) "
                  "to shrink pool toward new target %d (no respawn)",
                  target_worker["full_id"], target_worker["pid"],
                  target_worker["rss_mb"], new_target)
        if args.dry_run:
            log.info("DRY-RUN: would kill pid %d (autoscale shrink, no respawn)",
                      target_worker["pid"])
        else:
            backend.kill_worker(cfg, target_worker["pid"], dry_run=False)


def run_cycle(cooldowns, autoscale_state, cfg, args, backend):
    """One pass. Exactly one of leak-recycle / self-heal / autoscale acts
    per cycle, in that priority order: leak-recycle first (safety), then
    self-heal (restore the pool to full health before considering growth),
    then autoscale (only grows or shrinks once the pool is already full
    and healthy)."""
    if not backend.container_is_running(cfg):
        log.error("container %s is not running — skipping cycle", cfg.container)
        return

    workers = backend.list_workers(cfg)
    if not workers:
        log.error("no workers found at all — cannot derive host_id, skipping "
                   "cycle (this needs human attention)")
        return

    host_id = core.derive_host_id(workers)
    anon_mb = backend.container_anon_mb(cfg)
    log.info("run_cycle: %d workers alive (host_id=%s), target=%d, anon_mem=%s",
              len(workers), host_id, autoscale_state["target"],
              f"{anon_mb:.0f}MB" if anon_mb is not None else "unknown")

    # (a) leak-recycle — safety first
    target, reason = core.select_recycle_target(
        workers, now=time.time(), cooldowns=cooldowns,
        max_worker_rss_mb=cfg.max_worker_rss_mb, anon_mb=anon_mb,
        anon_ceiling_mb=cfg.anon_ceiling_mb, cooldown_seconds=cfg.cooldown_seconds,
        min_alive=cfg.min_alive,
    )
    if target is not None:
        handle_recycle(target, reason, cooldowns, cfg, args, backend)
        return
    log.info("no leak-recycle needed — %s", reason)

    # (b) self-heal — restore pool to current target before considering growth
    missing = self_heal(host_id, autoscale_state["target"], cfg, args, backend)
    if missing:
        return

    # (c) autoscale — only once the pool is already full and healthy
    handle_autoscale(anon_mb, workers, autoscale_state, cfg, args, backend)


def main_loop(cfg, args, backend):
    """Run cycles forever at cfg.tick_interval_seconds, or a single pass
    if args.once. Exceptions from a single cycle are logged and swallowed
    so a transient docker hiccup doesn't kill the whole watchdog process."""
    cooldowns = {}
    autoscale_state = {
        "target": cfg.target_workers,
        "last_direction": None,
        "last_direction_change_time": float("-inf"),
    }

    if getattr(args, "once", False):
        run_cycle(cooldowns, autoscale_state, cfg, args, backend)
        return

    while True:
        try:
            run_cycle(cooldowns, autoscale_state, cfg, args, backend)
        except Exception:
            log.exception("run_cycle failed; continuing")
        time.sleep(cfg.tick_interval_seconds)
