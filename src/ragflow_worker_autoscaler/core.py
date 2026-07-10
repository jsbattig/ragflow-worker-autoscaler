"""Pure decision/parsing logic for the worker-pool autoscaler — zero I/O
(no docker, no subprocess, no filesystem). Every effectful operation
(docker exec, kill, respawn, cgroup reads) lives in docker_backend.py and
calls into these functions with already-fetched data.

Generalized from a production RAGFlow task_executor.py deployment: the
worker-match pattern and the exact spawn command are both parameters here,
not hardcoded to any one product, so this module works for any pool of
docker-exec-driven worker processes identified by a `<host_id>_<consumer_id>`
naming convention.
"""
import os
import re
import time


def default_max_workers():
    """Default worker-count ceiling: one less than the host's CPU core
    count, leaving a core free for the container's other processes.
    Always at least 1."""
    cpu_count = os.cpu_count() or 1
    return max(1, cpu_count - 1)


def parse_ps_output(text, worker_pattern):
    """Parse `docker exec <container> ps -eo pid,ppid,rss,etime,cmd --no-headers`
    output into a list of worker dicts. `worker_pattern` is a compiled regex
    (or a regex string) with a named group `full_id` that must match the
    entire `cmd` field for a line to be considered a worker — anything else
    (supervisor "bash -c ..." lines, unrelated processes) is ignored.

    `full_id` must contain at least one underscore; it is split on the
    *last* underscore into `host_id` and `consumer_id` (mirrors the
    `<host_id>_<consumer_id>` naming convention used by the reference
    RAGFlow deployment)."""
    if isinstance(worker_pattern, str):
        worker_pattern = re.compile(worker_pattern)

    workers = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 4)
        if len(parts) != 5:
            continue
        pid_s, ppid_s, rss_s, etime, cmd = parts
        if not (pid_s.isdigit() and ppid_s.isdigit() and rss_s.isdigit()):
            continue
        m = worker_pattern.match(cmd)
        if not m:
            continue
        full_id = m.group("full_id")
        if "_" not in full_id:
            continue
        host_id, consumer_id = full_id.rsplit("_", 1)
        workers.append({
            "pid": int(pid_s),
            "ppid": int(ppid_s),
            "rss_mb": int(rss_s) / 1024.0,
            "etime": etime,
            "full_id": full_id,
            "host_id": host_id,
            "consumer_id": consumer_id,
        })
    return workers


def derive_host_id(workers):
    """Return the most common host_id among the given workers, or None if
    there are no workers. Never hardcode a host id — always derive it live
    from the current process list."""
    if not workers:
        return None
    counts = {}
    for w in workers:
        counts[w["host_id"]] = counts.get(w["host_id"], 0) + 1
    return max(counts.items(), key=lambda kv: kv[1])[0]


def parse_memory_stat_anon_mb(text):
    """Parse cgroup v2 `memory.stat` content and return the `anon` field
    (bytes) converted to MB, or None if the `anon` line is missing/malformed.

    `anon` is real (non-reclaimable) process memory — unlike
    `memory.current`, it excludes page cache, so it reflects actual memory
    pressure from worker processes rather than reclaimable file-cache built
    up by disk-heavy work."""
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] == "anon" and parts[1].isdigit():
            return int(parts[1]) / (1024 * 1024)
    return None


def build_respawn_cmd(spawn_command_template, **kwargs):
    """Build the exact shell command used to launch a replacement worker,
    from a configurable format-string template plus arbitrary keyword
    substitutions (host_id, consumer_id, and any deployment-specific extras
    such as a jemalloc libdir). Keeping this pure (str.format, no I/O)
    means the exact command a deployment will run is fully unit testable."""
    return spawn_command_template.format(**kwargs)


def select_recycle_target(workers, now, cooldowns, max_worker_rss_mb,
                           anon_mb, anon_ceiling_mb, cooldown_seconds, min_alive):
    """Decide which single worker (if any) to leak-recycle this cycle.

    Safety-critical ordering:
      1. Never recycle if doing so would drop the alive count below min_alive.
      2. Only consider workers not currently in cooldown.
      3. Prefer the per-worker threshold breach (worst offender).
      4. Fall back to the anon-memory backstop (largest eligible worker).
      5. Otherwise recycle nothing.

    `anon_mb` is real (non-reclaimable) memory from cgroup `memory.stat`'s
    `anon` field, NOT cache-inclusive `memory.current`.

    Returns (target_worker_or_None, human_readable_reason).
    """
    if len(workers) < min_alive:
        return None, (
            f"too few workers alive ({len(workers)} < min_alive={min_alive}) "
            "— refusing to recycle"
        )

    def off_cooldown(w):
        return now - cooldowns.get(w["consumer_id"], -float("inf")) >= cooldown_seconds

    over_threshold = [w for w in workers if w["rss_mb"] > max_worker_rss_mb]
    if over_threshold:
        eligible_over = [w for w in over_threshold if off_cooldown(w)]
        if eligible_over:
            target = max(eligible_over, key=lambda w: w["rss_mb"])
            return target, (
                f"per-worker RSS {target['rss_mb']:.0f}MB > {max_worker_rss_mb}MB threshold "
                f"(consumer {target['full_id']})"
            )
        return None, (
            "worker(s) over per-worker RSS threshold but still within their "
            "post-recycle cooldown window"
        )

    if anon_mb is not None and anon_mb > anon_ceiling_mb:
        eligible = [w for w in workers if off_cooldown(w)]
        if eligible:
            target = max(eligible, key=lambda w: w["rss_mb"])
            return target, (
                f"container anon memory {anon_mb:.0f}MB > {anon_ceiling_mb}MB backstop "
                f"threshold — recycling largest worker (consumer {target['full_id']})"
            )
        return None, (
            "container anon memory over backstop threshold but all workers still "
            "within their post-recycle cooldown window"
        )

    return None, "all workers within limits"


def wait_until_dead(is_alive_fn, timeout_seconds, poll_interval_seconds=1, sleep_fn=time.sleep):
    """Poll is_alive_fn() every poll_interval_seconds until it returns
    falsy or timeout_seconds elapses. Returns True once dead, False if it
    never died within the window.

    is_alive_fn/sleep_fn are injected so this loop is pure/deterministic
    and unit testable with zero real subprocess I/O or real sleeping.
    Iteration count is bounded by timeout_seconds/poll_interval_seconds."""
    iterations = int(timeout_seconds / poll_interval_seconds)
    for _ in range(iterations):
        sleep_fn(poll_interval_seconds)
        if not is_alive_fn():
            return True
    return False


def select_self_heal_targets(live_consumer_ids, target_workers, max_per_cycle):
    """Decide which missing consumer ids (from '0'..str(target_workers-1))
    to respawn this cycle to bring the pool back up to target_workers.

    This is independent of *why* a worker is missing. Never returns an id
    already present in live_consumer_ids (no double-spawn), and never
    returns more than max_per_cycle ids in one call (no thundering-herd
    respawn burst). Ids are returned lowest first so the same consumer id
    is filled deterministically cycle over cycle.

    Headcount-first guard (critical, do not remove): if the live count
    already meets or exceeds target_workers, return [] immediately,
    REGARDLESS of which specific consumer ids are present. Without this,
    self-heal silently undoes a deliberate autoscale scale-down.
    Scale-down kills the single largest-RSS worker, which can be ANY
    consumer id — not necessarily the highest one. If it kills a low id
    (e.g. '3' out of a target of 6), the survivors (e.g. {0,1,2,4,5,6})
    are already the correct headcount but no longer form the contiguous
    canonical range 0..target-1 — id '3' looks "missing" from that range
    even though nothing actually needs healing. Confirmed live in a
    production deployment: self-heal respawned the just-killed-on-purpose
    id, pushing the pool back above its new (lower) target one cycle
    later. Only when genuinely short by headcount should this function
    proceed to fill missing canonical ids, lowest-first, capped as
    before.

    Deficit guard (critical, do not remove): even when genuinely short,
    cap the number of respawned ids to the ACTUAL deficit
    (target_workers - len(live_consumer_ids)), not just max_per_cycle.
    Otherwise, if the live set has more "canonical gaps" than the actual
    deficit (non-contiguous live ids after repeated kill/respawn
    cycles), more workers get respawned than are actually missing,
    overshooting target_workers. Confirmed live in a production
    deployment: 5/6 workers alive (deficit=1) but the live ids left 2
    canonical gaps within max_per_cycle=2, so self-heal respawned both
    instead of just 1, overshooting to 7 workers when target was 6."""
    if len(live_consumer_ids) >= target_workers:
        return []
    deficit = target_workers - len(live_consumer_ids)
    missing = [str(i) for i in range(target_workers) if str(i) not in live_consumer_ids]
    return missing[:min(deficit, max_per_cycle)]


def compute_next_target(current_target, anon_mb, now, last_direction,
                         last_direction_change_time, min_alive, max_workers,
                         anon_ceiling_mb, scale_up_headroom_mb, scale_down_margin_mb,
                         direction_change_cooldown_seconds):
    """Autoscaling core: decide the new steady-state worker target for this
    cycle from live anon-memory headroom, with hysteresis.

    At most one +1/-1 step per cycle. A scale-direction REVERSAL (up right
    after a down, or vice versa) is blocked for
    direction_change_cooldown_seconds after the last direction change, to
    prevent oscillation; re-applying the SAME direction again is never
    blocked by this cooldown.

    Priority within this function: scale-down (safety, near the ceiling)
    is checked before scale-up (growth, only once away from the ceiling).
    Bounds (min_alive floor, max_workers ceiling) are enforced unconditionally.

    Returns (new_target, direction_or_None, human_readable_reason). When
    direction is None, new_target == current_target (no change).
    """
    if anon_mb is None:
        return current_target, None, "anon memory unknown — no autoscale decision"

    headroom_mb = anon_ceiling_mb - anon_mb

    def blocked_by_reversal_cooldown(direction):
        if last_direction is None or direction == last_direction:
            return False
        return (now - last_direction_change_time) < direction_change_cooldown_seconds

    if headroom_mb <= scale_down_margin_mb:
        if current_target <= min_alive:
            return current_target, None, (
                f"anon={anon_mb:.0f}MB headroom={headroom_mb:.0f}MB near ceiling but "
                f"target already at min_alive={min_alive} floor — no change"
            )
        if blocked_by_reversal_cooldown("down"):
            return current_target, None, (
                f"anon={anon_mb:.0f}MB headroom={headroom_mb:.0f}MB near ceiling/margin "
                "but direction-change cooldown active — blocking scale-down reversal "
                "to prevent oscillation"
            )
        new_target = current_target - 1
        return new_target, "down", (
            f"anon={anon_mb:.0f}MB headroom={headroom_mb:.0f}MB <= "
            f"{scale_down_margin_mb}MB margin (near ceiling) — "
            f"target {current_target}->{new_target}"
        )

    if headroom_mb >= scale_up_headroom_mb:
        if current_target >= max_workers:
            return current_target, None, (
                f"anon={anon_mb:.0f}MB headroom={headroom_mb:.0f}MB available but "
                f"target already at max_workers={max_workers} cap — no change"
            )
        if blocked_by_reversal_cooldown("up"):
            return current_target, None, (
                f"anon={anon_mb:.0f}MB headroom={headroom_mb:.0f}MB available but "
                "direction-change cooldown active — blocking scale-up reversal "
                "to prevent oscillation"
            )
        new_target = current_target + 1
        return new_target, "up", (
            f"anon={anon_mb:.0f}MB headroom={headroom_mb:.0f}MB >= "
            f"{scale_up_headroom_mb}MB (generous headroom) — target {current_target}->{new_target}"
        )

    return current_target, None, (
        f"anon={anon_mb:.0f}MB headroom={headroom_mb:.0f}MB in dead zone "
        f"(between {scale_down_margin_mb}MB and {scale_up_headroom_mb}MB) — no change"
    )
