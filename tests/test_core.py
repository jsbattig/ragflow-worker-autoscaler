"""Unit tests for the pure decision/parsing logic in
ragflow_worker_autoscaler.core — zero I/O (no docker, no subprocess, no
filesystem). Generalized from the RAGFlow-specific reference implementation:
the worker-match pattern is now an injected regex, not hardcoded to
`task_executor.py`, proving the core works for any docker-exec-driven
worker pool.
"""
import re

import ragflow_worker_autoscaler.core as core

# A generic worker pattern used across most tests, structurally identical
# to (but not literally) the RAGFlow task_executor.py pattern — proves the
# core logic doesn't hardcode any product-specific string.
GENERIC_PATTERN = re.compile(
    r'^python3 worker\.py --id (?P<full_id>\S+) --queue default$'
)

# The exact RAGFlow pattern, used once to prove the real-world use case
# still works unchanged.
RAGFLOW_PATTERN = re.compile(
    r'^python3 rag/svr/task_executor\.py -i (?P<full_id>\S+) -t common$'
)


# ── default_max_workers ──────────────────────────────────────────

def test_default_max_workers_is_cpu_count_minus_one():
    import os
    expected = max(1, (os.cpu_count() or 1) - 1)
    assert core.default_max_workers() == expected


def test_default_max_workers_never_below_one():
    assert core.default_max_workers() >= 1


# ── parse_ps_output ──────────────────────────────────────────────

GENERIC_PS_SAMPLE = """\
   2285    2279 5029996    13:29:57 python3 worker.py --id hostA_1 --queue default
   2419    2413 4368668    11:56:34 python3 worker.py --id hostA_2 --queue default
     37      34 3600520 1-04:24:05 python3 worker.py --id hostA_0 --queue default
   2279       0     272    13:29:57 bash -c python3 worker.py --id hostA_1 --queue default
   1481       1       0    00:00:56 java -cp /tmp/tika-server.jar org.apache.tika.server.core.TikaServerCli
   3136      31    1200    02:37:00 python3 sync_data_source.py
"""


def test_parse_ps_output_finds_only_matching_workers():
    workers = core.parse_ps_output(GENERIC_PS_SAMPLE, GENERIC_PATTERN)
    pids = {w["pid"] for w in workers}
    assert pids == {2285, 2419, 37}


def test_parse_ps_output_skips_line_with_fewer_than_five_fields():
    # only 3 whitespace-separated tokens — never reaches 5 fields even
    # with split(None, 4)'s maxsplit, so this hits the len(parts) != 5
    # branch specifically (distinct from the "malformed" test above, whose
    # sample happens to still split into exactly 5 fields).
    text = "123 456 789\n"
    assert core.parse_ps_output(text, GENERIC_PATTERN) == []


def test_parse_ps_output_extracts_rss_in_mb():
    workers = core.parse_ps_output(GENERIC_PS_SAMPLE, GENERIC_PATTERN)
    by_pid = {w["pid"]: w for w in workers}
    assert abs(by_pid[2285]["rss_mb"] - 5029996 / 1024) < 0.01


def test_parse_ps_output_extracts_host_and_consumer_id():
    workers = core.parse_ps_output(GENERIC_PS_SAMPLE, GENERIC_PATTERN)
    by_pid = {w["pid"]: w for w in workers}
    assert by_pid[2285]["host_id"] == "hostA"
    assert by_pid[2285]["consumer_id"] == "1"
    assert by_pid[2285]["full_id"] == "hostA_1"


def test_parse_ps_output_empty_text_returns_empty_list():
    assert core.parse_ps_output("", GENERIC_PATTERN) == []


def test_parse_ps_output_ignores_malformed_lines():
    garbage = "not a valid ps line at all\n\n   \n"
    assert core.parse_ps_output(garbage, GENERIC_PATTERN) == []


def test_parse_ps_output_works_with_ragflow_pattern():
    ragflow_sample = (
        "   2285    2279 5029996    13:29:57 python3 rag/svr/task_executor.py "
        "-i 906dce782773_1 -t common\n"
    )
    workers = core.parse_ps_output(ragflow_sample, RAGFLOW_PATTERN)
    assert len(workers) == 1
    assert workers[0]["host_id"] == "906dce782773"
    assert workers[0]["consumer_id"] == "1"


def test_parse_ps_output_ignores_full_id_without_underscore():
    text = "  1   1   100   00:00:01 python3 worker.py --id noUnderscore --queue default\n"
    assert core.parse_ps_output(text, GENERIC_PATTERN) == []


def test_parse_ps_output_skips_line_with_non_digit_numeric_fields():
    # 5 fields present (structurally looks like a real ps line) but pid is
    # not numeric — must be safely skipped, not crash on int().
    text = "  abc   1   100  00:00:01 python3 worker.py --id hostA_1 --queue default\n"
    assert core.parse_ps_output(text, GENERIC_PATTERN) == []


def test_parse_ps_output_accepts_compiled_or_string_pattern():
    pattern_str = GENERIC_PATTERN.pattern
    workers = core.parse_ps_output(GENERIC_PS_SAMPLE, pattern_str)
    assert {w["pid"] for w in workers} == {2285, 2419, 37}


# ── derive_host_id ───────────────────────────────────────────────

def test_derive_host_id_from_workers():
    workers = core.parse_ps_output(GENERIC_PS_SAMPLE, GENERIC_PATTERN)
    assert core.derive_host_id(workers) == "hostA"


def test_derive_host_id_empty_returns_none():
    assert core.derive_host_id([]) is None


def test_derive_host_id_majority_wins_on_mixed_host_ids():
    workers = [
        {"host_id": "aaa", "consumer_id": "0", "rss_mb": 100},
        {"host_id": "aaa", "consumer_id": "1", "rss_mb": 100},
        {"host_id": "bbb", "consumer_id": "0", "rss_mb": 100},
    ]
    assert core.derive_host_id(workers) == "aaa"


# ── parse_memory_stat_anon_mb ─────────────────────────────────────

MEMORY_STAT_SAMPLE = """\
anon 12884901888
file 15461882265
kernel_stack 3342336
"""


def test_parse_memory_stat_anon_mb_extracts_anon_field():
    anon_mb = core.parse_memory_stat_anon_mb(MEMORY_STAT_SAMPLE)
    assert abs(anon_mb - 12288.0) < 0.01


def test_parse_memory_stat_anon_mb_missing_anon_returns_none():
    stat_without_anon = "file 15461882265\nkernel_stack 3342336\n"
    assert core.parse_memory_stat_anon_mb(stat_without_anon) is None


# ── build_respawn_cmd ────────────────────────────────────────────

def test_build_respawn_cmd_formats_template_with_kwargs():
    template = (
        'LD_PRELOAD="{jemalloc_libdir}/libjemalloc.so" python3 rag/svr/task_executor.py '
        '-i {host_id}_{consumer_id} -t common >> '
        '/ragflow/logs/task_executor_common_{host_id}_{consumer_id}.log 2>&1'
    )
    cmd = core.build_respawn_cmd(
        template, host_id="906dce782773", consumer_id="1",
        jemalloc_libdir="/usr/lib/x86_64-linux-gnu",
    )
    assert 'LD_PRELOAD="/usr/lib/x86_64-linux-gnu/libjemalloc.so"' in cmd
    assert "-i 906dce782773_1 -t common" in cmd
    assert ">> /ragflow/logs/task_executor_common_906dce782773_1.log 2>&1" in cmd


def test_build_respawn_cmd_generic_template_no_jemalloc():
    template = "python3 worker.py --id {host_id}_{consumer_id} --queue default"
    cmd = core.build_respawn_cmd(template, host_id="hostA", consumer_id="2")
    assert cmd == "python3 worker.py --id hostA_2 --queue default"


# ── select_recycle_target ────────────────────────────────────────

def _w(pid, consumer_id, rss_mb, host_id="hostA"):
    return {
        "pid": pid,
        "host_id": host_id,
        "consumer_id": consumer_id,
        "full_id": f"{host_id}_{consumer_id}",
        "rss_mb": rss_mb,
        "etime": "01:00:00",
    }


def test_select_recycle_target_none_when_all_within_limits():
    workers = [_w(1, "0", 1000), _w(2, "1", 1500), _w(3, "2", 2000)]
    target, reason = core.select_recycle_target(
        workers, now=1000, cooldowns={}, max_worker_rss_mb=3072,
        anon_mb=10000, anon_ceiling_mb=28672, cooldown_seconds=300, min_alive=2,
    )
    assert target is None
    assert "within limits" in reason


def test_select_recycle_target_backstop_uses_anon_mb():
    workers = [_w(1, "0", 2000), _w(2, "1", 2800), _w(3, "2", 2500)]
    target, reason = core.select_recycle_target(
        workers, now=1000, cooldowns={}, max_worker_rss_mb=4096,
        anon_mb=29000, anon_ceiling_mb=26624, cooldown_seconds=300, min_alive=2,
    )
    assert target["pid"] == 2
    assert "backstop" in reason


def test_select_recycle_target_picks_worst_offender_over_per_worker_threshold():
    workers = [_w(1, "0", 2000), _w(2, "1", 5000), _w(3, "2", 4000)]
    target, reason = core.select_recycle_target(
        workers, now=1000, cooldowns={}, max_worker_rss_mb=3072,
        anon_mb=10000, anon_ceiling_mb=28672, cooldown_seconds=300, min_alive=2,
    )
    assert target["pid"] == 2
    assert "per-worker RSS" in reason


def test_select_recycle_target_backstop_picks_largest_when_none_over_per_worker():
    workers = [_w(1, "0", 2000), _w(2, "1", 2800), _w(3, "2", 2500)]
    target, reason = core.select_recycle_target(
        workers, now=1000, cooldowns={}, max_worker_rss_mb=3072,
        anon_mb=29000, anon_ceiling_mb=28672, cooldown_seconds=300, min_alive=2,
    )
    assert target["pid"] == 2
    assert "backstop" in reason


def test_select_recycle_target_never_drops_below_min_alive():
    workers = [_w(1, "0", 9000)]
    target, reason = core.select_recycle_target(
        workers, now=1000, cooldowns={}, max_worker_rss_mb=3072,
        anon_mb=9000, anon_ceiling_mb=28672, cooldown_seconds=300, min_alive=2,
    )
    assert target is None
    assert "too few workers" in reason


def test_select_recycle_target_respects_cooldown():
    workers = [_w(1, "0", 2000), _w(2, "1", 5000)]
    cooldowns = {"1": 900}
    target, reason = core.select_recycle_target(
        workers, now=1000, cooldowns=cooldowns, max_worker_rss_mb=3072,
        anon_mb=10000, anon_ceiling_mb=28672, cooldown_seconds=300, min_alive=2,
    )
    assert target is None
    assert "cooldown" in reason


def test_select_recycle_target_only_one_at_a_time():
    workers = [_w(1, "0", 6000), _w(2, "1", 5000), _w(3, "2", 1000)]
    target, _ = core.select_recycle_target(
        workers, now=1000, cooldowns={}, max_worker_rss_mb=3072,
        anon_mb=10000, anon_ceiling_mb=28672, cooldown_seconds=300, min_alive=2,
    )
    assert target["pid"] == 1


def test_select_recycle_target_over_threshold_all_on_cooldown():
    workers = [_w(1, "0", 5000), _w(2, "1", 1000)]
    cooldowns = {"0": 900}
    target, reason = core.select_recycle_target(
        workers, now=1000, cooldowns=cooldowns, max_worker_rss_mb=3072,
        anon_mb=10000, anon_ceiling_mb=28672, cooldown_seconds=300, min_alive=2,
    )
    assert target is None
    assert "cooldown" in reason


def test_select_recycle_target_backstop_all_on_cooldown():
    workers = [_w(1, "0", 2000), _w(2, "1", 2800)]
    cooldowns = {"0": 900, "1": 900}
    target, reason = core.select_recycle_target(
        workers, now=1000, cooldowns=cooldowns, max_worker_rss_mb=3072,
        anon_mb=29000, anon_ceiling_mb=28672, cooldown_seconds=300, min_alive=2,
    )
    assert target is None
    assert "cooldown" in reason


# ── select_self_heal_targets ─────────────────────────────────────

def test_select_self_heal_targets_fills_missing_consumers():
    missing = core.select_self_heal_targets({"0", "2"}, target_workers=3, max_per_cycle=2)
    assert missing == ["1"]


def test_select_self_heal_targets_none_missing_when_full():
    missing = core.select_self_heal_targets({"0", "1", "2"}, target_workers=3, max_per_cycle=2)
    assert missing == []


def test_select_self_heal_targets_never_double_spawns_alive_consumer():
    missing = core.select_self_heal_targets({"0", "1", "2", "9"}, target_workers=3, max_per_cycle=2)
    assert missing == []


def test_select_self_heal_targets_respects_per_cycle_cap():
    missing = core.select_self_heal_targets(set(), target_workers=3, max_per_cycle=2)
    assert len(missing) == 2


def test_select_self_heal_targets_returns_lowest_ids_first():
    missing = core.select_self_heal_targets(set(), target_workers=3, max_per_cycle=2)
    assert missing == ["0", "1"]


def test_select_self_heal_targets_does_not_undo_scale_down_that_killed_low_id():
    # Live production regression (CT 211, 2026-07-10): autoscale scale-down
    # killed the single LARGEST-RSS worker, which happened to be
    # low-numbered consumer "3" out of a target of 6. Surviving ids
    # {0,1,2,4,5,6} are 6 workers (headcount already == target=6) but do
    # NOT form the contiguous canonical range 0..5 — "3" is absent from
    # that range. The bug: self-heal saw id "3" as "missing" and
    # respawned it, silently undoing the deliberate scale-down and
    # pushing the pool back to 7. Headcount-already-met must short-circuit
    # to [] regardless of which specific ids are present.
    missing = core.select_self_heal_targets(
        {"0", "1", "2", "4", "5", "6"}, target_workers=6, max_per_cycle=2,
    )
    assert missing == []


def test_select_self_heal_targets_genuine_shortage_still_fills_lowest_missing():
    # Sanity companion to the regression test above: when headcount is
    # genuinely BELOW target (not just missing a canonical id while
    # already at/over headcount), self-heal must still behave exactly as
    # before — fill the lowest missing id(s), capped at max_per_cycle.
    missing = core.select_self_heal_targets(
        {"0", "2", "3", "4", "5"}, target_workers=6, max_per_cycle=2,
    )
    assert missing == ["1"]


def test_select_self_heal_targets_caps_by_actual_deficit_not_just_max_per_cycle():
    # Live production regression (CT 211, 2026-07-10, 20:38-20:41): after
    # repeated kill/respawn cycles the live set can be non-contiguous
    # while genuinely short by headcount. Here 4 are alive out of a
    # target of 5 (deficit=1), but the live ids {0,4,5,6} leave TWO
    # canonical-range gaps ("1" and "2") within 0..4. The old code capped
    # only by max_per_cycle (2), so it respawned BOTH ids, overshooting
    # to 6 total workers when only 1 was actually missing. The fix must
    # cap by min(deficit, max_per_cycle) == min(1, 2) == 1, returning
    # only the lowest missing id.
    missing = core.select_self_heal_targets(
        {"0", "4", "5", "6"}, target_workers=5, max_per_cycle=2,
    )
    assert missing == ["1"]


def test_select_self_heal_targets_deficit_cap_does_not_break_thundering_herd_guard():
    # When the deficit is >= max_per_cycle, the deficit cap must not
    # change existing thundering-herd-guard behavior: still exactly
    # max_per_cycle ids, lowest-first. Nothing alive, target=5, cap=2 ->
    # deficit=5, min(5, 2)=2, so still capped at 2 (unchanged from
    # test_select_self_heal_targets_respects_per_cycle_cap above, but
    # explicitly with a non-empty live set to also prove lowest-first
    # selection survives the deficit-cap change).
    missing = core.select_self_heal_targets(
        {"3"}, target_workers=5, max_per_cycle=2,
    )
    assert missing == ["0", "1"]


# ── wait_until_dead ───────────────────────────────────────────────

def test_wait_until_dead_returns_true_as_soon_as_dead():
    calls = {"n": 0}

    def is_alive():
        calls["n"] += 1
        return calls["n"] < 3

    sleeps = []
    result = core.wait_until_dead(is_alive, timeout_seconds=10,
                                   poll_interval_seconds=1, sleep_fn=sleeps.append)
    assert result is True
    assert calls["n"] == 3
    assert sleeps == [1, 1, 1]


def test_wait_until_dead_gives_up_after_timeout_window():
    def always_alive():
        return True

    sleeps = []
    result = core.wait_until_dead(always_alive, timeout_seconds=10,
                                   poll_interval_seconds=1, sleep_fn=sleeps.append)
    assert result is False
    assert len(sleeps) == 10


def test_wait_until_dead_respects_poll_interval():
    def always_alive():
        return True

    sleeps = []
    result = core.wait_until_dead(always_alive, timeout_seconds=10,
                                   poll_interval_seconds=2, sleep_fn=sleeps.append)
    assert result is False
    assert sleeps == [2, 2, 2, 2, 2]


# ── compute_next_target (autoscaling core, hysteresis) ─────────────

def _compute(current_target, anon_mb, now=10_000, last_direction=None,
             last_direction_change_time=float("-inf"), min_alive=2, max_workers=7,
             anon_ceiling_mb=26624, scale_up_headroom_mb=4096,
             scale_down_margin_mb=2048, direction_change_cooldown_seconds=600):
    return core.compute_next_target(
        current_target=current_target, anon_mb=anon_mb, now=now,
        last_direction=last_direction,
        last_direction_change_time=last_direction_change_time,
        min_alive=min_alive, max_workers=max_workers,
        anon_ceiling_mb=anon_ceiling_mb,
        scale_up_headroom_mb=scale_up_headroom_mb,
        scale_down_margin_mb=scale_down_margin_mb,
        direction_change_cooldown_seconds=direction_change_cooldown_seconds,
    )


def test_compute_next_target_scales_up_with_generous_headroom():
    new_target, direction, reason = _compute(current_target=4, anon_mb=18000)
    assert new_target == 5
    assert direction == "up"
    assert "headroom" in reason


def test_compute_next_target_scales_down_near_ceiling():
    new_target, direction, reason = _compute(current_target=6, anon_mb=25000)
    assert new_target == 5
    assert direction == "down"
    assert "ceiling" in reason or "margin" in reason


def test_compute_next_target_dead_zone_no_change():
    new_target, direction, reason = _compute(current_target=5, anon_mb=23600)
    assert new_target == 5
    assert direction is None
    assert "dead zone" in reason


def test_compute_next_target_respects_min_alive_floor():
    new_target, direction, reason = _compute(current_target=2, anon_mb=26000, min_alive=2)
    assert new_target == 2
    assert direction is None


def test_compute_next_target_respects_max_workers_ceiling():
    new_target, direction, reason = _compute(current_target=7, anon_mb=10000, max_workers=7)
    assert new_target == 7
    assert direction is None


def test_compute_next_target_unknown_anon_makes_no_decision():
    new_target, direction, reason = _compute(current_target=4, anon_mb=None)
    assert new_target == 4
    assert direction is None
    assert "unknown" in reason


def test_compute_next_target_blocks_direction_reversal_within_cooldown():
    new_target, direction, reason = _compute(
        current_target=5, anon_mb=18000, now=10_030,
        last_direction="down", last_direction_change_time=10_000,
        direction_change_cooldown_seconds=600,
    )
    assert new_target == 5
    assert direction is None
    assert "cooldown" in reason


def test_compute_next_target_allows_reversal_after_cooldown_elapses():
    new_target, direction, reason = _compute(
        current_target=5, anon_mb=18000, now=10_700,
        last_direction="down", last_direction_change_time=10_000,
        direction_change_cooldown_seconds=600,
    )
    assert new_target == 6
    assert direction == "up"


def test_compute_next_target_allows_same_direction_immediately():
    new_target, direction, reason = _compute(
        current_target=4, anon_mb=18000, now=10_005,
        last_direction="up", last_direction_change_time=10_000,
        direction_change_cooldown_seconds=600,
    )
    assert new_target == 5
    assert direction == "up"


def test_compute_next_target_oscillation_prevention_across_alternating_readings():
    readings = [18000, 25000, 18000, 25000, 18000, 25000]
    target = 4
    last_direction = None
    last_change_time = float("-inf")
    now = 10_000
    direction_changes = 0
    for anon in readings:
        new_target, direction, _ = core.compute_next_target(
            current_target=target, anon_mb=anon, now=now,
            last_direction=last_direction,
            last_direction_change_time=last_change_time,
            min_alive=2, max_workers=7, anon_ceiling_mb=26624,
            scale_up_headroom_mb=4096, scale_down_margin_mb=2048,
            direction_change_cooldown_seconds=600,
        )
        if direction is not None:
            if direction != last_direction:
                direction_changes += 1
                last_change_time = now
            last_direction = direction
            target = new_target
        now += 60
    assert direction_changes <= 1
