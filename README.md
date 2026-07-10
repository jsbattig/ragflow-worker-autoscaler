# ragflow-worker-autoscaler

[![CI](https://github.com/jsbattig/ragflow-worker-autoscaler/actions/workflows/ci.yml/badge.svg)](https://github.com/jsbattig/ragflow-worker-autoscaler/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A self-healing, self-scaling watchdog for pools of `docker exec`-driven
worker processes. It runs alongside a Docker container (not inside it) and
keeps a pool of worker processes healthy, right-sized, and safe from
memory leaks — without touching the container's own image or supervision.

It was extracted and generalized from a production tool that has been
managing a [RAGFlow](https://github.com/infiniflow/ragflow)
`task_executor.py` worker pool since 2026-07-10. RAGFlow remains the
reference use case (see `examples/ragflow.yaml`), but nothing in the tool
is RAGFlow-specific — the container name, the worker-match pattern, the
exact spawn command, and every threshold are configuration, not code.

## The problem

Long-running worker pools driven by `docker exec` (rather than a proper
container-per-worker orchestrator) tend to accumulate two independent
failure modes over time:

1. **Individual workers leak memory.** A worker that's been alive for
   hours can grow from ~2.5 GB to 5+ GB RSS, eventually pushing the whole
   container's memory to its limit and forcing the host to swap — which,
   if the host's swap device is something like a USB boot disk, actively
   wears it out.
2. **The pool drifts from its intended size**, because a worker died and
   nothing restarted it, or the container's own supervision doesn't cover
   every worker consistently (a common real-world case: some workers are
   under a proper respawn loop, others are leftovers from a manual restart
   during an earlier incident and have no supervision at all).

A systemd watchdog with `docker exec` access can fix both, cheaply, without
requiring a rewrite of the underlying application's process model.

## Why anon memory, not `memory.current`

Both the leak-recycle backstop and the autoscaler read the `anon` field
out of the container's cgroup v2 `memory.stat`, **not** the more commonly
watched `memory.current`.

`memory.current` includes reclaimable page cache. A worker pool doing
disk-heavy work (OCR, large file reads/writes, model loading) can push
`memory.current` to look almost full while the kernel could reclaim most
of it instantly under pressure. Watching `memory.current` causes two
failure modes: **over-recycling** workers mid-job on cache pressure that
isn't a real leak, and **refusing to scale up** (or panic-shrinking) based
on memory the kernel would give back for free.

`anon` isolates real, non-reclaimable process memory — the thing a worker
leak actually grows, and the only thing that genuinely bounds how many
workers the container can safely run. In the reference production
deployment this mattered a lot in practice: `anon ≈ 12 GB` vs.
`memory.current ≈ 30 GB`, almost all of the difference reclaimable cache.

## How it works: three-tier priority, one action per cycle

Every cycle (default 60s), exactly **one** of three responsibilities acts —
never more than one, and always in this priority order:

```
┌─────────────────────────────────────────────────────────────┐
│  cycle start                                                 │
│       │                                                       │
│       ▼                                                       │
│  1. LEAK-RECYCLE (safety, highest priority)                  │
│     over-threshold worker?  ──yes──▶ kill + respawn it, done │
│       │ no                                                    │
│       ▼                                                       │
│  2. SELF-HEAL (restore pool health)                          │
│     any consumer id missing?  ──yes──▶ respawn it, done      │
│       │ no                                                    │
│       ▼                                                       │
│  3. AUTOSCALE (grow/shrink, lowest priority)                 │
│     adjust target ±1 by headroom, with hysteresis             │
└─────────────────────────────────────────────────────────────┘
```

**Why this order:** a leaking/over-ceiling worker is an active safety
issue and must be handled before anything else. A short-staffed pool
should be restored to its *existing* target before the target itself is
reconsidered. Only a pool that's both safe and full is a meaningful signal
that there's genuine spare headroom to grow into (or that it's time to
shrink) — the autoscaler deliberately never grows on top of an already
unhealthy pool.

### 1. Leak-recycle

Enumerates workers (`docker exec ... ps -eo pid,ppid,rss,etime,cmd`),
picks **at most one** to recycle (SIGTERM → wait → SIGKILL if still alive
→ respawn):

1. Never touch anything if the alive count is below `min_alive`.
2. Skip any worker still inside its post-recycle cooldown window.
3. Prefer the worst per-worker RSS threshold offender.
4. Fall back to the anon-memory ceiling backstop (recycle the single
   largest worker) only if nothing breached the per-worker threshold.
5. Otherwise do nothing.

### 2. Self-heal

Independent of *why* a worker is missing (crash, an aborted recycle, a
D-state survivor that died later on its own) — respawns missing consumer
ids up to `self_heal_max_per_cycle` per cycle, lowest id first, never
double-spawning an id that's already alive.

### 3. Autoscale

Pure function (`core.compute_next_target`), given the current target, live
anon headroom, and hysteresis state:

- **Scale down** (checked first — safety) when headroom
  (`anon_ceiling_mb - anon_mb`) drops to `scale_down_margin_mb` or below,
  and the target is above `min_alive`. If the live count is already above
  the new (lower) target, actively shrinks by killing the single largest
  live worker — **no respawn**.
- **Scale up** when headroom is at least `scale_up_headroom_mb`, and the
  target is below `max_workers`. Never spawns directly — it raises the
  target; self-heal fills the gap on a later cycle.
- **Dead zone**: headroom between the two thresholds does nothing — this
  gap absorbs minor cycle-to-cycle memory fluctuation.
- **Hysteresis**: a scale-direction *reversal* (up right after down, or
  vice versa) is blocked for `direction_change_cooldown_seconds` after the
  last direction change. Re-applying the *same* direction is never
  blocked — it can't flip-flop.

## Installation

```bash
pip install ragflow-worker-autoscaler
```

(Not yet published to PyPI — for now, install from source:)

```bash
git clone git@github.com:jsbattig/ragflow-worker-autoscaler.git
cd ragflow-worker-autoscaler
pip install .
```

## Quickstart

```bash
# dry-run against a real deployment's config, single pass:
ragflow-worker-autoscaler --config examples/ragflow.yaml --dry-run --once

# real single pass:
ragflow-worker-autoscaler --config examples/ragflow.yaml --once

# run the loop for real (normally done via systemd — see below):
ragflow-worker-autoscaler --config examples/ragflow.yaml
```

Every config field except `libdir_lookup_command` (a list, YAML-only) can
also be set (or overridden) as a `--flag`; see `ragflow-worker-autoscaler
--help`. CLI flags always win over the config file.

Minimal example for a generic (non-RAGFlow) worker pool:

```bash
ragflow-worker-autoscaler \
  --container my-worker-container \
  --worker-pattern '^python3 worker\.py --id (?P<full_id>\S+)$' \
  --spawn-command-template 'python3 worker.py --id {host_id}_{consumer_id}' \
  --target-workers 4 \
  --once --dry-run
```

## Configuration reference

Every field is settable via YAML (`--config`); all except
`libdir_lookup_command` are also settable via a matching `--flag`
(kebab-case). Required fields have no default.

| Field | CLI flag | Default | Meaning |
|---|---|---|---|
| `container` | `--container` | *(required)* | Docker container name whose worker pool is managed |
| `worker_pattern` | `--worker-pattern` | *(required)* | Regex with a named group `full_id`, matched against each `ps` cmd line |
| `spawn_command_template` | `--spawn-command-template` | *(required)* | Format string (uses `{host_id}`, `{consumer_id}`, and any keys from `libdir_lookup_command`'s result) for the exact respawn command |
| `memory_stat_path` | `--memory-stat-path` | `/sys/fs/cgroup/memory.stat` | cgroup v2 `memory.stat` path read for the `anon` field |
| `libdir_lookup_command` | *(YAML only — list)* | `None` | Optional command run inside the container to resolve `{jemalloc_libdir}` (or any other) template value |
| `spawn_workdir` | `--spawn-workdir` | `/` | Working directory passed to `docker exec -w` when spawning |
| `max_worker_rss_mb` | `--max-worker-rss-mb` | `4096` | Per-worker RSS leak-recycle threshold (MB) |
| `anon_ceiling_mb` | `--anon-ceiling-mb` | `26624` | Container-wide anon-memory ceiling (MB) — used by both leak-recycle backstop and autoscaler |
| `cooldown_seconds` | `--cooldown-seconds` | `300` | Minimum seconds between recycles of the same consumer id |
| `min_alive` | `--min-alive` | `2` | Floor: recycle/self-heal/autoscale never drop below this many live workers |
| `sigterm_wait_seconds` | `--sigterm-wait-seconds` | `15` | Grace period before escalating SIGTERM to SIGKILL |
| `sigkill_wait_seconds` | `--sigkill-wait-seconds` | `10` | Extended wait after SIGKILL (a D-state worker can take seconds to reap) |
| `respawn_wait_seconds` | `--respawn-wait-seconds` | `3` | Settle time after respawn before confirming it landed |
| `target_workers` | `--target-workers` | `3` | Seed value for the dynamic target on process start |
| `max_workers` | `--max-workers` | `cpu_count - 1` | Hard ceiling on the autoscaler's target |
| `self_heal_max_per_cycle` | `--self-heal-max-per-cycle` | `2` | Cap on self-heal respawns per cycle (avoids a thundering herd) |
| `scale_up_headroom_mb` | `--scale-up-headroom-mb` | `4096` | Scale up by 1 when anon headroom is at least this generous |
| `scale_down_margin_mb` | `--scale-down-margin-mb` | `2048` | Scale down by 1 when anon headroom shrinks to this margin or less |
| `direction_change_cooldown_seconds` | `--direction-change-cooldown-seconds` | `600` | Block a scale-direction reversal within this window |
| `tick_interval_seconds` | `--tick-interval-seconds` | `60` | Loop interval |
| `log_file` | `--log-file` | `None` | Optional log file path (rotates at 5 MB × 5); always also logs to stdout |
| `dry_run` | `--dry-run` | `False` | Log all decisions without killing, respawning, or scaling anything |
| `once` | `--once` | `False` | Run a single pass and exit |

## Systemd deployment

See `examples/ragflow-worker-autoscaler.service` for a full unit file.
Typical layout:

```
/usr/local/bin/ragflow-worker-autoscaler        # pip-installed entry point
/etc/ragflow-worker-autoscaler/ragflow.yaml      # your config
/var/log/ragflow-worker-autoscaler.log           # rotated log
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now ragflow-worker-autoscaler
sudo journalctl -u ragflow-worker-autoscaler -f
```

## Validating a deployment

Because the effectful docker/kill/respawn code path is deliberately *not*
unit-mocked (see Architecture notes below), validate a new deployment the
same way the reference deployment was validated:

```bash
# 1. dry-run: confirm it enumerates workers and makes the decision you expect
ragflow-worker-autoscaler --config your-config.yaml --once --dry-run

# 2. real single pass: confirm a recycle/respawn/scale action actually lands
ragflow-worker-autoscaler --config your-config.yaml --once

# 3. run the loop, watch a few cycles under real load before trusting it unattended
ragflow-worker-autoscaler --config your-config.yaml
```

## Architecture notes

- **`core.py`** — pure decision/parsing logic, zero I/O. Every "is this
  worker over threshold", "which consumer id is missing", "should the
  target scale up or down" decision lives here and is fully unit tested
  without touching docker, the filesystem, or the network.
- **`config.py`** — the `AutoscalerConfig` dataclass plus a YAML-file +
  CLI-override loader.
- **`docker_backend.py`** — the *only* module that does real I/O
  (`subprocess`, filesystem reads). Per this project's anti-mock policy,
  these functions are not unit-mocked with a mocking framework; they're
  covered by real integration tests against a disposable Docker container
  (see `tests/test_docker_backend_integration.py`) — because faking
  `subprocess.run` to pretend `docker exec` behaved a certain way would
  validate nothing real.
- **`watchdog.py`** — orchestration: wires `core.py`'s decisions to an
  injected `backend` (normally `docker_backend`, or a small in-repo fake
  in tests) and enforces the one-action-per-cycle priority order.
- **`cli.py`** — argparse entry point (`ragflow-worker-autoscaler`).

All `docker exec` calls use Python's list-form `subprocess.run()` (never
`shell=True`) — there is no shell-quoting/injection surface for the
dynamically-derived host/consumer ids or PIDs.

## Prior art / origin

This project began as `ragflow-worker-autoscaler`, a fixed-purpose watchdog
built to solve a real production incident: a RAGFlow deployment's
`task_executor.py` workers were leaking memory fast enough to force the
host to swap onto a USB boot disk, threatening to wear it out. The
original tool lived at
`scripts/ragflow-worker-autoscaler/ragflow_worker_autoscaler.py` in a
private infrastructure repo, validated live against the production
container (dry-run → pre-check → live recycle → autoscale-up/down
observation) before this generalized, config-driven OSS extraction was
built from it. The RAGFlow deployment is documented here as the reference
use case (`examples/ragflow.yaml`), but the tool itself has no RAGFlow
dependency.

## License

MIT — see [LICENSE](LICENSE).
