# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-07-10

### Added

Initial public release. Extracted and generalized from a production
watchdog (`ragflow-worker-autoscaler`) that has been running against a
live RAGFlow `task_executor.py` worker pool since 2026-07-10.

- Core three-tier watchdog algorithm (`core.py`, pure/zero-I/O):
  leak-recycle (per-worker RSS threshold + anon-memory backstop, both with
  cooldowns), self-heal (respawn missing consumer ids up to a per-cycle
  cap), and autoscale (hysteresis-based headroom-driven target adjustment
  with a scale-direction reversal cooldown to prevent oscillation).
- Config-driven design (`config.py`): container name, worker-match regex,
  spawn command template, and every threshold/cooldown are deployment
  data, not hardcoded product strings — this is what makes the tool
  generic instead of RAGFlow-specific.
- YAML config file support, mergeable with CLI-flag overrides
  (`config.load_config`).
- `docker_backend.py`: the effectful `docker exec`-driven I/O layer
  (list/kill/respawn workers, read cgroup `memory.stat`, check container
  liveness).
- `watchdog.py`: orchestration wiring core decisions to the backend,
  enforcing the exact one-action-per-cycle priority order.
- `cli.py`: `ragflow-worker-autoscaler` console-script entry point.
- `examples/ragflow.yaml`: the exact config used by the reference
  production RAGFlow deployment.
- `examples/ragflow-worker-autoscaler.service`: a systemd unit example.
- Test suite: 100% line coverage across all five modules — pure-function
  unit tests for `core.py`/`config.py`, dependency-injected orchestration
  tests for `watchdog.py` (a small in-repo fake backend, not a mocking
  framework), and real (non-mocked) integration tests for
  `docker_backend.py` driven against a disposable Docker container.
