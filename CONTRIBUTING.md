# Contributing

Thanks for considering a contribution. This project follows test-driven
development and keeps a strict separation between pure decision logic and
effectful I/O — please read this doc before opening a PR.

## Dev setup

```bash
git clone git@github.com:jsbattig/ragflow-worker-autoscaler.git
cd ragflow-worker-autoscaler
python3 -m venv .venv
source .venv/bin/activate
pip install -e '.[dev]'
```

## Running tests

```bash
pytest                       # full suite, with coverage report
pytest tests/test_core.py    # a single module
pytest -k "compute_next"     # a name filter
```

The suite is split into:

- **Pure unit tests** (`test_core.py`, `test_config.py`) — zero I/O, run
  instantly, no external dependencies.
- **Orchestration tests** (`test_watchdog.py`) — dependency injection with
  a small in-repo fake backend (plain Python, not a mocking framework).
- **Real integration tests** (`test_docker_backend_integration.py`) —
  spin up a disposable `alpine` Docker container and drive
  `docker_backend.py`'s effectful functions against it for real.
  Automatically skipped if the `docker` CLI/daemon isn't available in
  your environment.
- **Real system-level E2E test** (`test_e2e_autoscaler.py`) — drives the
  real `watchdog.run_cycle()` control loop, cycle over cycle, against a
  real multi-worker fake fleet inside a real container, proving
  recycle + self-heal + autoscale work together as the running system
  would actually behave (not mocked, not unit-isolated). Shares the
  container-bootstrap fixture (`running_alpine_container`) with the
  integration tests above, defined once in `tests/conftest.py`.
  Automatically skipped under the same condition.

Coverage is enforced at 90% in CI (`pytest --cov-fail-under=90`); the
project currently sits at 100%.

## Linting

```bash
ruff check src/ tests/
```

CI fails the build on any lint or test failure — please run both locally
before opening a PR.

## Code style expectations

This project deliberately separates two kinds of code, and PRs should
respect the boundary:

1. **Pure logic** (`core.py`) — no I/O, no `subprocess`, no filesystem, no
   `docker`. Every function takes plain data in and returns plain data
   out. This is where almost all the "interesting" bugs live, and it's
   why the whole three-tier algorithm is unit tested without a single
   mock.
2. **Effectful I/O** (`docker_backend.py`) — the *only* place
   `subprocess`/filesystem calls happen. Per the project's anti-mock
   policy, these functions are not unit-mocked; they're covered by real
   integration tests against a disposable container. If you add new
   effectful behavior, add a real integration test for it (see
   `test_docker_backend_integration.py` for the pattern), not a mock.

**No mocking of core logic.** If you find yourself reaching for
`unittest.mock` to test `core.py` or `watchdog.py`, that's a sign the
function under test should either be pure (move I/O out) or the
dependency should be injected as a plain fake (see `watchdog.py`'s tests
for the pattern) — not intercepted with a mocking framework.

**Pure-function-first.** New decision logic (a new threshold, a new
recycling heuristic, etc.) belongs in `core.py` as a pure function first;
wire it into `watchdog.py`/`docker_backend.py` second.

## Adding a new config field

1. Add the field (with a sensible default) to `AutoscalerConfig` in
   `config.py`.
2. Add it to `STR_FIELDS`/`INT_FIELDS` in `cli.py` so it gets a `--flag`.
3. Use it wherever it belongs (`core.py` for a decision threshold,
   `docker_backend.py` for I/O-shaping data).
4. Update the config reference table in `README.md`.
5. If it's something a real deployment would set, add it (with a comment
   explaining *why* that value) to `examples/ragflow.yaml`.

## PR process

- **Branch naming**: `feature/<short-description>`, `fix/<short-description>`,
  or `docs/<short-description>`.
- **PR description** should state: what changed, why, and how it was
  tested (which test file/function covers it, or "manually verified
  against a live container" with the evidence).
- **CI must pass** (lint + tests + coverage threshold) before merge.
- Keep PRs focused — one behavior change per PR is easier to review than
  a bundle of unrelated fixes.

## Reporting issues

Please include:

- The exact command you ran (CLI flags or config file, redacted of any
  secrets).
- The full log output around the failure (`--log-file` output or
  `journalctl -u ragflow-worker-autoscaler` if running under systemd).
- Your deployment's config values relevant to the issue (container name
  pattern is fine to keep, but redact anything sensitive).
- Whether `--dry-run --once` reproduces the same (mis)behavior — this
  isolates "wrong decision" bugs from "wrong I/O" bugs.
