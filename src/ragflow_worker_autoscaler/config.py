"""Configuration for the worker-pool autoscaler: a dataclass holding every
tunable (container name, worker-match pattern, spawn command template,
cgroup path, and all thresholds/cooldowns) plus a loader that merges an
optional YAML config file with CLI-argument overrides.

Nothing here does any docker/subprocess I/O — only plain file reads via
PyYAML, so it's fully unit testable against real temp files."""
import dataclasses
import os

import yaml

from ragflow_worker_autoscaler import core

REQUIRED_FIELDS = ("container", "worker_pattern", "spawn_command_template")

# Defaults below carry over the exact values proven in the reference
# RAGFlow production deployment (see examples/ragflow.yaml for the full
# rationale of each). Named as constants — not inlined literals — so a
# future maintainer changing one has a single, self-documenting place to
# look, and so tests can assert against the named constant rather than a
# duplicated magic number.
DEFAULT_MEMORY_STAT_PATH = "/sys/fs/cgroup/memory.stat"
DEFAULT_SPAWN_WORKDIR = "/"
DEFAULT_MAX_WORKER_RSS_MB = 4096
DEFAULT_ANON_CEILING_MB = 26624
DEFAULT_COOLDOWN_SECONDS = 300
DEFAULT_MIN_ALIVE = 2
DEFAULT_SIGTERM_WAIT_SECONDS = 15
DEFAULT_SIGKILL_WAIT_SECONDS = 10
DEFAULT_RESPAWN_WAIT_SECONDS = 3
DEFAULT_TARGET_WORKERS = 3
DEFAULT_SELF_HEAL_MAX_PER_CYCLE = 2
DEFAULT_SCALE_UP_HEADROOM_MB = 4096
DEFAULT_SCALE_DOWN_MARGIN_MB = 2048
DEFAULT_DIRECTION_CHANGE_COOLDOWN_SECONDS = 600
DEFAULT_TICK_INTERVAL_SECONDS = 60


@dataclasses.dataclass
class AutoscalerConfig:
    """All settings needed to run one autoscaler instance against one
    docker container's worker pool. Three fields are mandatory (there is
    no sane generic default for them); everything else has a default
    carried over from the proven RAGFlow production deployment."""

    container: str
    worker_pattern: str
    spawn_command_template: str

    memory_stat_path: str = DEFAULT_MEMORY_STAT_PATH
    libdir_lookup_command: list | None = None
    spawn_workdir: str = DEFAULT_SPAWN_WORKDIR

    max_worker_rss_mb: int = DEFAULT_MAX_WORKER_RSS_MB
    anon_ceiling_mb: int = DEFAULT_ANON_CEILING_MB
    cooldown_seconds: int = DEFAULT_COOLDOWN_SECONDS
    min_alive: int = DEFAULT_MIN_ALIVE
    sigterm_wait_seconds: int = DEFAULT_SIGTERM_WAIT_SECONDS
    sigkill_wait_seconds: int = DEFAULT_SIGKILL_WAIT_SECONDS
    respawn_wait_seconds: int = DEFAULT_RESPAWN_WAIT_SECONDS
    target_workers: int = DEFAULT_TARGET_WORKERS
    max_workers: int | None = None
    self_heal_max_per_cycle: int = DEFAULT_SELF_HEAL_MAX_PER_CYCLE
    scale_up_headroom_mb: int = DEFAULT_SCALE_UP_HEADROOM_MB
    scale_down_margin_mb: int = DEFAULT_SCALE_DOWN_MARGIN_MB
    direction_change_cooldown_seconds: int = DEFAULT_DIRECTION_CHANGE_COOLDOWN_SECONDS
    tick_interval_seconds: int = DEFAULT_TICK_INTERVAL_SECONDS

    log_file: str | None = None
    dry_run: bool = False
    once: bool = False


def _load_yaml(config_path):
    # config_path is an operator-supplied local file path (a CLI flag or a
    # systemd ExecStart argument on a machine the operator already
    # controls) — the same trust boundary as any --config flag on a CLI
    # tool. There is no remote/untrusted caller of this function; the
    # existence check below turns a typo'd path into a clear
    # FileNotFoundError instead of a confusing yaml.safe_load crash.
    if not os.path.isfile(config_path):
        raise FileNotFoundError(f"config file not found: {config_path}")
    with open(config_path, "r") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"config file {config_path} must contain a YAML mapping")
    return data


def load_config(config_path=None, overrides=None):
    """Build an AutoscalerConfig from an optional YAML file plus a dict of
    CLI-argument overrides. Precedence, lowest to highest: dataclass
    defaults -> YAML file -> non-None overrides.

    `overrides` values that are None (argparse's convention for "flag not
    given") are ignored rather than stomping a YAML-provided value."""
    merged = {}

    if config_path is not None:
        merged.update(_load_yaml(config_path))

    if overrides:
        for key, value in overrides.items():
            if value is not None:
                merged[key] = value

    missing = [f for f in REQUIRED_FIELDS if f not in merged]
    if missing:
        raise ValueError(
            f"missing required config field(s): {', '.join(missing)}"
        )

    valid_fields = {f.name for f in dataclasses.fields(AutoscalerConfig)}
    unknown = set(merged) - valid_fields
    if unknown:
        raise ValueError(f"unknown config field(s): {', '.join(sorted(unknown))}")

    cfg = AutoscalerConfig(**merged)
    if cfg.max_workers is None:
        cfg.max_workers = core.default_max_workers()
    return cfg
