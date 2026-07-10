"""Command-line entrypoint: `ragflow-worker-autoscaler` (see the
`[project.scripts]` entry in pyproject.toml). Builds an argparse parser
covering every AutoscalerConfig field plus `--config`/`--dry-run`/`--once`,
resolves the final config (YAML file merged with any CLI overrides), sets
up logging, and hands off to watchdog.main_loop with the real
docker_backend module as the effectful backend."""
import argparse
import logging
import logging.handlers
import sys

from ragflow_worker_autoscaler import config as config_module
from ragflow_worker_autoscaler import docker_backend, watchdog

log = logging.getLogger(__name__)

# CLI flag name -> AutoscalerConfig field name, for every overridable
# field. int-typed and str-typed fields are listed separately below so
# build_parser can apply the right argparse `type=`.
INT_FIELDS = (
    "max_worker_rss_mb", "anon_ceiling_mb", "cooldown_seconds", "min_alive",
    "sigterm_wait_seconds", "sigkill_wait_seconds", "respawn_wait_seconds",
    "target_workers", "max_workers", "self_heal_max_per_cycle",
    "scale_up_headroom_mb", "scale_down_margin_mb",
    "direction_change_cooldown_seconds", "tick_interval_seconds",
)
STR_FIELDS = (
    "container", "worker_pattern", "spawn_command_template",
    "memory_stat_path", "spawn_workdir", "log_file",
)


def _flag(field_name):
    return "--" + field_name.replace("_", "-")


def build_parser():
    p = argparse.ArgumentParser(
        prog="ragflow-worker-autoscaler",
        description="Self-healing, self-scaling watchdog for docker-exec-driven "
                     "worker pools (leak-recycle, self-heal, autoscale).",
    )
    p.add_argument("--config", default=None,
                    help="Path to a YAML config file (see examples/ragflow.yaml)")
    p.add_argument("--dry-run", action="store_true",
                    help="Log all decisions without killing, respawning, or scaling anything")
    p.add_argument("--once", action="store_true",
                    help="Run a single pass and exit (for testing)")

    for field in STR_FIELDS:
        p.add_argument(_flag(field), default=None, dest=field,
                        help=f"Override AutoscalerConfig.{field}")
    for field in INT_FIELDS:
        p.add_argument(_flag(field), type=int, default=None, dest=field,
                        help=f"Override AutoscalerConfig.{field}")

    return p


def resolve_config(args):
    """Convert a parsed argparse Namespace into an AutoscalerConfig,
    merging any YAML file (--config) with non-None CLI overrides (CLI
    always wins — see config.load_config)."""
    overrides = {}
    for field in STR_FIELDS + INT_FIELDS:
        value = getattr(args, field, None)
        if value is not None:
            overrides[field] = value
    if args.dry_run:
        overrides["dry_run"] = True
    return config_module.load_config(config_path=args.config, overrides=overrides)


def setup_logging(log_file):
    fmt = "%(asctime)s [ragflow-worker-autoscaler] %(levelname)s %(message)s"
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.addHandler(logging.StreamHandler(sys.stdout))
    if log_file:
        root.addHandler(logging.handlers.RotatingFileHandler(
            log_file, mode="a", maxBytes=5 * 1024 * 1024, backupCount=5))
    for h in root.handlers:
        h.setFormatter(logging.Formatter(fmt))


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    cfg = resolve_config(args)
    setup_logging(cfg.log_file)
    log.info("ragflow-worker-autoscaler starting: container=%s dry_run=%s once=%s "
              "target_workers(seed)=%d max_workers=%d",
              cfg.container, cfg.dry_run, args.once, cfg.target_workers, cfg.max_workers)
    cli_args = watchdog.CycleArgs(dry_run=cfg.dry_run, once=args.once)
    watchdog.main_loop(cfg, cli_args, docker_backend)


if __name__ == "__main__":  # pragma: no cover
    main()
