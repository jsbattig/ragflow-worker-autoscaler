"""Tests for ragflow_worker_autoscaler.cli — argparse wiring and config
resolution. Does not start the real watchdog loop; tests build_parser()
and resolve_config() directly (pure argument-parsing / config-merging
logic), and main() only via --once against a real (nonexistent) container
name to prove the CLI wires everything together end-to-end without ever
faking docker."""
import ragflow_worker_autoscaler.cli as cli
import ragflow_worker_autoscaler.config as config


def test_build_parser_defaults():
    parser = cli.build_parser()
    args = parser.parse_args([])
    assert args.config is None
    assert args.container is None
    assert args.dry_run is False
    assert args.once is False


def test_build_parser_accepts_all_overrides():
    parser = cli.build_parser()
    args = parser.parse_args([
        "--config", "examples/ragflow.yaml",
        "--container", "my-container",
        "--target-workers", "5",
        "--max-workers", "8",
        "--dry-run",
        "--once",
    ])
    assert args.config == "examples/ragflow.yaml"
    assert args.container == "my-container"
    assert args.target_workers == 5
    assert args.max_workers == 8
    assert args.dry_run is True
    assert args.once is True


def test_resolve_config_builds_from_cli_overrides_only():
    parser = cli.build_parser()
    args = parser.parse_args([
        "--container", "c",
        "--worker-pattern", r"^x(?P<full_id>\S+)$",
        "--spawn-command-template", "run {host_id}_{consumer_id}",
    ])
    cfg = cli.resolve_config(args)
    assert isinstance(cfg, config.AutoscalerConfig)
    assert cfg.container == "c"


def test_resolve_config_from_yaml_file(tmp_path):
    yaml_file = tmp_path / "cfg.yaml"
    yaml_file.write_text(
        "container: my-container\n"
        "worker_pattern: '^x(?P<full_id>\\S+)$'\n"
        "spawn_command_template: 'run {host_id}_{consumer_id}'\n"
        "target_workers: 5\n"
    )
    parser = cli.build_parser()
    args = parser.parse_args(["--config", str(yaml_file)])
    cfg = cli.resolve_config(args)
    assert cfg.container == "my-container"
    assert cfg.target_workers == 5


def test_resolve_config_cli_override_beats_yaml(tmp_path):
    yaml_file = tmp_path / "cfg.yaml"
    yaml_file.write_text(
        "container: my-container\n"
        "worker_pattern: '^x(?P<full_id>\\S+)$'\n"
        "spawn_command_template: 'run {host_id}_{consumer_id}'\n"
        "target_workers: 5\n"
    )
    parser = cli.build_parser()
    args = parser.parse_args(["--config", str(yaml_file), "--target-workers", "9"])
    cfg = cli.resolve_config(args)
    assert cfg.target_workers == 9


def test_resolve_config_dry_run_flag_sets_override():
    parser = cli.build_parser()
    args = parser.parse_args([
        "--container", "c",
        "--worker-pattern", r"^x(?P<full_id>\S+)$",
        "--spawn-command-template", "run {host_id}_{consumer_id}",
        "--dry-run",
    ])
    cfg = cli.resolve_config(args)
    assert cfg.dry_run is True


def test_setup_logging_writes_to_real_log_file(tmp_path):
    import logging
    log_file = tmp_path / "test.log"
    cli.setup_logging(str(log_file))
    logging.getLogger("ragflow_worker_autoscaler.cli").info("hello from test")
    for handler in logging.getLogger().handlers:
        handler.flush()
    assert log_file.exists()
    assert "hello from test" in log_file.read_text()
    # cleanup: remove handlers this test added so later tests aren't affected
    root = logging.getLogger()
    for h in list(root.handlers):
        root.removeHandler(h)


def test_main_once_runs_a_single_cycle_via_real_docker_backend_module():
    # Prove main() wires cli -> config -> watchdog.main_loop -> the real
    # docker_backend module (not a fake) by pointing container_is_running
    # at a container name that certainly doesn't exist — it must return
    # False and the cycle must be skipped cleanly with no exception.
    argv = [
        "--container", "definitely-not-a-real-container-xyz",
        "--worker-pattern", r"^x(?P<full_id>\S+)$",
        "--spawn-command-template", "run {host_id}_{consumer_id}",
        "--once",
    ]
    cli.main(argv)  # must not raise
