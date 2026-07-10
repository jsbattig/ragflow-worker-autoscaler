"""Unit tests for ragflow_worker_autoscaler.config — the dataclass and its
YAML-file + CLI-override loader. No real docker/subprocess I/O; file I/O is
exercised against real temp files (tmp_path fixture), never mocked."""
import pytest

import ragflow_worker_autoscaler.config as config

# ── defaults ──────────────────────────────────────────────────────

def test_default_config_has_expected_defaults():
    cfg = config.AutoscalerConfig(
        container="my-container",
        worker_pattern=r"^python3 worker\.py --id (?P<full_id>\S+)$",
        spawn_command_template="python3 worker.py --id {host_id}_{consumer_id}",
    )
    assert cfg.memory_stat_path == "/sys/fs/cgroup/memory.stat"
    assert cfg.max_worker_rss_mb == 4096
    assert cfg.anon_ceiling_mb == 26624
    assert cfg.cooldown_seconds == 300
    assert cfg.min_alive == 2
    assert cfg.sigterm_wait_seconds == 15
    assert cfg.sigkill_wait_seconds == 10
    assert cfg.respawn_wait_seconds == 3
    assert cfg.target_workers == 3
    assert cfg.self_heal_max_per_cycle == 2
    assert cfg.scale_up_headroom_mb == 4096
    assert cfg.scale_down_margin_mb == 2048
    assert cfg.direction_change_cooldown_seconds == 600
    assert cfg.tick_interval_seconds == 60
    assert cfg.max_workers is None  # resolved to cpu_count-1 by load_config, not the dataclass


def test_config_requires_container():
    with pytest.raises(TypeError):
        config.AutoscalerConfig(
            worker_pattern="x", spawn_command_template="y",
        )


# ── load_config: defaults only ───────────────────────────────────

def test_load_config_no_file_no_overrides_raises_without_required_fields():
    with pytest.raises(ValueError, match="container"):
        config.load_config(config_path=None, overrides={})


def test_load_config_overrides_only():
    cfg = config.load_config(config_path=None, overrides={
        "container": "my-container",
        "worker_pattern": r"^x(?P<full_id>\S+)$",
        "spawn_command_template": "run {host_id}_{consumer_id}",
    })
    assert cfg.container == "my-container"
    assert cfg.max_worker_rss_mb == 4096  # default


# ── load_config: YAML file ───────────────────────────────────────

YAML_CONTENT = """\
container: docker-ragflow-cpu-1
worker_pattern: '^python3 rag/svr/task_executor\\.py -i (?P<full_id>\\S+) -t common$'
spawn_command_template: 'LD_PRELOAD="{jemalloc_libdir}/libjemalloc.so" python3 rag/svr/task_executor.py -i {host_id}_{consumer_id} -t common >> /ragflow/logs/task_executor_common_{host_id}_{consumer_id}.log 2>&1'
max_worker_rss_mb: 4096
anon_ceiling_mb: 26624
target_workers: 6
max_workers: 7
"""


def test_load_config_from_yaml_file(tmp_path):
    yaml_file = tmp_path / "ragflow.yaml"
    yaml_file.write_text(YAML_CONTENT)
    cfg = config.load_config(config_path=str(yaml_file), overrides={})
    assert cfg.container == "docker-ragflow-cpu-1"
    assert cfg.target_workers == 6
    assert cfg.max_workers == 7
    assert "task_executor" in cfg.worker_pattern


def test_load_config_cli_overrides_take_precedence_over_yaml(tmp_path):
    yaml_file = tmp_path / "ragflow.yaml"
    yaml_file.write_text(YAML_CONTENT)
    cfg = config.load_config(
        config_path=str(yaml_file),
        overrides={"target_workers": 10},
    )
    assert cfg.target_workers == 10
    assert cfg.container == "docker-ragflow-cpu-1"  # untouched, from YAML


def test_load_config_missing_file_raises():
    with pytest.raises(FileNotFoundError):
        config.load_config(config_path="/nonexistent/path.yaml", overrides={})


def test_load_config_none_overrides_ignored_not_applied(tmp_path):
    # CLI argparse produces None for unset optional flags — load_config must
    # NOT let a None override stomp a YAML-provided value.
    yaml_file = tmp_path / "ragflow.yaml"
    yaml_file.write_text(YAML_CONTENT)
    cfg = config.load_config(
        config_path=str(yaml_file),
        overrides={"target_workers": None, "max_workers": None},
    )
    assert cfg.target_workers == 6
    assert cfg.max_workers == 7


def test_load_config_yaml_file_not_a_mapping_raises(tmp_path):
    yaml_file = tmp_path / "bad.yaml"
    yaml_file.write_text("- item1\n- item2\n")  # a YAML list, not a mapping
    with pytest.raises(ValueError, match="mapping"):
        config.load_config(config_path=str(yaml_file), overrides={})


def test_load_config_unknown_field_raises():
    with pytest.raises(ValueError, match="unknown config field"):
        config.load_config(config_path=None, overrides={
            "container": "c", "worker_pattern": "x", "spawn_command_template": "y",
            "totally_made_up_field": 123,
        })


def test_load_config_resolves_max_workers_default_when_unset():
    cfg = config.load_config(config_path=None, overrides={
        "container": "c", "worker_pattern": "x", "spawn_command_template": "y",
    })
    import ragflow_worker_autoscaler.core as core
    assert cfg.max_workers == core.default_max_workers()


# ── examples/ragflow.yaml regression ──────────────────────────────

def test_examples_ragflow_yaml_loads_and_compiles():
    import os
    import re

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    example_path = os.path.join(repo_root, "examples", "ragflow.yaml")
    cfg = config.load_config(config_path=example_path, overrides={})

    assert cfg.container == "docker-ragflow-cpu-1"
    assert cfg.target_workers == 6
    assert cfg.max_workers == 7
    assert cfg.anon_ceiling_mb == 26624

    compiled = re.compile(cfg.worker_pattern)
    assert "full_id" in compiled.groupindex
