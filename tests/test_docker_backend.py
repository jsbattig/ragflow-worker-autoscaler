"""Tests for ragflow_worker_autoscaler.docker_backend — the thin shell
helpers. Per the anti-mock rule, the actual `docker exec` / kill / respawn
calls are NOT unit-mocked here (faking subprocess.run to lie about docker
behavior would test nothing real); those are validated live against a real
container by the operator (see README "Validating a deployment").

What IS unit tested here, with zero mocking, is the real subprocess
plumbing itself (sh/sh_argv against real shell commands) and the pure
command-building helpers that don't touch a container."""
import ragflow_worker_autoscaler.docker_backend as backend


def test_sh_runs_real_shell_command():
    out, rc = backend.sh("echo hello")
    assert out == "hello"
    assert rc == 0


def test_sh_captures_nonzero_exit_code():
    out, rc = backend.sh("exit 3")
    assert rc == 3


def test_sh_argv_runs_real_command_list_form():
    out, err, rc = backend.sh_argv(["echo", "hi there"])
    assert out == "hi there"
    assert rc == 0


def test_sh_argv_captures_stderr_and_nonzero_rc():
    out, err, rc = backend.sh_argv(["/bin/sh", "-c", "echo oops 1>&2; exit 1"])
    assert "oops" in err
    assert rc == 1


def test_build_docker_exec_ps_argv():
    argv = backend.build_ps_argv("my-container")
    assert argv == [
        "docker", "exec", "my-container",
        "ps", "-eo", "pid,ppid,rss,etime,cmd", "--no-headers",
    ]


def test_build_docker_kill_argv():
    assert backend.build_kill_argv("my-container", 1234, "-TERM") == [
        "docker", "exec", "my-container", "kill", "-TERM", "1234",
    ]


def test_build_docker_signal_check_argv():
    assert backend.build_kill_argv("my-container", 1234, "-0") == [
        "docker", "exec", "my-container", "kill", "-0", "1234",
    ]


def test_build_docker_respawn_argv():
    argv = backend.build_respawn_argv("my-container", "/workdir", "echo hi")
    assert argv == [
        "docker", "exec", "-d", "-w", "/workdir", "my-container",
        "bash", "-c", "echo hi",
    ]


def test_build_docker_inspect_running_argv():
    assert backend.build_inspect_running_argv("my-container") == [
        "docker", "inspect", "-f", "{{.State.Running}}", "my-container",
    ]
