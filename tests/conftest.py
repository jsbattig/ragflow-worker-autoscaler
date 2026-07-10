"""Shared pytest fixtures for tests that need a real, disposable Docker
container to drive docker_backend.py (or the full run_cycle orchestration)
against — per the anti-mock rule, these are never faked.

Extracted here because two test modules now need "a running alpine
container with python3/bash/procps installed": the existing
docker_backend integration tests (single docker_backend calls) and the
new system-level E2E test (the real run_cycle control loop against a
real multi-worker fake fleet). Each gets its own container, named after
the requesting test module, via the module-scoped `running_alpine_container`
fixture below — no duplicated docker-run/poll boilerplate.
"""
import shutil
import subprocess
import time

import pytest

ALPINE_IMAGE = "alpine:latest"

# `docker info` should answer near-instantly on a healthy daemon; this is
# a liveness-probe timeout, not something we want to wait long for.
DOCKER_INFO_TIMEOUT_SECONDS = 10

# Package install (apk add) inside a fresh alpine container is normally a
# few seconds; bounded at 30 x 1s polls so a genuinely broken image/mirror
# fails the test instead of hanging CI.
PACKAGE_INSTALL_POLL_MAX_ATTEMPTS = 30
PACKAGE_INSTALL_POLL_INTERVAL_SECONDS = 1


def docker_available():
    """True if the `docker` CLI is on PATH and a daemon is reachable.
    Used to skip every docker-backed test module in environments (some
    CI runners, some dev sandboxes) without a docker socket."""
    if shutil.which("docker") is None:
        return False
    try:
        r = subprocess.run(
            ["docker", "info"], capture_output=True, timeout=DOCKER_INFO_TIMEOUT_SECONDS,
        )
        return r.returncode == 0
    except Exception:
        return False


def start_alpine_worker_container(name):
    """Start (fresh, force-removing any stale container of the same
    name) a disposable alpine container with procps/bash/python3
    installed, and block (bounded poll) until those tools are confirmed
    present inside it. Returns `name` once ready."""
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    subprocess.run([
        "docker", "run", "-d", "--name", name, ALPINE_IMAGE,
        "sh", "-c",
        "apk add --no-cache procps bash python3 >/dev/null 2>&1 && sleep infinity",
    ], check=True, capture_output=True)

    # Bounded poll for the package install to finish rather than a blind
    # sleep — anti-unbounded-loop: capped iteration count.
    for _ in range(PACKAGE_INSTALL_POLL_MAX_ATTEMPTS):
        r = subprocess.run(
            ["docker", "exec", name, "which", "python3", "bash", "ps"],
            capture_output=True, text=True,
        )
        if r.returncode == 0:
            return name
        time.sleep(PACKAGE_INSTALL_POLL_INTERVAL_SECONDS)
    pytest.fail(f"container {name} never finished installing procps/bash/python3")


def stop_container(name):
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)


@pytest.fixture(scope="module")
def running_alpine_container(request):
    """Module-scoped real alpine container (procps+bash+python3), named
    after the requesting test module so the two consumer modules never
    collide on a shared container name. Guaranteed teardown (`docker rm
    -f`) at module end even if a test in the module fails."""
    module_name = request.module.__name__.rsplit(".", 1)[-1]
    name = f"ragflow-worker-autoscaler-test-{module_name}"
    yield start_alpine_worker_container(name)
    stop_container(name)
