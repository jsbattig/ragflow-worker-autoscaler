"""Sanity test that the package imports and exposes a version string."""
import ragflow_worker_autoscaler as pkg


def test_version_is_defined():
    assert pkg.__version__ == "0.1.0"
