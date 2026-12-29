"""Behavioral tests for PyPI distribution staging from a verified candidate bundle."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from test_release_bundle import artifacts, bundle_tool  # noqa: F401
from test_wheel_manifest import candidates  # noqa: F401


@pytest.fixture
def stager():
    root = Path(__file__).resolve().parents[2]
    spec = importlib.util.spec_from_file_location("stage_pypi_dist", root / "scripts/stage_pypi_dist.py")
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_stages_the_sdist_and_the_wheels_of_every_platform(artifacts, bundle_tool, stager, tmp_path):
    candidate = tmp_path / "candidate"
    revision = "a" * 40
    bundle_tool.build_bundle(
        artifacts,
        candidate,
        revision=revision,
        run_url="https://github.com/example/quixote/actions/runs/42",
    )
    dist = tmp_path / "dist"
    staged = stager.stage_pypi_dist(candidate, dist, revision=revision, tag="v0.1.0a1")
    assert len(staged) == 21
    assert len(list(dist.glob("*.tar.gz"))) == 1
    assert len(list(dist.glob("*.whl"))) == 20
    assert len(list(dist.glob("*win_amd64.whl"))) == 5
    assert len(list(dist.glob("*manylinux_2_28_aarch64.whl"))) == 5
    assert {p.name for p in dist.iterdir()} == {p.name for p in staged}


def test_rejects_tag_mismatch(artifacts, bundle_tool, stager, tmp_path):
    candidate = tmp_path / "candidate"
    revision = "b" * 40
    bundle_tool.build_bundle(
        artifacts,
        candidate,
        revision=revision,
        run_url="https://github.com/example/quixote/actions/runs/43",
    )
    dist = tmp_path / "dist"
    with pytest.raises(ValueError, match="tag 'v0.1.0a2' does not match"):
        stager.stage_pypi_dist(candidate, dist, revision=revision, tag="v0.1.0a2")
    assert not dist.exists()


def test_rejects_revision_mismatch_and_tampered_wheel(artifacts, bundle_tool, stager, tmp_path):
    candidate = tmp_path / "candidate"
    revision = "c" * 40
    bundle_tool.build_bundle(
        artifacts,
        candidate,
        revision=revision,
        run_url="https://github.com/example/quixote/actions/runs/44",
    )
    with pytest.raises(ValueError, match="candidate revision"):
        stager.stage_pypi_dist(candidate, tmp_path / "dist-rev", revision="d" * 40)

    wheel = next((candidate / "wheels/linux").glob("*.whl"))
    wheel.write_bytes(wheel.read_bytes() + b"tampered")
    with pytest.raises(ValueError, match="checksum mismatch"):
        stager.stage_pypi_dist(candidate, tmp_path / "dist-tamper", revision=revision)
    assert not (tmp_path / "dist-tamper").exists()
