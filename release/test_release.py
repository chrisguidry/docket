"""Exercise a joint release in a checkout with its own tags."""

import asyncio
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from conformance import implementations

ROOT = Path(__file__).resolve().parents[1]


def run(directory: Path, *command: str) -> None:
    subprocess.run(command, cwd=directory, check=True, timeout=90)


@pytest.fixture
def checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    shutil.copytree(
        ROOT / "python",
        tmp_path / "python",
        ignore=shutil.ignore_patterns(
            ".venv", "__pycache__", "dist", "build", ".pytest_cache"
        ),
    )
    run(tmp_path, "git", "init", "-q")
    run(tmp_path, "git", "add", "python")
    run(
        tmp_path,
        "git",
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.org",
        "commit",
        "-qm",
        "Build pydocket",
    )
    monkeypatch.setattr(implementations, "REPOSITORY", tmp_path)
    return tmp_path


@pytest.mark.parametrize("tag", ["0.26.0", "python/v0.34.0", "v1.2.3"])
def test_python_build_and_conformance_agree(checkout: Path, tag: str):
    run(checkout, "git", "tag", tag)
    run(checkout, "git", "tag", "rust/v9.9.9")
    run(checkout / "python", "uv", "build")
    version = tag.removeprefix("python/").removeprefix("v")
    dist = checkout / "python" / "dist"
    assert (dist / f"pydocket-{version}.tar.gz").exists()
    assert (dist / f"pydocket-{version}-py3-none-any.whl").exists()
    tag = asyncio.run(implementations.newest_pydocket_tag())
    assert implementations.pydocket_version(tag) == version


def test_conformance_release_skips_a_tag_not_yet_on_pypi(
    checkout: Path, monkeypatch: pytest.MonkeyPatch
):
    run(checkout, "git", "tag", "python/v0.34.0")
    commit = ("git", "-c", "user.name=Test", "-c", "user.email=test@example.org")
    run(checkout, *commit, "commit", "-q", "--allow-empty", "-m", "Release")
    run(checkout, "git", "tag", "v0.35.0")
    run(checkout, *commit, "commit", "-q", "--allow-empty", "-m", "Release")
    run(checkout, "git", "tag", "v0.36.0")
    published = {"0.34.0", "0.35.0"}
    monkeypatch.setattr(implementations, "on_pypi", published.__contains__)

    assert asyncio.run(implementations.newest_pydocket_release()) == "0.35.0"

    published.discard("0.35.0")
    assert asyncio.run(implementations.newest_pydocket_release()) == "0.34.0"


def test_python_refuses_artifacts_for_another_release(tmp_path: Path):
    dist = tmp_path / "dist"
    dist.mkdir()
    (dist / ".gitignore").write_text("*\n")
    (dist / "pydocket-1.2.3.tar.gz").touch()
    (dist / "pydocket-1.2.3-py3-none-any.whl").touch()
    command = (sys.executable, str(ROOT / "release/version.py"), "python")
    run(tmp_path, *command, "v1.2.3")
    with pytest.raises(subprocess.CalledProcessError):
        run(tmp_path, *command, "v1.2.4")


@pytest.fixture
def rust(tmp_path: Path) -> Path:
    shutil.copyfile(ROOT / "rust/Cargo.toml", tmp_path / "Cargo.toml")
    shutil.copyfile(ROOT / "rust/Cargo.lock", tmp_path / "Cargo.lock")
    return tmp_path


def prepare(rust: Path, tag: str) -> None:
    run(rust, sys.executable, str(ROOT / "release/version.py"), "rust", tag)


def test_only_workspace_versions_change(rust: Path):
    lock = rust / "Cargo.lock"
    expected = tomllib.loads(lock.read_text())
    local = {p["name"]: p for p in expected["package"] if "source" not in p}
    assert set(local) == {"docket-rs", "docket-rs-macros", "docket-conformance-agent"}
    for package in local.values():
        package["version"] = "1.2.3"

    prepare(rust, "v1.2.3")

    workspace = tomllib.loads((rust / "Cargo.toml").read_text())["workspace"]
    assert workspace["package"]["version"] == "1.2.3"
    assert workspace["dependencies"]["docket-rs-macros"]["version"] == "=1.2.3"
    assert tomllib.loads(lock.read_text()) == expected


@pytest.mark.parametrize("tag", ["rust/v1.2.3", "1.2.3", "v01.2.3", "v1.2", "v1.2.3x"])
def test_invalid_tag_leaves_the_checkout_untouched(rust: Path, tag: str):
    with pytest.raises(subprocess.CalledProcessError):
        prepare(rust, tag)
    assert (rust / "Cargo.toml").read_bytes() == (ROOT / "rust/Cargo.toml").read_bytes()
    assert (rust / "Cargo.lock").read_bytes() == (ROOT / "rust/Cargo.lock").read_bytes()
