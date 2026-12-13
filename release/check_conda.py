"""Compare Docket's runtime dependencies with the pydocket feedstock."""

import re
import subprocess
import tomllib
from collections.abc import Iterator
from difflib import unified_diff
from importlib.metadata import metadata
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version

NAMES = {"redis": "redis-py", "tzdata": "python-tzdata"}
SELECTORS = {None: "", 'sys_platform == "win32"': "  # [win]"}


def check_python(requires_python: str, builds: list[str]) -> None:
    # The recipe pins Python to each build, so the minimum comes from the
    # rendered build matrix rather than a version in requirements.run.
    platforms: dict[str, list[Version]] = {}
    for build in builds:
        if match := re.match(r"(.+)_python(\d+\.\d+)\.", build):
            platforms.setdefault(match[1], []).append(Version(match[2]))
    if not platforms:
        raise SystemExit("No Python builds found in the feedstock's .ci_support")
    for platform, versions in platforms.items():
        if requires_python != f">={min(versions)}":
            raise SystemExit(
                f"{platform} builds start at Python {min(versions)}, "
                f"pyproject.toml requires {requires_python}"
            )


def expected_run(dependencies: list[str]) -> list[str]:
    minimums: dict[tuple[str, str], Version] = {}

    def add(req: Requirement, selector: str) -> None:
        pins = list(req.specifier)
        if len(pins) != 1 or pins[0].operator != ">=":
            raise SystemExit(f"Conda version needs review: {req}")
        name = canonicalize_name(req.name)
        key = NAMES.get(name, name), selector
        # redis is both a direct dependency and part of a selected extra.
        version = Version(pins[0].version)
        minimums[key] = max(version, minimums.get(key, version))

    for req in map(Requirement, dependencies):
        marker = str(req.marker) if req.marker else None
        if marker not in SELECTORS:
            raise SystemExit(f"Conda selector needs review: {req}")
        add(req, SELECTORS[marker])
        for child in extra_requirements(req):
            add(child, SELECTORS[marker])

    return ["python"] + [
        f"{name} >={version}{selector}"
        for (name, selector), version in sorted(minimums.items())
    ]


def extra_requirements(req: Requirement) -> Iterator[Requirement]:
    if not req.extras:
        return
    dist = metadata(req.name)
    missing = req.extras.difference(dist.get_all("Provides-Extra", []))
    if missing:
        raise SystemExit(f"Missing extras need review: {req.name} {sorted(missing)}")

    for child in map(Requirement, dist.get_all("Requires-Dist", [])):
        condition = str(child.marker)
        if "extra" not in condition:
            continue
        if not any(f'"{extra}"' in condition for extra in req.extras):
            continue
        # Evaluating a compound marker here could silently omit a dependency
        # needed on another platform or Python version.
        if child.extras or not re.fullmatch(r'extra == "[^"]+"', condition):
            raise SystemExit(f"Conda extra needs review: {child}")
        yield child


def check_recipe(recipe: str, dependencies: list[str]) -> None:
    # Read only the flat run list. The rest of meta.yaml contains Jinja.
    run = recipe.partition("\n  run:\n")[2]
    actual: list[str] = []
    for line in run.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if not line.startswith("    "):
            break
        if not line.startswith("    - "):
            raise SystemExit(f"Conda run entry needs review: {line}")
        name, _, pin = line[6:].partition(" ")
        actual.append(f"{canonicalize_name(name)} {pin}".rstrip())

    diff = unified_diff(
        sorted(actual),
        sorted(expected_run(dependencies)),
        fromfile="pydocket-feedstock/recipe/meta.yaml",
        tofile="python/pyproject.toml with extras",
        lineterm="",
    )
    if changes := "\n".join(diff):
        raise SystemExit(changes)


def feedstock(path: str, *options: str) -> str:
    return subprocess.check_output(
        [
            "gh",
            "api",
            f"repos/conda-forge/pydocket-feedstock/contents/{path}",
            *options,
        ],
        text=True,
        timeout=30,
    )


if __name__ == "__main__":
    manifest = Path(__file__).resolve().parents[1] / "python/pyproject.toml"
    project = tomllib.loads(manifest.read_text())["project"]
    builds = feedstock(".ci_support", "--jq", ".[].name")
    check_python(project["requires-python"], builds.splitlines())
    recipe = feedstock(
        "recipe/meta.yaml", "-H", "Accept: application/vnd.github.raw+json"
    )
    check_recipe(recipe, project["dependencies"])
