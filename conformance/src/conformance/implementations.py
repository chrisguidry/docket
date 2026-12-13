"""The docket implementations that the driver can run its agents from.

An implementation is named ``language@version``.  For Python, ``main`` is the
working tree, ``release`` is the newest pydocket tag that PyPI serves, and
anything else is a version on PyPI.  Each one gets its own virtual environment,
and all of them run the agent from the working tree.  For Rust, ``main`` is the working tree,
built with Cargo.
"""

import asyncio
import logging
import sys
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from urllib.error import HTTPError

logger = logging.getLogger(__name__)

REPOSITORY = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class Implementation:
    name: str
    agent: list[str]
    cli: Path
    # Whether the agent runs docket from the working tree, not from a release.
    working_tree: bool


def parse(name: str) -> tuple[str, str]:
    """Split ``language@version`` into its parts; the version may be empty."""
    language, _, version = name.partition("@")
    return language, version


def languages(names: list[str]) -> list[str]:
    """The distinct languages of the named implementations, in the order given."""
    return list(dict.fromkeys(parse(name)[0] for name in names))


# Scenarios that give each implementation its own docket.  Every other scenario
# shares one docket among all its agents, and the languages encode task
# arguments differently (pickle for Python, JSON for Rust), so an agent of one
# language cannot read the tasks that another language's agent wrote.
PER_IMPLEMENTATION = {"telemetry", "operators"}


def refusal(scenario: str, names: list[str]) -> str | None:
    """Why the scenario cannot run on these implementations, or None if it can."""
    mixed = languages(names)
    if len(mixed) > 1 and scenario not in PER_IMPLEMENTATION:
        return (
            f"{scenario} runs all its agents on one docket, so it takes one "
            f"language, but you gave {' and '.join(mixed)}; give it one "
            "language, or run telemetry to compare languages"
        )
    return None


async def prepare(name: str, workdir: Path) -> Implementation:
    language, version = parse(name)
    if language == "python":
        return await prepare_python(version or "main", workdir)
    if language == "rust":
        return await prepare_rust(version or "main")
    raise SystemExit(f"There is no {language} implementation yet")


async def prepare_python(version: str, workdir: Path) -> Implementation:
    if version == "release":
        version = await newest_pydocket_release()

    if version == "main":
        source = ["--editable", str(REPOSITORY / "python")]
    elif on_pypi(version):
        source = [f"pydocket=={version}"]
    else:
        raise SystemExit(f"pydocket {version} is not on PyPI yet")

    venv = workdir / f"python-{version}"
    python = str(venv / "bin" / "python")
    logger.info("Installing pydocket %s into %s", version, venv)
    await run("uv", "venv", "--quiet", str(venv), "--python", sys.executable)
    # pydocket depends only on opentelemetry-api and prometheus-client.  The
    # telemetry scenario's agent also needs the SDK and the OTLP exporter, and
    # older releases have no extra that brings them.
    await run(
        "uv",
        "pip",
        "install",
        "--quiet",
        "--python",
        python,
        *source,
        "opentelemetry-sdk",
        "opentelemetry-exporter-otlp-proto-http",
    )

    agent = str(REPOSITORY / "python" / "conformance-agent")
    return Implementation(
        f"python@{version}",
        [python, agent],
        venv / "bin" / "docket",
        working_tree=version == "main",
    )


async def prepare_rust(version: str) -> Implementation:
    if version != "main":
        raise SystemExit("docket-rs runs only from the working tree, as rust@main")
    logger.info("Building docket-rs's agent")
    await run(
        "cargo",
        "build",
        "--quiet",
        "--release",
        "--manifest-path",
        str(REPOSITORY / "rust" / "Cargo.toml"),
        "--package",
        "docket-conformance-agent",
        "--package",
        "docket-rs",
        "--features",
        "docket-rs/cli,docket-rs/tls-ring",
        "--bins",
    )
    agent = REPOSITORY / "rust" / "target" / "release" / "docket-conformance-agent"
    return Implementation(
        "rust@main", [str(agent)], agent.with_name("docket-rs"), working_tree=True
    )


async def newest_pydocket_release() -> str:
    """The newest pydocket tag whose version PyPI serves.

    A release tag reaches PyPI only after its publish workflow runs the tests
    again, so for several minutes after a tag the newest one is not
    installable.  Until then, the newest release is the tag before it.
    """
    tag = await newest_pydocket_tag()
    while not on_pypi(version := pydocket_version(tag)):
        logger.warning("pydocket %s is not on PyPI yet; trying the tag before", version)
        tag = await newest_pydocket_tag(f"{tag}^")
    return pydocket_version(tag)


async def newest_pydocket_tag(commit: str = "HEAD") -> str:
    """The nearest pydocket tag that ``commit`` contains."""
    return await run(
        "git",
        "describe",
        "--tags",
        "--abbrev=0",
        # Match hatch-vcs in python/pyproject.toml, including Python releases
        # from before the languages started sharing a tag.
        "--match",
        "v[0-9]*",
        "--match",
        "python/v*",
        "--match",
        "[0-9]*",
        commit,
    )


def pydocket_version(tag: str) -> str:
    return tag.removeprefix("python/").removeprefix("v")


def on_pypi(version: str) -> bool:
    url = f"https://pypi.org/pypi/pydocket/{version}/json"
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            return response.status == 200
    except HTTPError as error:
        if error.code == 404:
            return False
        raise


async def run(*command: str) -> str:
    process = await asyncio.create_subprocess_exec(
        *command,
        cwd=REPOSITORY,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    output, _ = await process.communicate()
    if process.returncode != 0:
        raise SystemExit(f"{' '.join(command)} failed:\n{output.decode()}")
    return output.decode().strip()
