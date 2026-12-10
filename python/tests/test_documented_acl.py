"""Docket under the ACL users that docs/production.md gives."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import suppress
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from docket import Docket, Worker
from docket.execution import ExecutionState
from tests._container import (
    BASE_VERSION,
    CLUSTER_ENABLED,
    ACLCredentials,
    administrative_redis,
)

pytestmark = pytest.mark.skipif(
    BASE_VERSION == "memory", reason="memory:// has no users"
)

DOCS = Path(__file__).parents[2] / "docs" / "production.md"


# The comment above each of the docs' examples for this kind of server
ALL_COMMANDS, ONLY_REQUIRED_COMMANDS = (
    ("# All commands (cluster)", "# Only the required commands (cluster)")
    if CLUSTER_ENABLED
    else (
        "# All commands (standalone and Sentinel)",
        "# Only the required commands (standalone)",
    )
)


def documented_rules(title: str) -> str:
    """The rules of the ``ACL SETUSER`` under the comment ``title`` in the docs."""
    _, found, example = DOCS.read_text().partition(f"{title}\nACL SETUSER docket-user ")
    assert found, f"{DOCS} has no ACL SETUSER docket-user under {title!r}"
    rules = example.replace("\\\n", " ").splitlines()[0]
    assert "orders" in rules, f"{title!r} names no docket 'orders'"
    return rules


@pytest.fixture(
    params=[ALL_COMMANDS, ONLY_REQUIRED_COMMANDS],
    ids=["all-commands", "only-required-commands"],
)
async def documented_docket(
    request: pytest.FixtureRequest,
    redis_ports: tuple[int, ...],
    acl_credentials: ACLCredentials,
) -> AsyncGenerator[Docket, None]:
    """A docket whose user the docs' example makes on every node."""
    name = f"documented-{uuid4()}"
    rules = documented_rules(request.param).replace("orders", name).split()
    for port in redis_ports:
        with administrative_redis(port, acl_credentials.admin_password) as admin:
            admin.execute_command("ACL", "SETUSER", name, *rules)
    scheme = "redis+cluster" if CLUSTER_ENABLED else "redis"
    url = f"{scheme}://{name}:secure-password@localhost:{redis_ports[0]}"
    async with Docket(name=name, url=url) as docket:
        yield docket


@pytest.fixture
async def documented_worker(documented_docket: Docket) -> AsyncGenerator[None, None]:
    async with Worker(documented_docket) as worker:
        running = asyncio.create_task(worker.run_forever())
        yield
        running.cancel()
        with suppress(asyncio.CancelledError):
            await running


@pytest.mark.usefixtures("documented_worker")
async def test_a_documented_user_runs_a_task_and_follows_it(documented_docket: Docket):
    async def permitted() -> str:
        return "permitted"

    execution = await documented_docket.add(permitted)()

    result = await execution.get_result(timeout=timedelta(seconds=10))
    assert result == "permitted"
    async with asyncio.timeout(10):
        event = await anext(aiter(execution.subscribe()))
    assert event["type"] == "state"
    assert event["state"] == ExecutionState.COMPLETED


@pytest.mark.usefixtures("documented_worker")
async def test_a_documented_user_cancels_a_running_task(documented_docket: Docket):
    started, cancelled = asyncio.Event(), asyncio.Event()

    async def endless() -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    execution = await documented_docket.add(endless)()
    async with asyncio.timeout(10):
        await started.wait()

    await documented_docket.cancel(execution.key)

    async with asyncio.timeout(10):
        await cancelled.wait()
