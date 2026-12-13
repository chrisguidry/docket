"""A lost connection must leave a one-node cluster usable by other callers."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import suppress
from datetime import UTC, datetime, timedelta

import pytest
from docket import Docket
from redis.exceptions import ConnectionError

from tests._own_cluster import Node, needs_own_cluster, own_cluster, wait_for

pytestmark = [needs_own_cluster, pytest.mark.timeout(90)]


async def task() -> None: ...


@pytest.fixture
async def node() -> AsyncGenerator[Node, None]:
    async with own_cluster(nodes=1, replicas=0) as cluster:
        yield cluster.nodes[0]


@pytest.fixture
async def single(node: Node) -> AsyncGenerator[Docket, None]:
    async with Docket(name="d", url=f"redis+cluster://localhost:{node.port}") as docket:
        yield docket


async def test_concurrent_adds_survive_a_lost_connection(single: Docket, node: Node):
    later = datetime.now(UTC) + timedelta(hours=1)
    await single.add(task, when=later, key="first")()

    async def held() -> bool:
        clients = await node.client.client_list()
        return sum("b" in client["flags"] for client in clients) >= 10

    await node.client.execute_command("CLIENT", "PAUSE", 2000, "WRITE")
    adding = asyncio.gather(
        *(single.add(task, when=later, key=f"k{i}")() for i in range(10))
    )
    await wait_for(held, timeout=2, description="ten blocked adds")
    clients = await node.client.client_list()
    blocked = next(client["id"] for client in clients if "b" in client["flags"])
    await node.client.client_kill_filter(_id=blocked)

    await adding
    assert len((await single.snapshot()).future) == 11


async def set_in_a_transaction(single: Docket) -> None:
    async with single.redis() as redis, redis.pipeline(transaction=True) as pipeline:
        pipeline.hset("{d}:k", "field", "v")
        await pipeline.execute()


@pytest.fixture
async def after_transaction(single: Docket, node: Node) -> Docket:
    await asyncio.gather(*(set_in_a_transaction(single) for _ in range(4)))
    await node.client.client_kill_filter(skipme=True, _type="normal")
    # Earlier redis-py releases fail the transaction on the dead connection.
    with suppress(ConnectionError):
        await set_in_a_transaction(single)
    return single


async def test_a_failed_transaction_leaves_the_docket_usable(after_transaction: Docket):
    later = datetime.now(UTC) + timedelta(hours=1)
    await after_transaction.add(task, when=later, key="after")()
    assert [e.key for e in (await after_transaction.snapshot()).future] == ["after"]
