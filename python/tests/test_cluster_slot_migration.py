import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from docket import Docket
from redis.crc import key_slot

from tests._own_cluster import (
    Node,
    docket_name_on,
    needs_own_cluster,
    own_cluster,
    wait_for,
)

pytestmark = [needs_own_cluster, pytest.mark.timeout(60)]

LATER = datetime.now(UTC) + timedelta(hours=1)


async def task() -> None: ...


@dataclass
class Migration:
    source: Node
    target: Node
    slot: int

    async def start(self) -> None:
        """Mark the slot as moving, as `redis-cli --cluster reshard` does before
        it moves the slot's keys."""
        await self.target.client.execute_command(
            "CLUSTER", "SETSLOT", self.slot, "IMPORTING", await self.source.node_id()
        )
        await self.source.client.execute_command(
            "CLUSTER", "SETSLOT", self.slot, "MIGRATING", await self.target.node_id()
        )

    async def finish(self) -> None:
        """Wait for redis-py's normal retry budget to run out first."""

        async def trying() -> bool:
            stats = await self.target.client.info("commandstats")
            return stats.get("cmdstat_asking", {}).get("calls", 0) > 0

        await wait_for(trying, timeout=10, description="the client to follow ASK")
        await asyncio.sleep(1)
        owner = await self.target.node_id()
        await self.target.client.execute_command(
            "CLUSTER", "SETSLOT", self.slot, "NODE", owner
        )
        await self.source.client.execute_command(
            "CLUSTER", "SETSLOT", self.slot, "NODE", owner
        )


@pytest.fixture
async def migration() -> AsyncGenerator[Migration, None]:
    """The slot of the docket named "orders", about to move to another node."""
    async with own_cluster(nodes=3, replicas=0) as cluster:
        slot = key_slot(b"orders")
        port = await cluster.nodes[0].primary_port_for_slot(slot)
        source = next(node for node in cluster.nodes if node.port == port)
        target = next(node for node in cluster.nodes if node is not source)
        yield Migration(source, target, slot)


@pytest.fixture
async def orders(migration: Migration) -> AsyncGenerator[Docket, None]:
    url = f"redis+cluster://localhost:{migration.source.port}"
    async with Docket(name="orders", url=url) as docket:
        yield docket


async def test_an_add_works_while_the_dockets_slot_moves(
    orders: Docket, migration: Migration
):
    await migration.start()
    await asyncio.gather(
        orders.add(task, when=LATER, key="moving")(), migration.finish()
    )
    assert [e.key for e in (await orders.snapshot()).future] == ["moving"]


async def test_a_set_works_while_its_slot_moves(orders: Docket, migration: Migration):
    on_target = docket_name_on(await migration.target.slot_ranges())
    async with orders.redis() as redis:
        # Leave idle connections to the node that the slot moves to.
        await asyncio.gather(*(redis.set(f"{{{on_target}}}:k", "v") for _ in range(4)))
        await migration.start()
        assert await redis.set("{orders}:k", "v")


async def test_interrupted_redirect_cannot_lend_asking_to_another_command(
    migration: Migration,
):
    from docket._redis_cluster_failover import asking
    from redis.asyncio.cluster import ClusterNode
    from redis.asyncio.connection import Connection
    from redis.exceptions import MovedError

    class CancelAfterAsking(Connection):
        def pack_command(self, *args: Any) -> list[bytes]:
            if "interrupted" in args:
                raise asyncio.CancelledError
            return super().pack_command(*args)

    await migration.start()
    target = ClusterNode(
        "127.0.0.1", migration.target.port, connection_class=CancelAfterAsking
    )
    try:
        with pytest.raises(asyncio.CancelledError):
            await asking(target, ("SET", "{orders}:k", "interrupted"), {})
        with pytest.raises(MovedError):
            await target.execute_command("SET", "{orders}:k", "another")
    finally:
        await target.disconnect()
