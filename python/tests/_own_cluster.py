"""Redis Clusters for tests that replace, pause, or shut down nodes.

Each test starts clusters of its own with ``own_cluster``, because the cluster
that the rest of the suite shares has to keep its nodes.
"""

import asyncio
import ssl
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.crc import key_slot
from redis.exceptions import ConnectionError, ResponseError, TimeoutError

from tests._cluster_processes import spare_clusters
from tests._container import ACL_ENABLED, CLUSTER_ENABLED, wait_for_cluster

needs_own_cluster = pytest.mark.skipif(
    not CLUSTER_ENABLED or ACL_ENABLED or sys.platform == "win32",
    reason="needs a Redis Cluster of its own, without ACLs, in Docker",
)


class Node:
    """One node of a test cluster, addressed by its data port."""

    def __init__(self, port: int) -> None:
        self.port = port
        self.client = Redis(port=port, socket_timeout=10)

    async def node_id(self) -> str:
        return (await self.client.execute_command("CLUSTER", "MYID")).decode()

    async def primary_port_for_slot(self, slot: int) -> int:
        """The port of the primary that owns ``slot``, as this node sees it."""
        for start, end, primary, *_ in await self.client.execute_command(
            "CLUSTER", "SLOTS"
        ):
            if start <= slot <= end:
                return int(primary[1])
        raise AssertionError(f"no node owns slot {slot}")  # pragma: no cover

    async def shut_down(self) -> None:
        """Stop the node, which closes its clients' connections."""
        # Without retries: redis-py would send SHUTDOWN again on the
        # ConnectionError that a successful SHUTDOWN ends with.
        async with Redis(port=self.port, retry=Retry(NoBackoff(), 0)) as client:
            try:
                await client.execute_command("SHUTDOWN", "NOSAVE")
            except ConnectionError:
                pass

    async def slot_ranges(self) -> list[tuple[int, int]]:
        ranges: list[tuple[int, int]] = []
        for start, end, primary, *_ in await self.client.execute_command(
            "CLUSTER", "SLOTS"
        ):
            if int(primary[1]) == self.port:
                ranges.append((start, end))
        return ranges

    async def give_up_every_slot(self) -> None:
        """Answer clients as a new node does before it joins its cluster."""
        await self.client.execute_command("CLUSTER", "FLUSHSLOTS")

    async def restart_empty(self) -> None:
        """Lose the data, the slots, and the clients, as a node does when it
        restarts with no disk."""
        async with self.client.pipeline(transaction=True) as pipeline:
            pipeline.execute_command("FLUSHALL")
            pipeline.execute_command("CLUSTER", "RESET", "HARD")
            await pipeline.execute()
        await self.client.client_kill_filter(skipme=True, _type="normal")
        await self.client.client_kill_filter(_type="pubsub")

    async def take_every_slot(self) -> None:
        await self.client.execute_command("CLUSTER", "ADDSLOTSRANGE", 0, 16383)

        async def cluster_is_ok() -> bool:
            info = await self.client.execute_command("CLUSTER", "INFO")
            return b"cluster_state:ok" in info

        await wait_for(cluster_is_ok, timeout=30, description="cluster_state:ok")

    async def cluster_view(self) -> frozenset[tuple[str, ...]]:
        """Each node that this node is connected to, or is, with its role, its
        primary, its config epoch, and its slots.  It leaves out a node in a
        handshake, or one that it takes to be down."""
        view: set[tuple[str, ...]] = set()
        nodes = (await self.client.execute_command("CLUSTER", "NODES")).decode()
        for line in nodes.splitlines():
            node_id, _, flags, primary, _, _, epoch, link, *slots = line.split()
            flags = set(flags.split(",")) - {"myself"}
            if link != "connected" or flags & {"handshake", "fail?", "fail", "noaddr"}:
                continue
            view.add((node_id, *sorted(flags), primary, epoch, *slots))
        return frozenset(view)

    async def topology_reads(self) -> int:
        """How many times clients have sent this node CLUSTER SLOTS."""
        stats = await self.client.info("commandstats")
        return stats.get("cmdstat_cluster|slots", {"calls": 0})["calls"]


async def wait_for(
    check: Callable[[], Awaitable[bool]], *, timeout: float, description: str
) -> None:
    """Poll ``check()`` every 100 ms until it returns true.  A Redis connection
    error counts as false, because nodes drop connections while the cluster
    changes."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        try:
            if await check():
                return
        except (ConnectionError, TimeoutError, OSError):  # pragma: no cover
            pass
        if loop.time() > deadline:  # pragma: no cover
            raise AssertionError(
                f"timed out after {timeout}s waiting for {description}"
            )
        await asyncio.sleep(0.1)


async def done(value: bool) -> bool:
    return value


class Cluster:
    """A test cluster's nodes, and ways to stop them early.  Paused nodes' ports
    still accept connections, and nothing answers on them or closes the ones
    already open."""

    def __init__(
        self,
        nodes: list[Node],
        pause: Callable[[], Awaitable[None]],
        stop: Callable[[], Awaitable[None]],
    ) -> None:
        self.nodes = nodes
        self.pause = pause
        self.stop = stop


@asynccontextmanager
async def own_cluster(nodes: int, replicas: int) -> AsyncGenerator[Cluster, None]:
    """A cluster of new processes, in a container that this test process's
    clusters share.  It is a spare cluster when one of its shape has already
    started, and a new one otherwise.  With one replica per primary, the primaries are the first
    half of its nodes."""
    starting = spare_clusters.take(nodes, replicas)
    processes = starting.processes
    cluster_nodes: list[Node] = []
    primaries = nodes // (replicas + 1)

    async def pause() -> None:
        await asyncio.to_thread(processes.pause)

    async def stop() -> None:
        await asyncio.to_thread(processes.stop)

    async def replicas_in_sync() -> bool:
        for node in cluster_nodes[primaries:]:
            info = await node.client.info("replication")
            if info.get("master_link_status") != "up":
                return False
        return True

    async def every_node_agrees() -> bool:
        views = {await node.cluster_view() for node in cluster_nodes}
        return len(views) == 1 and len(views.pop()) == len(cluster_nodes)

    try:
        ports = await asyncio.wrap_future(starting.ports)
        cluster_nodes.extend(Node(port) for port in ports)
        await asyncio.to_thread(wait_for_cluster, ports[0])
        await wait_for(replicas_in_sync, timeout=60, description="replicas to sync")
        # Until then, a failover can reach a node that knows the old primary
        # gave up its slots and not yet that the new one took them.
        await wait_for(every_node_agrees, timeout=30, description="every node to agree")
        await all_serve(cluster_nodes)
        yield Cluster(cluster_nodes, pause, stop)
    finally:
        try:
            for node in cluster_nodes:
                await node.client.aclose()
        finally:
            await asyncio.to_thread(starting.close)


class Forwarder:
    """A TCP address that forwards each new connection to one node, as a
    managed service's discovery endpoint does.  ``CLUSTER SLOTS`` never lists
    it, and ``target_port`` can change to a new node.  ``delay`` holds back the
    next connection, so that a test can have several callers wait on it."""

    def __init__(self, target_port: int) -> None:
        self.target_port = target_port
        self.port = 0
        self.delay = 0.0

    async def forward(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        delay, self.delay = self.delay, 0.0
        await asyncio.sleep(delay)
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(
                "127.0.0.1", self.target_port
            )
        except OSError:  # pragma: no cover - the target is gone
            writer.close()
            return

        async def pipe(source: asyncio.StreamReader, sink: asyncio.StreamWriter):
            try:
                while data := await source.read(65536):
                    sink.write(data)
                    await sink.drain()
            except OSError:  # pragma: no cover
                pass
            finally:
                sink.close()

        await asyncio.gather(
            pipe(reader, upstream_writer), pipe(upstream_reader, writer)
        )


@asynccontextmanager
async def forwarder(
    target_port: int, tls: ssl.SSLContext | None = None
) -> AsyncGenerator[Forwarder, None]:
    """A running Forwarder.  With ``tls``, its clients connect with TLS."""
    forwarding = Forwarder(target_port)
    server = await asyncio.start_server(forwarding.forward, "127.0.0.1", 0, ssl=tls)
    forwarding.port = server.sockets[0].getsockname()[1]
    async with server:
        yield forwarding


async def fail_over(nodes: list[Node], old: Node) -> None:
    """Make ``old``'s replica the primary for its slots.  ``old`` stays in the
    cluster as a replica."""
    old_id = await old.node_id()
    replica_lines = await old.client.execute_command("CLUSTER", "REPLICAS", old_id)
    replica_port = int(replica_lines[0].split()[1].split(b"@")[0].split(b":")[1])
    new = next(node for node in nodes if node.port == replica_port)
    survivors = [node for node in nodes if node is not old]
    old_slots = await old.slot_ranges()

    await new.client.execute_command("CLUSTER", "FAILOVER")

    async def everyone_sees_the_new_primary() -> bool:
        for node in survivors:
            for start, _ in old_slots:
                if await node.primary_port_for_slot(start) != new.port:
                    return False
        return True

    await wait_for(
        everyone_sees_the_new_primary, timeout=30, description="failover to finish"
    )


async def forget(nodes: list[Node], left: Node) -> None:
    """Make the other nodes forget ``left``, which goes on running."""
    left_id = await left.node_id()
    for node in nodes:
        if node is not left:
            await node.client.execute_command("CLUSTER", "FORGET", left_id)


async def replace_primary(nodes: list[Node], old: Node) -> None:
    """Fail ``old`` over to its replica, then shut ``old`` down and make the
    other nodes forget it, as a managed service does when it replaces a node."""
    old_id = await old.node_id()
    survivors = [node for node in nodes if node is not old]
    await fail_over(nodes, old)
    await old.shut_down()

    for node in survivors:
        try:
            await node.client.execute_command("CLUSTER", "FORGET", old_id)
        except ResponseError:  # pragma: no cover - the node already forgot it
            pass

    await all_serve(survivors)


async def all_serve(nodes: list[Node]) -> None:
    """Wait until every one of ``nodes`` sees a working cluster.  Until then it
    answers commands with CLUSTERDOWN."""

    async def cluster_is_ok() -> bool:
        for node in nodes:
            info = await node.client.execute_command("CLUSTER", "INFO")
            if b"cluster_state:ok" not in info:
                return False
        return True

    await wait_for(cluster_is_ok, timeout=30, description="cluster_state:ok")


def docket_name_on(ranges: list[tuple[int, int]]) -> str:
    """A docket name whose hash-tagged keys fall in one of these slot ranges."""
    while True:
        name = f"failover-{uuid4()}"
        slot = key_slot(f"{{{name}}}".encode())
        if any(start <= slot <= end for start, end in ranges):
            return name
