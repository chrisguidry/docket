"""A worker on a Redis Cluster keeps running and cancelling tasks after the
cluster's nodes change under it.

These tests start clusters of their own, because they shut nodes down.  They
run only on the cluster legs.
"""

import asyncio
import os
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.crc import key_slot
from redis.exceptions import ConnectionError, ResponseError, TimeoutError

from docket import Docket, Worker
from tests._container import ACL_ENABLED, BASE_VERSION, CLUSTER_ENABLED

pytestmark = [
    pytest.mark.skipif(
        not CLUSTER_ENABLED or ACL_ENABLED or sys.platform == "win32",
        reason="needs a Redis Cluster of its own, without ACLs, in Docker",
    ),
    pytest.mark.timeout(180),
]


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
        """Stop the node, which closes its clients' connections.  Stopping the
        container alone leaves the host side of them open behind Docker's port
        proxy, and a blocking read on one waits for good."""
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
    """A test cluster's nodes, and a way to stop its container early."""

    def __init__(self, nodes: list[Node], stop: Callable[[], Awaitable[None]]):
        self.nodes = nodes
        self.stop = stop


@asynccontextmanager
async def own_cluster(nodes: int, replicas: int) -> AsyncGenerator[Cluster, None]:
    """A cluster in a container of its own.  With one replica per primary, the
    primaries are the first half of its nodes."""
    from docker import DockerClient
    from docker.errors import APIError

    from tests._container import (
        build_cluster_image,
        run_cluster_container,
        wait_for_cluster,
    )

    if BASE_VERSION.startswith("valkey-"):
        base_image = f"valkey/valkey:{BASE_VERSION.replace('valkey-', '')}"
    else:
        base_image = f"redis:{BASE_VERSION}"

    docker_client = DockerClient.from_env()
    image = await asyncio.to_thread(build_cluster_image, docker_client, base_image)
    container, ports = await asyncio.to_thread(
        run_cluster_container,
        docker_client,
        image,
        labels={
            "source": "docket-unit-tests",
            "container_label": f"docket-failover-{os.getpid()}-{uuid4()}",
        },
        nodes=nodes,
        replicas=replicas,
    )
    cluster_nodes = [Node(port) for port in ports]
    primaries = nodes // (replicas + 1)

    async def stop() -> None:
        try:
            await asyncio.to_thread(container.stop, timeout=1)
        except APIError:  # pragma: no cover - already stopped and removed
            pass

    async def replicas_in_sync() -> bool:
        for node in cluster_nodes[primaries:]:
            info = await node.client.info("replication")
            if info.get("master_link_status") != "up":
                return False
        return True

    try:
        await asyncio.to_thread(wait_for_cluster, ports[0])
        await wait_for(replicas_in_sync, timeout=60, description="replicas to sync")
        yield Cluster(cluster_nodes, stop)
    finally:
        for node in cluster_nodes:
            await node.client.aclose()
        await stop()


class Forwarder:
    """A TCP address that forwards each new connection to one node, as a
    managed service's discovery endpoint does.  ``CLUSTER SLOTS`` never lists
    it, and ``target_port`` can change to a new node."""

    def __init__(self, target_port: int) -> None:
        self.target_port = target_port
        self.port = 0

    async def forward(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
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
async def forwarder(target_port: int) -> AsyncGenerator[Forwarder, None]:
    forwarding = Forwarder(target_port)
    server = await asyncio.start_server(forwarding.forward, "127.0.0.1", 0)
    forwarding.port = server.sockets[0].getsockname()[1]
    async with server:
        yield forwarding


async def replace_primary(nodes: list[Node], old: Node) -> None:
    """Fail ``old`` over to its replica, then shut ``old`` down and make the
    other nodes forget it, as a managed service does when it replaces a node."""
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

    await old.shut_down()

    for node in survivors:
        try:
            await node.client.execute_command("CLUSTER", "FORGET", old_id)
        except ResponseError:  # pragma: no cover - the node already forgot it
            pass

    async def cluster_is_ok() -> bool:
        for node in survivors:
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


def warnings(caplog: pytest.LogCaptureFixture) -> str:
    """The distinct warnings and errors in the log, with their exceptions."""
    return "\n".join(
        sorted(
            {
                f"{log.name}: {log.getMessage()} ({log.exc_info[1]!r})"
                if log.exc_info
                else f"{log.name}: {log.getMessage()}"
                for log in caplog.records
                if log.levelname in ("WARNING", "ERROR")
            }
        )
    )


@asynccontextmanager
async def running_worker(
    name: str, url: str, caplog: pytest.LogCaptureFixture
) -> AsyncGenerator[Callable[..., Awaitable[None]], None]:
    """Run a worker that has run one task, and yield a check that it recovers
    after the test changes the cluster.

    The check, given the nodes still in the cluster and optionally a URL for
    the cluster as it is now, asserts that the worker
    runs a task scheduled afterward, subscribes again for cancellations, and
    cancels a running task.  A fresh Docket schedules and cancels the tasks, so
    only the worker has to recover from the change.
    """
    ran: list[str] = []
    runs: list[asyncio.Task[None]] = []
    started = asyncio.Event()
    cancelled = asyncio.Event()

    async def record(label: str) -> None:
        ran.append(label)

    async def wait_forever() -> None:
        started.set()
        try:
            await asyncio.sleep(120)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async def worker_recovers(
        check: Callable[[], Awaitable[bool]], description: str
    ) -> None:
        try:
            await wait_for(check, timeout=30, description=description)
        except AssertionError as error:  # pragma: no cover - the failure report
            stopped = ""
            if runs[0].done() and not runs[0].cancelled():
                stopped = f"; the worker stopped with {runs[0].exception()!r}"
            raise AssertionError(
                f"{error}{stopped}; the worker logged:\n{warnings(caplog)}"
            ) from None

    async def recovers(survivors: list[Node], producer_url: str = url) -> None:
        caplog.clear()

        async def subscribed_again() -> bool:
            counts = [
                await node.client.execute_command("PUBSUB", "NUMPAT")
                for node in survivors
            ]
            return sum(counts) >= 1

        async with Docket(name=name, url=producer_url) as producer:
            producer.register(record)
            producer.register(wait_forever)

            await producer.add(record)("after")
            await worker_recovers(
                lambda: done("after" in ran), "a task scheduled after the change to run"
            )

            # Cancellations reach a running task only through the worker's
            # pattern subscription.
            await worker_recovers(
                subscribed_again, "the cancellation listener to subscribe again"
            )
            await producer.add(wait_forever, key="wait-forever")()
            await worker_recovers(
                lambda: done(started.is_set()), "the long task to start"
            )
            await producer.cancel("wait-forever")
            await worker_recovers(
                lambda: done(cancelled.is_set()), "the running task to be cancelled"
            )

    async with Docket(name=name, url=url) as docket:
        docket.register(record)
        docket.register(wait_forever)
        async with Worker(
            docket,
            minimum_check_interval=timedelta(milliseconds=10),
            scheduling_resolution=timedelta(milliseconds=10),
            reconnection_delay=timedelta(milliseconds=500),
        ) as worker:
            run = asyncio.create_task(worker.run_forever())
            runs.append(run)
            try:
                await docket.add(record)("before")
                await wait_for(
                    lambda: done("before" in ran), timeout=30, description="first task"
                )
                yield recovers
            finally:
                run.cancel()
                await asyncio.gather(run, return_exceptions=True)


@pytest.mark.parametrize(
    ("docket_shard", "url_node"),
    [("replaced", "unchanged"), ("unchanged", "unchanged"), ("replaced", "replaced")],
    ids=["docket-on-replaced-shard", "docket-on-other-shard", "url-names-old-node"],
)
async def test_worker_recovers_after_a_shard_primary_is_replaced(
    docket_shard: str, url_node: str, caplog: pytest.LogCaptureFixture
):
    """The first primary in CLUSTER SLOTS order fails over to its replica and
    then leaves the cluster.  That node is the cluster client's default node,
    which redis-py asks for the keys of XREAD and XREADGROUP.  The docket's
    keys are on that shard, or on a shard whose primary does not change.  The
    URL names a node that stays, or the node that leaves, so that the client
    has to refresh its topology through the nodes it discovered."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        primaries = cluster.nodes[:3]
        # redis-py's default node is the first primary in CLUSTER SLOTS order:
        # the owner of slot 0.
        old_port = await primaries[0].primary_port_for_slot(0)
        old = next(node for node in primaries if node.port == old_port)
        unchanged = [node for node in primaries if node is not old]
        url_port = old.port if url_node == "replaced" else unchanged[0].port
        url = f"redis+cluster://localhost:{url_port}"
        docket_node = old if docket_shard == "replaced" else unchanged[1]
        name = docket_name_on(await docket_node.slot_ranges())

        async with running_worker(name, url, caplog) as recovers:
            if docket_shard == "replaced":
                # The cancellation listener is subscribed on the node that is
                # about to leave.
                assert await old.client.execute_command("PUBSUB", "NUMPAT") >= 1

            await replace_primary(cluster.nodes, old)
            survivors = [node for node in cluster.nodes if node is not old]
            # The URL names a node that is gone, so the fresh Docket that
            # schedules tasks afterward connects through a node that stayed.
            url = f"redis+cluster://localhost:{unchanged[0].port}"
            await recovers(survivors, url)


async def test_worker_recovers_after_its_only_node_is_replaced_behind_its_url(
    caplog: pytest.LogCaptureFixture,
):
    """A cluster of one node, which the docket's URL reaches through an address
    that CLUSTER SLOTS does not list, is replaced by a new node behind the same
    address, as a managed service replaces the node of a one-shard cluster
    with no replicas.  The new node starts empty."""
    async with own_cluster(nodes=1, replicas=0) as first:
        async with forwarder(first.nodes[0].port) as address:
            url = f"redis+cluster://localhost:{address.port}"
            async with running_worker(f"failover-{uuid4()}", url, caplog) as recovers:
                async with own_cluster(nodes=1, replicas=0) as second:
                    address.target_port = second.nodes[0].port
                    await first.nodes[0].shut_down()
                    await first.stop()
                    await recovers(second.nodes)
