"""A worker on a Redis Cluster keeps running and cancelling tasks after the
cluster's nodes change under it.

These tests start clusters of their own, because they shut nodes down.  They
run only on the cluster legs.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import uuid4

import pytest

from docket import Docket, Worker
from tests._own_cluster import (
    Node,
    docket_name_on,
    done,
    forwarder,
    needs_own_cluster,
    own_cluster,
    replace_primary,
    wait_for,
)

pytestmark = [needs_own_cluster, pytest.mark.timeout(180)]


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


async def test_worker_recovers_after_its_node_restarts_empty_at_the_same_address(
    caplog: pytest.LogCaptureFixture,
):
    """The node keeps its address and loses its data and its slots.  It answers
    commands with CLUSTERDOWN until it owns the slots again."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}"
        async with running_worker(f"failover-{uuid4()}", url, caplog) as recovers:
            await node.restart_empty()
            # Long enough for the worker to fail and reconnect several times
            await asyncio.sleep(5)
            await node.take_every_slot()
            await recovers(cluster.nodes)


async def test_worker_recovers_when_the_replacement_node_answers_before_it_owns_slots(
    caplog: pytest.LogCaptureFixture,
):
    """The node behind the docket's URL is replaced by one that answers CLUSTER
    SLOTS with no slots at first.  The worker treats that as an outage: it
    waits, and runs tasks again once the node owns the slots."""
    async with own_cluster(nodes=1, replicas=0) as first:
        async with forwarder(first.nodes[0].port) as address:
            url = f"redis+cluster://localhost:{address.port}"
            async with running_worker(f"failover-{uuid4()}", url, caplog) as recovers:
                async with own_cluster(nodes=1, replicas=0) as second:
                    [replacement] = second.nodes
                    await replacement.give_up_every_slot()
                    address.target_port = replacement.port
                    await first.nodes[0].shut_down()
                    await first.stop()
                    # Long enough for the worker to read the empty topology
                    # several times, at one reconnection each half second.
                    await asyncio.sleep(3)
                    await replacement.take_every_slot()
                    await recovers(second.nodes)
