"""A worker on a Redis Cluster keeps running and cancelling tasks after the
cluster's nodes change under it.

These tests start clusters of their own, because they shut nodes down.  They
run only on the cluster legs.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import uuid4

import pytest
from docket import ConcurrencyLimit, Docket, Worker

from tests._cluster_processes import clusters_container
from tests._own_cluster import (
    Node,
    docket_name_on,
    done,
    fail_over,
    forget,
    forwarder,
    needs_own_cluster,
    own_cluster,
    replace_primary,
    wait_for,
)
from tests.concurrency_limits.waiters import wait_for_xlen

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


async def test_worker_hears_cancels_after_its_old_primary_is_removed(
    caplog: pytest.LogCaptureFixture,
):
    """The docket's primary fails over and the cluster forgets it, but it keeps
    running, as ``redis-cli --cluster del-node`` leaves it.  The cancellation
    listener's connection to it stays open, and nothing arrives there."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        name = docket_name_on(await old.slot_ranges())
        url = f"redis+cluster://localhost:{stays.port}"

        async with running_worker(name, url, caplog) as recovers:
            await fail_over(cluster.nodes, old)
            await forget(cluster.nodes, old)
            await recovers([node for node in cluster.nodes if node is not old])


async def answer(n: int) -> int:
    return n


async def test_a_waiting_get_result_hears_the_result_after_its_primary_is_removed():
    """The caller's docket sends no commands while get_result() waits, so only
    the subscription's own check can find the slot's new owner."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        name = docket_name_on(await old.slot_ranges())
        url = f"redis+cluster://localhost:{stays.port}"

        async with Docket(name=name, url=url) as caller:
            execution = await caller.add(answer)(42)
            waiting = asyncio.create_task(
                execution.get_result(timeout=timedelta(seconds=60))
            )

            async def listening() -> bool:
                [(_, count)] = await old.client.pubsub_numsub(
                    caller.key(f"state:{execution.key}")
                )
                return count == 1

            await wait_for(listening, timeout=10, description="result subscription")

            await fail_over(cluster.nodes, old)
            await forget(cluster.nodes, old)

            async with Docket(name=name, url=url) as docket:
                docket.register(answer)
                async with Worker(docket) as worker:
                    await worker.run_until_finished()

            assert await waiting == 42


async def test_progress_recovers_an_update_published_on_the_new_primary():
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        name = docket_name_on(await old.slot_ranges())
        url = f"redis+cluster://localhost:{stays.port}"

        async with Docket(name=name, url=url) as caller:
            execution = await caller.add(answer)(42)
            ready = asyncio.Event()
            updates = execution.progress.subscribe(ready=ready)
            async with asyncio.timeout(40), asyncio.TaskGroup() as tasks:
                pending = tasks.create_task(anext(updates))
                await ready.wait()
                await fail_over(cluster.nodes, old)
                await forget(cluster.nodes, old)

                async with Docket(name=name, url=url) as producer:
                    found = await producer.get_execution(execution.key)
                    assert found is not None
                    await found.progress.set_message("on the new primary")

            assert pending.result()["message"] == "on the new primary"
            await updates.aclose()


async def pattern_subscribers(nodes: list[Node]) -> int:
    """How many connections to these nodes have a pattern subscription."""
    clients = [await node.client.client_list() for node in nodes]
    return sum(int(client["psub"]) > 0 for listed in clients for client in listed)


async def test_the_cancellation_listener_moves_once_after_a_failover(
    caplog: pytest.LogCaptureFixture,
):
    """A session that restarts during the failover subscribes again without a
    move, so this counts moves, and the subscriptions that are open."""
    caplog.set_level(logging.INFO, logger="docket._redis_cluster")
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        others = cluster.nodes[1:]
        name = docket_name_on(await old.slot_ranges())
        url = f"redis+cluster://localhost:{stays.port}"

        async with running_worker(name, url, caplog):
            await fail_over(cluster.nodes, old)

            async def moved() -> bool:
                return await pattern_subscribers(others) == 1

            await wait_for(moved, timeout=30, description="the listener to move")
            # The listener looks at the owner after each 0.1 s read.
            await asyncio.sleep(1)

            assert await pattern_subscribers(cluster.nodes) == 1
            moves = [log for log in caplog.records if "moved to" in log.getMessage()]
            assert len(moves) <= 1
            assert "cancellation listener" not in warnings(caplog)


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


async def topology_reads(node: Node, count: int) -> None:
    """Wait until clients have asked ``node`` for the topology ``count`` more
    times, so the worker's clients have read what ``node`` reports now."""
    before = await node.topology_reads()

    async def read() -> bool:
        return await node.topology_reads() - before >= count

    await wait_for(read, timeout=30, description=f"{count} topology reads")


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
            # The worker's clients read the empty node's topology
            await topology_reads(node, 3)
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
                    # The worker's clients read the empty topology
                    await topology_reads(replacement, 3)
                    await replacement.take_every_slot()
                    await recovers(second.nodes)


async def test_the_concurrency_cancel_subscriber_moves_after_a_failover(
    caplog: pytest.LogCaptureFixture,
):
    """Only the subscriber removes a parked task's waiter entry while the
    holder has the slot.  The worker's one slot is busy during the failover,
    so it isn't blocked on a stream read that the failover would end, and its
    session goes on: no subscriber opens again."""
    holder_entered = asyncio.Event()
    release_holder = asyncio.Event()

    async def holder(
        customer_id: int,
        concurrency: ConcurrencyLimit = ConcurrencyLimit(
            "customer_id", max_concurrent=1
        ),
    ) -> None:
        holder_entered.set()
        await asyncio.wait_for(release_holder.wait(), timeout=60)

    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        others = cluster.nodes[1:]
        name = docket_name_on(await old.slot_ranges())
        url = f"redis+cluster://localhost:{stays.port}"
        async with Docket(name=name, url=url) as docket:
            docket.register(holder)
            async with Worker(docket, concurrency=1) as worker:
                running = asyncio.create_task(worker.run_forever())
                await docket.add(holder)(customer_id=1)
                await asyncio.wait_for(holder_entered.wait(), timeout=10)

                parked = await docket.add(holder)(customer_id=1)
                waiters = f"{docket.prefix}:concurrency:customer_id:1:waiters"
                async with Worker(docket, concurrency=1) as parker:
                    parking = asyncio.create_task(parker.run_forever())
                    await wait_for_xlen(docket, waiters, 1)
                    parking.cancel()
                    await asyncio.gather(parking, return_exceptions=True)

                async def both_on(nodes: list[Node]) -> bool:
                    # The cancellation listener and the cancel subscriber
                    return await pattern_subscribers(nodes) == 2

                await wait_for(
                    lambda: both_on([old]), timeout=30, description="both on old"
                )
                await fail_over(cluster.nodes, old)
                await forget(cluster.nodes, old)
                await wait_for(
                    lambda: both_on(others), timeout=30, description="both to move"
                )
                assert "Redis is unavailable, retrying" not in caplog.text

                await docket.cancel(parked.key)
                await wait_for_xlen(docket, waiters, 0)

                release_holder.set()
                running.cancel()
                await asyncio.gather(running, return_exceptions=True)


@pytest.mark.parametrize("url_on_primary", [True, False])
async def test_worker_recovers_after_its_primary_freezes(
    url_on_primary: bool, caplog: pytest.LogCaptureFixture
):
    """A stopped process leaves TCP open, even after its replica takes over."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        survivors = cluster.nodes[1:]
        slots = await old.slot_ranges()
        name = docket_name_on(slots)
        url = f"redis+cluster://localhost:{stays.port}"
        worker_url = f"redis+cluster://localhost:{old.port}" if url_on_primary else url
        pid = (await old.client.info("server"))["process_id"]

        async def taken_over() -> bool:
            owners = [
                await node.primary_port_for_slot(slots[0][0]) for node in survivors
            ]
            return old.port not in owners

        async def signal(which: str) -> None:
            code, output = await asyncio.to_thread(
                clusters_container.get().exec_run, ["sh", "-c", f"kill -{which} {pid}"]
            )
            assert code == 0, output

        async with running_worker(name, worker_url, caplog) as recovers:
            await signal("STOP")
            try:
                await wait_for(
                    taken_over, timeout=30, description="the replica to take over"
                )
                await recovers(survivors, url)
            finally:
                await signal("CONT")
