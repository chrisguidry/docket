"""The clusters that tests start for themselves run in one container, and share
nothing else."""

import asyncio
import runpy
import socket
from collections.abc import Callable, Generator
from contextlib import ExitStack, closing, nullcontext

import pytest
from docker import DockerClient

from tests import _cluster_processes
from tests._cluster_processes import (
    CONTAINER_LABEL,
    NODE_EXITED,
    ClusterCommandFailed,
    ClusterProcesses,
    HostNetworkUnavailable,
    bind,
    clusters_container,
    connect,
    reserved_ports,
    spare_clusters,
)
from tests._own_cluster import needs_own_cluster, own_cluster

pytestmark = [needs_own_cluster, pytest.mark.timeout(180)]


@pytest.fixture(autouse=True)
def without_spare_clusters() -> Generator[None, None, None]:
    """These tests count the nodes and directories in the container, so no
    spare clusters run there while they do."""
    spare_clusters.enabled = False
    spare_clusters.close()
    yield
    spare_clusters.enabled = True


def count_in_the_container(script: str) -> int:
    """How many lines a shell script prints in the clusters' container.  The
    count comes back as the exit code, because docker-py sometimes returns an
    exec's exit code and none of its output."""
    exit_code, _ = clusters_container.get().exec_run(
        ["bash", "-c", f"exit $({script} | wc -l)"]
    )
    return exit_code


def cluster_directories() -> int:
    return count_in_the_container("ls /data")


def node_processes() -> int:
    """Every node in the container, including paused ones and zombies."""
    return count_in_the_container("grep -l redis-server /proc/[0-9]*/comm")


async def is_silent(port: int) -> bool:
    """Whether the port accepts a connection and then answers nothing."""
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(b"PING\r\n")
    try:
        await asyncio.wait_for(reader.read(1), timeout=0.5)
    except asyncio.TimeoutError:
        return True
    else:
        return False
    finally:
        writer.close()


async def test_clusters_run_in_one_container():
    async with own_cluster(nodes=1, replicas=0), own_cluster(nodes=3, replicas=0):
        with closing(DockerClient.from_env()) as docker_client:
            containers = docker_client.containers.list(
                filters={"label": f"container_label={CONTAINER_LABEL}"}
            )

        assert len(containers) == 1
        assert cluster_directories() == 2
        assert node_processes() == 4

    assert cluster_directories() == 0
    assert node_processes() == 0


def test_processes_with_the_same_pid_label_their_containers_differently():
    """Suites that run in separate containers can have the same PID."""
    same_pid = runpy.run_path(_cluster_processes.__file__)

    assert same_pid["CONTAINER_LABEL"] != CONTAINER_LABEL


async def test_a_paused_cluster_accepts_connections_and_stays_silent():
    async with (
        own_cluster(nodes=3, replicas=0) as paused,
        own_cluster(nodes=1, replicas=0) as other,
    ):
        await paused.pause()

        assert [await is_silent(node.port) for node in paused.nodes] == [True] * 3
        assert await other.nodes[0].client.ping()


async def test_a_stopped_cluster_refuses_connections():
    async with (
        own_cluster(nodes=3, replicas=0) as stopped,
        own_cluster(nodes=1, replicas=0) as other,
    ):
        await stopped.stop()

        for node in stopped.nodes:
            with pytest.raises(ConnectionRefusedError):
                await asyncio.open_connection("127.0.0.1", node.port)

        # own_cluster stops its cluster again when a test has stopped it early
        await stopped.stop()

        assert await other.nodes[0].client.ping()


async def test_a_paused_cluster_stops():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        await cluster.pause()
        await cluster.stop()

        with pytest.raises(ConnectionRefusedError):
            await asyncio.open_connection("127.0.0.1", cluster.nodes[0].port)


async def test_a_cluster_pauses_and_stops_after_some_nodes_shut_down():
    async with own_cluster(nodes=3, replicas=0) as cluster:
        shut_down, *survivors = cluster.nodes
        await shut_down.shut_down()

        await cluster.pause()

        assert [await is_silent(node.port) for node in survivors] == [True] * 2

        await cluster.stop()

        assert node_processes() == 0


async def test_a_cluster_pauses_and_stops_after_every_node_shuts_down():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        await cluster.nodes[0].shut_down()

        await cluster.pause()
        await cluster.stop()

        assert cluster_directories() == 0


async def test_a_cluster_starts_with_nothing_from_an_earlier_one():
    async with own_cluster(nodes=1, replicas=0) as earlier:
        client = earlier.nodes[0].client
        await client.set("key", "value")
        await client.acl_setuser("someone", enabled=True, nopass=True)
        await client.config_set("maxmemory", "123mb")
        await client.save()

    async with own_cluster(nodes=1, replicas=0) as later:
        client = later.nodes[0].client
        assert await client.dbsize() == 0
        assert await client.acl_users() == ["default"]
        assert await client.config_get("maxmemory") == {"maxmemory": "0"}


async def test_nodes_listen_only_on_the_loopback_address():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        port = cluster.nodes[0].port
        # The addresses of the listening sockets on the node's data port and
        # bus port, as /proc/net/tcp writes them
        on_the_nodes_ports = (
            "awk '$4 == \"0A\" { print $2 }' /proc/net/tcp /proc/net/tcp6"
            f" | grep -E ':({port:04X}|{port + 10000:04X})$'"
        )
        listening = count_in_the_container(on_the_nodes_ports)
        on_loopback = count_in_the_container(f"{on_the_nodes_ports} | grep ^0100007F:")

    assert (listening, on_loopback) == (2, 2)


async def test_cancelling_a_start_leaves_no_nodes():
    clusters_container.get()

    with pytest.raises(asyncio.TimeoutError):
        async with asyncio.timeout(0.3), own_cluster(nodes=6, replicas=1):
            raise AssertionError("the cluster started too soon to cancel")

    assert cluster_directories() == 0
    assert node_processes() == 0


def reservation_is_held(port: int) -> bool:
    """Whether something holds ``port``'s reservation, its data port + 3000.
    No node ever listens there, so no closed connection lingers on it."""
    with ExitStack() as sockets:
        try:
            bind(port + 3000, sockets)
        except OSError:
            return True
    return False


def test_a_stopped_clusters_ports_are_reserved_until_it_is_closed():
    with closing(ClusterProcesses(nodes=1, replicas=0)) as cluster:
        [port] = cluster.start()
        cluster.stop()
        while_open = reservation_is_held(port)

    assert (while_open, reservation_is_held(port)) == (True, False)


def test_a_node_that_this_process_cannot_reach_points_to_host_networking():
    with (
        reserved_ports(1) as (nothing_listens,),
        pytest.raises(HostNetworkUnavailable, match="Enable host networking"),
    ):
        connect(nothing_listens)


@pytest.fixture(params=["data port", "bus port"])
def taken_port(request: pytest.FixtureRequest) -> Generator[int, None, None]:
    """A data port for a node that cannot start on it, because another socket
    has that port or its bus port."""
    offset = {"data port": 0, "bus port": 10000}[request.param]
    with (
        reserved_ports(1) as (port,),
        socket.create_server(("127.0.0.1", port + offset)),
    ):
        yield port


@pytest.fixture
def cluster_on() -> Generator[Callable[..., ClusterProcesses], None, None]:
    """Makes a cluster that tries these ports, one tuple for each attempt."""
    clusters: list[ClusterProcesses] = []

    def make_cluster(*attempts: tuple[int, ...]) -> ClusterProcesses:
        remaining = iter(attempts)
        cluster = ClusterProcesses(
            len(attempts[0]), 0, lambda _: nullcontext(next(remaining))
        )
        clusters.append(cluster)
        return cluster

    yield make_cluster

    for cluster in clusters:
        cluster.close()


def test_a_cluster_that_loses_a_port_starts_on_others(
    taken_port: int, cluster_on: Callable[..., ClusterProcesses]
):
    with reserved_ports(3) as free:
        ports = cluster_on((*free[:2], taken_port), free).start()

    assert ports == free
    assert cluster_directories() == 1
    assert node_processes() == 3


def test_a_cluster_that_keeps_losing_ports_fails_because_its_node_exited(
    taken_port: int, cluster_on: Callable[..., ClusterProcesses]
):
    cluster = cluster_on(*[(taken_port,)] * 3)

    with pytest.raises(ClusterCommandFailed) as failure:
        cluster.start()

    assert failure.value.exit_code == NODE_EXITED
    assert cluster_directories() == 0
    assert node_processes() == 0


async def test_a_cluster_does_not_use_another_node_on_its_port(
    cluster_on: Callable[..., ClusterProcesses],
):
    """The other node answers on the port, as one of another xdist worker can."""
    async with own_cluster(nodes=1, replicas=0) as other:
        cluster = cluster_on(*[(other.nodes[0].port,)] * 3)

        with pytest.raises(ClusterCommandFailed) as failure:
            await asyncio.to_thread(cluster.start)

        assert failure.value.exit_code == NODE_EXITED
        assert await other.nodes[0].client.ping()
        assert node_processes() == 1
