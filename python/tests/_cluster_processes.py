"""Redis Clusters as processes in one Docker container.

Removing a container unmounts its filesystem, which flushes the host's disk.  So
a test process (one xdist worker) starts one container when its first cluster
starts, and runs each cluster as new processes there, with new ports and an empty
directory.
"""

import random
import socket
from collections.abc import Callable, Generator
from concurrent.futures import Future, wait
from contextlib import AbstractContextManager, ExitStack, closing, contextmanager
from threading import Lock, Thread
from uuid import uuid4

from docker import DockerClient
from docker.models.containers import Container

from tests._container import BASE_IMAGE, build_cluster_image, running_container

# Not the PID: test processes in separate containers can have the same one
CONTAINER_LABEL = f"docket-own-clusters-{uuid4()}"


@contextmanager
def empty_container() -> Generator[Container, None, None]:
    """A container with no nodes in it yet.  It uses the host's network, because
    a port that Docker publishes still accepts connections after the node behind
    it is gone."""
    with (
        closing(DockerClient.from_env()) as client,
        running_container(
            client,
            build_cluster_image(client, BASE_IMAGE),
            CONTAINER_LABEL,
            network_mode="host",
            tmpfs={"/data": ""},
        ) as container,
    ):
        yield container


class ClustersContainer:
    """The container that this test process runs its clusters in."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._cleanup = ExitStack()
        self._container: Container | None = None

    def get(self) -> Container:
        """The running container, which the first call starts."""
        with self._lock:
            if self._container is None:
                self._container = self._cleanup.enter_context(empty_container())
            return self._container

    def remove(self) -> None:
        """Remove the container, and any nodes left in it, if get() started it."""
        with self._lock:
            self._container = None
            self._cleanup.close()


clusters_container = ClustersContainer()


@contextmanager
def reserved_ports(nodes: int) -> Generator[tuple[int, ...], None, None]:
    """Data ports for a cluster's nodes.  Each node's bus port, which is its data
    port + 10000, is free too.

    Until the context exits, no other cluster gets these ports, in this test
    process or another, even once the nodes on them have shut down.  Otherwise
    the old cluster's nodes and clients would reach the new one.  A third port
    for each node, its data port + 3000, reserves the other two: this process
    keeps it bound and never listens on it, and the kernel frees it if the
    process is killed.

    The data ports are in 10000-12999, the reservations in 13000-15999, and the
    bus ports in 20000-22999.  docket-rs's test servers use 16379 and up and
    26379 and up.  By default Linux numbers outgoing connections, and sockets
    bound to port 0, from 32768 up, so they do not take a node's port before
    the node starts or after a test stops it.
    """
    ports: list[int] = []
    with ExitStack() as reservations:
        with ExitStack() as held:
            while len(ports) < nodes:
                data_port = random.randrange(10000, 13000)
                try:
                    bind(data_port, held)
                    bind(data_port + 10000, held)
                    bind(data_port + 3000, reservations)
                except OSError:
                    continue
                ports.append(data_port)
        yield tuple(ports)


def bind(port: int, sockets: ExitStack) -> None:
    """Take a port until ``sockets`` closes, or raise OSError if it is taken."""
    # An IPv6 socket that also takes IPv4 conflicts with a listener on any
    # address.  Clients connect to "localhost", which can mean either protocol.
    if socket.has_dualstack_ipv6():
        holder = sockets.enter_context(socket.socket(socket.AF_INET6))
        holder.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
    else:
        holder = sockets.enter_context(socket.socket(socket.AF_INET))
    holder.bind(("", port))


# own-cluster.sh start exits with this when a node exits before it answers,
# because another process has its data port or its bus port
NODE_EXITED = 3


class ClusterCommandFailed(Exception):
    """own-cluster.sh failed.  The message includes its output, when docker-py
    returns it."""

    def __init__(self, command: str, exit_code: int, output: bytes) -> None:
        super().__init__(
            f"own-cluster.sh {command} exited with {exit_code}:\n"
            f"{output.decode(errors='replace')}"
        )
        self.exit_code = exit_code


class HostNetworkUnavailable(Exception):
    """The clusters' container does not share this machine's network."""


def connect(port: int) -> None:
    """Connect to a node, or explain why the container's network is not this
    machine's."""
    try:
        socket.create_connection(("127.0.0.1", port), timeout=5).close()
    except OSError as error:
        raise HostNetworkUnavailable(
            f"A node listens on 127.0.0.1:{port} in the clusters' container, and "
            f"this process cannot connect to it ({error}).  The tests that start "
            "clusters of their own need Docker's host networking.  On Docker "
            "Desktop, turn on Settings > Resources > Network > Enable host "
            "networking.  Rootless Docker's host network is not this machine's, "
            "so these tests do not run there."
        ) from error


class ClusterProcesses:
    """One cluster's processes.

    The methods block, so async callers run them in threads.  A cancelled caller
    leaves its thread running, and the lock makes ``close()`` wait for a
    ``start()`` in such a thread and then stop the cluster that it started.
    """

    def __init__(
        self,
        nodes: int,
        replicas: int,
        choose_ports: Callable[
            [int], AbstractContextManager[tuple[int, ...]]
        ] = reserved_ports,
    ) -> None:
        self._nodes = nodes
        self._replicas = replicas
        self._choose_ports = choose_ports
        self._lock = Lock()
        self._reservations = ExitStack()
        self._directory = ""

    def start(self) -> tuple[int, ...]:
        """Start the cluster and return its nodes' data ports.

        With ``replicas`` set, ``redis-cli --cluster create`` makes the first
        ``nodes / (replicas + 1)`` ports primaries and the rest their replicas.

        A reservation keeps a port from other clusters, and not from other
        programs.  If one takes the port just before the node binds it, the node
        exits, and own-cluster.sh kills the others and fails.  This method
        retries with new ports, and raises the error after the third failure.
        """
        with self._lock:
            attempts = 0
            while True:
                ports = self._reservations.enter_context(
                    self._choose_ports(self._nodes)
                )
                self._directory = f"/data/{uuid4()}"
                try:
                    self._run(
                        "start",
                        # The nodes have no password, and this is the host's
                        # network: any other address is open to the LAN.
                        CLUSTER_BIND="127.0.0.1",
                        CLUSTER_REPLICAS=str(self._replicas),
                        **{f"CLUSTER_PORT_{i}": str(p) for i, p in enumerate(ports)},
                    )
                except ClusterCommandFailed:
                    attempts += 1
                    if attempts == 3:
                        raise
                else:
                    connect(ports[0])
                    return ports

    def pause(self) -> None:
        """Suspend the nodes.  Their ports still accept connections, and nothing
        answers on them."""
        with self._lock:
            self._run("pause")

    def stop(self) -> None:
        """Kill the nodes, paused or not, and return once they are gone.  Does
        nothing if the cluster never started or has already stopped.  The ports
        stay reserved, because the test's clients can still connect to them."""
        with self._lock:
            self._stop()

    def close(self) -> None:
        """Stop the cluster if it runs, and end the reservation of its ports and
        of those that failed starts tried."""
        with self._lock, self._reservations:
            self._stop()

    def _stop(self) -> None:
        if self._directory:
            self._run("stop")
            self._directory = ""

    def _run(self, command: str, **environment: str) -> None:
        exit_code, output = clusters_container.get().exec_run(
            ["/own-cluster.sh", command],
            environment={"CLUSTER_DIR": self._directory, **environment},
        )
        if exit_code != 0:
            raise ClusterCommandFailed(command, exit_code, output)


class StartingCluster:
    """A cluster whose ``start()`` runs in a thread of its own."""

    def __init__(self, nodes: int, replicas: int) -> None:
        self.processes = ClusterProcesses(nodes, replicas)
        self.ports: Future[tuple[int, ...]] = Future()
        Thread(target=self._start, daemon=True).start()

    def _start(self) -> None:
        # A caller that cancelled the future before this thread ran has given
        # up on the cluster, so it never starts.
        if not self.ports.set_running_or_notify_cancel():
            return
        try:
            self.ports.set_result(self.processes.start())
        except BaseException as error:
            self.ports.set_exception(error)

    def close(self) -> None:
        """Wait for the start to end, then stop the cluster and end the
        reservation of its ports."""
        wait([self.ports])
        self.processes.close()


class SpareClusters:
    """Clusters that start before a test asks for them.

    A Redis Cluster node answers CLUSTERDOWN for two seconds after it starts,
    however few nodes its cluster has.  So each time a test takes a cluster,
    another of the same shape starts in the background, and the next test that
    asks for that shape takes it, usually running already.  A spare is still a
    cluster of new processes, on new ports, with an empty directory, and only
    the test that takes it uses it.
    """

    def __init__(self) -> None:
        self._lock = Lock()
        self._spares: dict[tuple[int, int], StartingCluster] = {}
        self.enabled = True

    def take(self, nodes: int, replicas: int) -> StartingCluster:
        """The spare of this shape, or a cluster that starts now if there is
        none, and another spare in its place."""
        with self._lock:
            shape = (nodes, replicas)
            taken = self._spares.pop(shape, None) or StartingCluster(*shape)
            if self.enabled:
                self._spares[shape] = StartingCluster(*shape)
            return taken

    def close(self) -> None:
        """Stop every spare, once it has started."""
        with self._lock:
            spares = list(self._spares.values())
            self._spares.clear()
        for spare in spares:
            spare.close()


spare_clusters = SpareClusters()
