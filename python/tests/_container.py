"""Docker container management for Redis test infrastructure.

This module handles the lifecycle of Redis containers used in testing,
including single-node Redis, Redis Cluster, and Valkey variants.
"""

import hashlib
import os
import socket
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager, suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Generator, Iterable, ParamSpec, TypeVar, cast

import docker.errors
import redis.exceptions
from docker import DockerClient
from docker.models.containers import Container
from redis import ConnectionPool, Redis
from redis.cluster import RedisCluster

# Parse REDIS_VERSION with suffix modifiers for easy typing:
# - "8.10" - standalone Redis 8.10
# - "8.10-acl" - standalone Redis with ACL
# - "8.10-cluster" - Redis cluster
# - "8.10-cluster-acl" - Redis cluster with ACL
# - "8.10-provider" - standalone Redis with ACL, where the credentials come
#   from a credential provider instead of the URL
# - "valkey-9.1" - standalone Valkey
# - "valkey-9.1-cluster" - Valkey cluster
# - "memory" - in-memory backend
REDIS_VERSION = os.environ.get("REDIS_VERSION", "8.10")
CLUSTER_ENABLED = "-cluster" in REDIS_VERSION
PROVIDER_ENABLED = "-provider" in REDIS_VERSION
ACL_ENABLED = "-acl" in REDIS_VERSION or PROVIDER_ENABLED
BASE_VERSION = (
    REDIS_VERSION.replace("-cluster", "").replace("-acl", "").replace("-provider", "")
)
if BASE_VERSION.startswith("valkey-"):
    BASE_IMAGE = f"valkey/valkey:{BASE_VERSION.replace('valkey-', '')}"
else:
    BASE_IMAGE = f"redis:{BASE_VERSION}"


class ACLCredentials:
    """ACL credentials generated deterministically from worker_id."""

    def __init__(self, worker_id: str) -> None:
        if not ACL_ENABLED:
            self.username = ""
            self.password = ""
            self.admin_password = ""
            self.docket_prefix = "test-docket"
        else:
            # Use worker_id for deterministic credentials per worker
            worker_suffix = worker_id or "main"
            self.username = f"docket-user-{worker_suffix}"
            self.password = f"pass-{worker_suffix}"
            self.admin_password = f"admin-{worker_suffix}"
            self.docket_prefix = f"acl-test-{worker_suffix}"


@contextmanager
def sync_redis(url: str) -> Generator[Redis, None, None]:
    # redis-py 8 defaults the sync client's socket_timeout to 5s, which a
    # FLUSHALL on a busy CI container can exceed.  Keep reads bounded but
    # generous so fixture setup fails only when Redis is genuinely stuck.
    pool: ConnectionPool | None = None
    redis = Redis.from_url(url, socket_timeout=30)
    try:
        with redis:
            pool = redis.connection_pool
            yield redis
    finally:
        if pool:
            pool.disconnect()


@contextmanager
def administrative_redis(port: int, password: str = "") -> Generator[Redis, None, None]:
    if password:
        url = f"redis://:{password}@localhost:{port}/0"
    else:
        url = f"redis://localhost:{port}/0"
    with sync_redis(url) as r:
        yield r


def wait_for_redis(port: int) -> None:
    while True:
        try:
            with administrative_redis(port) as r:
                if r.ping():
                    return
        except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError):
            time.sleep(0.1)


def setup_acl(port: int, creds: ACLCredentials) -> None:
    """Configure Redis ACL for testing with restricted permissions."""
    with administrative_redis(port) as r:
        # PSUBSCRIBE requires literal pattern matches in ACLs.
        # Enumerate patterns for counter-based docket names (1-200).
        channel_patterns: list[str] = []
        for i in range(1, 201):
            channel_patterns.append(f"{creds.docket_prefix}-{i}:cancel:*")
            channel_patterns.append(f"{creds.docket_prefix}-{i}:state:*")
            channel_patterns.append(f"{creds.docket_prefix}-{i}:progress:*")
        r.acl_setuser(
            creds.username,
            enabled=True,
            passwords=[f"+{creds.password}"],
            keys=[f"{creds.docket_prefix}*:*", "my-application:*"],
            channels=channel_patterns,
            commands=["+@all"],
        )

        r.acl_setuser(
            "default",
            enabled=True,
            passwords=[f"+{creds.admin_password}"],
        )


def setup_cluster_acl(ports: tuple[int, ...], creds: ACLCredentials) -> None:
    """Configure ACL on all cluster nodes."""
    for port in ports:
        with administrative_redis(port) as r:
            # PSUBSCRIBE requires literal pattern matches in ACLs.
            # Enumerate patterns for counter-based docket names (1-200).
            channel_patterns: list[str] = []
            for i in range(1, 201):
                channel_patterns.append(f"{{{creds.docket_prefix}-{i}}}:cancel:*")
                channel_patterns.append(f"{{{creds.docket_prefix}-{i}}}:state:*")
                channel_patterns.append(f"{{{creds.docket_prefix}-{i}}}:progress:*")
            r.acl_setuser(
                creds.username,
                enabled=True,
                passwords=[f"+{creds.password}"],
                # RateLimit, Cooldown, and Debounce keys have no hash tag, as
                # docs/production.md says.
                keys=[
                    f"{{{creds.docket_prefix}*}}:*",
                    f"{creds.docket_prefix}*:ratelimit:*",
                    f"{creds.docket_prefix}*:cooldown:*",
                    f"{creds.docket_prefix}*:debounce:*",
                    "{my-application}:*",
                ],
                channels=channel_patterns,
                commands=["+@all"],
            )

            r.acl_setuser(
                "default",
                enabled=True,
                passwords=[f"+{creds.admin_password}"],
            )


P = ParamSpec("P")
T = TypeVar("T")


def with_image_retry(fn: Callable[P, T], max_retries: int = 3) -> Callable[P, T]:
    """Wrap a function to retry on ImageNotFound with exponential backoff."""

    def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
        last_error: Exception | None = None
        for attempt in range(max_retries):
            try:
                return fn(*args, **kwargs)
            except docker.errors.ImageNotFound as e:
                last_error = e
                if attempt < max_retries - 1:
                    wait = 2**attempt
                    print(
                        f"[with_image_retry] ImageNotFound on attempt {attempt + 1}/{max_retries}, retrying in {wait}s: {e}"
                    )
                    time.sleep(wait)
                else:
                    print(
                        f"[with_image_retry] ImageNotFound on final attempt {attempt + 1}/{max_retries}, giving up: {e}"
                    )
        raise last_error or docker.errors.ImageNotFound("Image pull failed")

    return wrapper


@contextmanager
def running_container(
    client: DockerClient,
    image: str,
    container_label: str,
    script: str = "",
    **options: Any,
) -> Generator[Container, None, None]:
    """A container that runs until the context exits or this process ends.

    It runs ``script``, which has to leave its servers in the background, and
    then cat.  cat exits when its stdin closes, and the container ends with it.
    This process holds the other end of that stdin, so Docker removes the
    container even if the process is killed.
    """
    container = client.containers.create(
        image,
        command=["sh", "-c", f"{script}\nexec cat"],
        stdin_open=True,
        # Processes outlive the `docker exec` that starts them, so they need an
        # init process to reap them.
        init=True,
        labels={"source": "docket-unit-tests", "container_label": container_label},
        auto_remove=True,
        **options,
    )
    with ExitStack() as attached:
        try:
            stdin = container.attach_socket(params={"stdin": 1, "stream": 1})
            # Closing only the socket object leaves the connection open,
            # because docker-py's response holds it too.
            attached.callback(stdin._response.close)
            container.start()
        except BaseException:
            # Docker may have removed it already, because it failed to start
            with suppress(docker.errors.APIError):
                container.remove(force=True)
            raise

        yield container


def prepare_images(client: DockerClient) -> None:
    """Pull and build the images that the test containers run, unless this
    machine has them."""
    try:
        client.images.get(BASE_IMAGE)
    except docker.errors.ImageNotFound:
        with_image_retry(client.images.pull)(BASE_IMAGE)
    if CLUSTER_ENABLED:
        build_cluster_image(client, BASE_IMAGE)


def build_cluster_image(client: DockerClient, base_image: str) -> str:
    """Build cluster image from base image, return image tag.

    The tag carries a hash of the cluster directory, so a change to its scripts
    builds a new image instead of reusing a stale one.

    Uses a file lock to serialize builds across parallel xdist workers.
    Without the lock, concurrent builds for the same tag race: one build
    re-tags the image and the Docker SDK's post-build inspect on the
    loser's image ID gets a 404.
    """
    cluster_dir = Path(__file__).parent / "cluster"
    digest = hashlib.sha256()
    for path in sorted(cluster_dir.iterdir()):
        digest.update(path.name.encode())
        digest.update(path.read_bytes())
    base = base_image.replace("/", "-").replace(":", "-")
    tag = f"docket-cluster:{base}-{digest.hexdigest()[:12]}"

    try:
        client.images.get(tag)
        return tag
    except docker.errors.ImageNotFound:
        pass

    lock_path = Path(tempfile.gettempdir()) / f"docket-{tag.replace(':', '-')}.lock"
    with open(lock_path, "wb") as lock_file:
        if sys.platform == "win32":
            import msvcrt

            msvcrt.locking(lock_file.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(lock_file, fcntl.LOCK_EX)

        # Re-check after acquiring lock; another worker may have built it
        try:
            client.images.get(tag)
            return tag
        except docker.errors.ImageNotFound:
            pass

        client.images.build(
            path=str(cluster_dir),
            tag=tag,
            buildargs={"BASE_IMAGE": base_image},
            # Remove the containers that the build steps ran in, also when a
            # step fails
            rm=True,
            forcerm=True,
        )
    return tag


def allocate_cluster_ports(count: int = 3) -> tuple[int, ...]:
    """Allocate free ports for cluster nodes.

    Ports must be < 55536 because Redis cluster bus ports are data_port + 10000,
    and ports cannot exceed 65535.  The nodes share one container, and each binds
    its data port and its bus port there.  So no two data ports can be equal, and
    no data port can be another node's bus port.
    """
    max_port = 55535  # data port + 10000 must be <= 65535
    ports: list[int] = []

    while len(ports) < count:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
            clashes = any(abs(port - other) in (0, 10000) for other in ports)
            if port <= max_port and not clashes:
                ports.append(port)

    return tuple(ports)


@contextmanager
def running_cluster_container(
    client: DockerClient, image: str, container_label: str
) -> Generator[tuple[Container, tuple[int, ...]], None, None]:
    """The running container of a three-node cluster, and its nodes' data ports.

    Nothing holds a port between allocate_cluster_ports() releasing it and Docker
    binding it.  Another xdist worker can take the port in that gap, and Docker
    then refuses the container with a server error.  The function retries with
    new ports, and raises Docker's error after the third failed start.
    """
    with ExitStack() as running:
        attempts = 0
        while True:
            ports = allocate_cluster_ports()
            try:
                container = running.enter_context(
                    running_container(
                        client,
                        image,
                        container_label,
                        "/entrypoint.sh &",
                        # Only the data ports are published.  The bus ports (data
                        # port + 10000) stay inside the container, and every
                        # published port is one more that another worker's
                        # container can publish first.
                        ports={f"{port}/tcp": port for port in ports},
                        environment={
                            f"CLUSTER_PORT_{i}": str(port)
                            for i, port in enumerate(ports)
                        },
                    )
                )
            except docker.errors.APIError as error:
                attempts += 1
                if attempts == 3 or not error.is_server_error():
                    raise
            else:
                break
        yield container, ports


def wait_for_cluster(port: int, timeout: float = 60) -> None:
    """Wait for Redis cluster to be healthy and fully accessible."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            # Try to connect and verify cluster state
            r: RedisCluster = RedisCluster.from_url(f"redis://localhost:{port}")
            info = r.cluster_info()
            if info.get("cluster_state") != "ok":
                r.close()
                time.sleep(0.1)
                continue

            # Verify we can execute a command on the cluster
            r.ping()
            r.close()
            return
        except (
            redis.exceptions.ConnectionError,
            redis.exceptions.ClusterDownError,
            redis.exceptions.RedisClusterException,
            ConnectionResetError,
            OSError,
        ):
            pass
        time.sleep(0.1)
    raise TimeoutError(f"the cluster on port {port} was not ready after {timeout}s")


def cleanup_stale_containers(docker_client: DockerClient) -> None:
    """Remove test containers that never started, because their test process was
    killed between creating and starting them.  A container that started ends
    with its test process."""
    now = datetime.now(timezone.utc)
    stale_threshold = timedelta(minutes=15)

    containers: Iterable[Container] = cast(
        Iterable[Container],
        docker_client.containers.list(
            all=True,
            filters={"label": "source=docket-unit-tests", "status": "created"},
            # Another run can start or remove one while this lists them
            ignore_removed=True,
        ),
    )
    for c in containers:
        try:
            created_str = c.attrs.get("Created", "")  # ty: ignore[missing-union-attribute]
            if created_str:
                created_str = created_str.split(".")[0] + "+00:00"
                created = datetime.fromisoformat(created_str)
                if now - created > stale_threshold:
                    c.remove(force=True)
        except Exception:
            # Ignore errors - container may already be removed or in use
            pass
