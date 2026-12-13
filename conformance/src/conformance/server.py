"""A Redis server in Docker, which a scenario can restart."""

import socket
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from docker import DockerClient
from docker.models.containers import Container

from .tls import issue_certificate


def get_free_port() -> int:
    """Find an available TCP port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@asynccontextmanager
async def run_redis(
    version: str, tls: Path | None = None
) -> AsyncGenerator[tuple[str, Container], None]:
    """Start a Redis Docker container and yield (url, container).

    Args:
        version: Redis Docker image tag (e.g., "8.10")
        tls: Issue a certificate here and expose a second port for TLS clients.

    Yields:
        Tuple of (redis_url, container) where redis_url is like "redis://localhost:PORT/0"
    """
    port = get_free_port()

    command = ["redis-server"]
    ports: dict[str, int | None] = {"6379/tcp": port}
    volumes: list[str] = []
    if tls is not None:
        await issue_certificate(tls)
        ports["6380/tcp"] = None
        volumes.append(f"{tls}:/tls:ro")
        command.extend(
            [
                "--tls-port",
                "6380",
                "--tls-cert-file",
                "/tls/server.pem",
                "--tls-key-file",
                "/tls/server.key",
                "--tls-ca-cert-file",
                "/tls/ca.pem",
                "--tls-auth-clients",
                "no",
            ]
        )

    client = DockerClient.from_env()
    container: Container = client.containers.run(
        f"redis:{version}",
        detach=True,
        command=command,
        ports=ports,
        volumes=volumes,
        auto_remove=True,
    )

    # Wait for Redis to be ready
    for line in container.logs(stream=True):
        if b"Ready to accept connections" in line:
            break

    try:
        container.reload()
        yield f"redis://localhost:{port}/0", container
    finally:
        container.stop()
