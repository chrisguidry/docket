"""What the options and credentials in a cluster URL do to subscriptions.

These tests start clusters of their own and run only on the cluster legs.
"""

import asyncio
import ssl
import subprocess
from contextlib import AsyncExitStack
from pathlib import Path

import pytest

from docket._redis import RedisConnection
from tests._own_cluster import forwarder, needs_own_cluster, own_cluster
from tests.test_cluster_subscriptions import assert_hears

pytestmark = [needs_own_cluster, pytest.mark.timeout(180)]


@pytest.fixture
def private_certificate(tmp_path: Path) -> Path:
    """A file with a key and a certificate for localhost that no system CA
    signed."""
    path = tmp_path / "private.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1"]
        + ["-subj", "/CN=localhost"]
        + ["-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1"]
        + ["-keyout", str(path), "-out", str(tmp_path / "certificate.pem")],
        check=True,
        capture_output=True,
    )
    path.write_text(path.read_text() + (tmp_path / "certificate.pem").read_text())
    return path


@pytest.mark.parametrize(
    "options",
    ["ssl_cert_reqs=none", "ssl_ca_certs={certificate}"],
    ids=["unverified", "private-ca"],
)
async def test_subscribes_with_the_urls_tls_options(
    private_certificate: Path, options: str
):
    tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    tls.load_cert_chain(private_certificate)
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        async with forwarder(node.port, tls) as address:
            # CLUSTER SLOTS then lists only the address that speaks TLS.
            await node.client.config_set("cluster-announce-port", address.port)
            query = options.format(certificate=private_certificate)
            url = f"rediss+cluster://localhost:{address.port}?{query}"
            async with RedisConnection(url) as connection:
                async with connection.subscription(channels=["{a}:c"]) as subscription:
                    await assert_hears(subscription, node, "{a}:c")


async def test_subscribes_with_the_urls_client_name():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}?client_name=orders"
        async with RedisConnection(url) as connection:
            async with connection.subscription(channels=["{a}:c"]):
                [subscriber] = await node.client.client_list(_type="pubsub")
                assert subscriber["name"] == "orders"


async def test_subscribes_with_a_password_that_the_url_has_to_encode():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        await node.client.acl_setuser(
            "orders",
            enabled=True,
            passwords=["+p@ss/word"],
            keys=["*"],
            channels=["*"],
            commands=["+@all"],
        )
        url = f"redis+cluster://orders:p%40ss%2Fword@localhost:{node.port}"
        async with RedisConnection(url) as connection:
            async with connection.subscription(channels=["{a}:c"]) as subscription:
                await assert_hears(subscription, node, "{a}:c")


async def test_publishes_with_a_password_that_the_url_has_to_encode():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        await node.client.config_set("requirepass", "p@ss/word")
        url = f"redis+cluster://:p%40ss%2Fword@localhost:{node.port}"
        async with RedisConnection(url) as connection:
            await connection.publish("{a}:c", "hello")
            await connection.publish_many([("{a}:c", "hello")])


@pytest.mark.parametrize(
    "option",
    [
        "socket_timeout=1",
        "health_check_interval=1",
        "decode_responses=true",
        "protocol=3",
        "require_full_coverage=false",
        "ssl_cert_reqs=none",
    ],
)
async def test_an_idle_subscription_still_hears_bytes(option: str):
    """Two seconds is longer than the time that the options set."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}?{option}"
        async with RedisConnection(url) as connection:
            async with connection.subscription(channels=["{a}:c"]) as subscription:
                message = asyncio.ensure_future(anext(subscription.listen()))
                await asyncio.sleep(2)
                await node.client.publish("{a}:c", "hello")
                assert (await asyncio.wait_for(message, 5))["data"] == b"hello"


async def test_max_connections_does_not_limit_subscriptions():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}?max_connections=3"
        async with RedisConnection(url) as connection, AsyncExitStack() as stack:
            for _ in range(5):
                await stack.enter_async_context(
                    connection.subscription(channels=["{a}:c"])
                )
            assert await node.client.pubsub_numsub("{a}:c") == [(b"{a}:c", 5)]
