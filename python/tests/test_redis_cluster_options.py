"""Which of a cluster URL's options its pub/sub connections get.  What those
options do on a real cluster is tested in test_cluster_url_options.py."""

from typing import Any

import pytest
from redis.asyncio.connection import Connection, SSLConnection

from docket._redis_cluster_options import pubsub_options


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("redis://a:1", {"connection_class": Connection}),
        ("redis://a:1?client_name=me", {"client_name": "me"}),
        ("redis://us%40er:p%40ss@a:1", {"username": "us@er", "password": "p@ss"}),
        ("redis://user:plain@a:1", {"username": "user", "password": "plain"}),
        ("redis://a:1?username=u&password=p", {"username": "u", "password": "p"}),
        (
            "rediss://a:1?ssl_ca_certs=/ca.pem",
            {"connection_class": SSLConnection, "ssl_ca_certs": "/ca.pem"},
        ),
        (
            "redis://a:1?ssl=true&ssl_cert_reqs=none",
            {"connection_class": SSLConnection, "ssl_cert_reqs": "none"},
        ),
    ],
)
def test_options_that_apply_to_pubsub(url: str, expected: dict[str, Any]):
    assert pubsub_options(url).items() >= expected.items()


@pytest.mark.parametrize(
    "option",
    [
        "decode_responses=false",
        "max_connections=5",
        "protocol=3",
        "read_from_replicas=true",
        "require_full_coverage=false",
        "socket_timeout=1",
        # TLS options mean nothing without TLS, and a plain connection refuses them
        "ssl_cert_reqs=none",
    ],
)
def test_options_that_do_not_apply_to_pubsub(option: str):
    assert pubsub_options(f"redis://a:1?{option}") == pubsub_options("redis://a:1")
