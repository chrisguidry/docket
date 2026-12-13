"""Operate each implementation's docket through Redis's private-CA TLS port."""

import signal
from urllib.parse import urlencode
from uuid import uuid4

from ..harness import Harness
from ..implementations import run as command

TIMEOUT = 60


async def run(harness: Harness) -> None:
    port = harness.container.ports["6380/tcp"][0]["HostPort"]
    query = urlencode({"ssl_ca_certs": harness.workdir / "tls" / "ca.pem"})
    url = f"rediss://127.0.0.1:{port}/0?{query}"

    for implementation in harness.implementations:
        harness.docket = f"conformance-{uuid4()}"
        options = ["--url", url, "--docket", harness.docket]
        cli = str(implementation.cli)

        await command(cli, "strike", "trace", *options)
        await harness.produce(implementation=implementation)
        assert await harness.run_state("order") is None
        struck = await command(cli, "snapshot", *options)
        assert "order" not in struck, struck

        await command(cli, "restore", "trace", *options)
        await harness.produce(implementation=implementation)
        queued = await command(cli, "snapshot", "--stats", *options)
        assert "order" in queued and "trace" in queued, queued
        worker = await harness.start("worker", implementation=implementation)
        assert await harness.settled_state("order", timeout=10) == "completed"
        harness.signal(worker, signal.SIGTERM)
        await harness.exited([worker], timeout=10)
