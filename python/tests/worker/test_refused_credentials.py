"""A worker whose credentials Redis refuses keeps trying them.

On a cluster, entering the Docket raises instead, before a worker runs.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from datetime import timedelta
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from docket import Docket, Worker
from tests._container import ACL_ENABLED, ACLCredentials
from tests.conftest import skip_cluster, skip_memory, wait_until

pytestmark = [skip_memory, skip_cluster]


@pytest.fixture
async def server(
    redis_port: int, acl_credentials: ACLCredentials
) -> AsyncGenerator[Redis, None]:
    """The test Redis, as the user that can create others."""
    password = acl_credentials.admin_password if ACL_ENABLED else None
    async with Redis(port=redis_port, password=password) as server:
        yield server


async def echo(text: str) -> str:
    return text


async def test_a_worker_with_refused_credentials_retries_until_the_server_takes_them(
    redis_port: int,
    server: Redis,
    make_docket_name: Callable[[], str],
    caplog: pytest.LogCaptureFixture,
):
    """The user appears once the worker has been refused, as when the deploy that
    creates it runs late.  A worker subscribes to cancellations before it reads
    any tasks, so the cancellation listener's warning is the one that shows."""
    user = f"late-{uuid4()}"
    url = f"redis://{user}:late@127.0.0.1:{redis_port}/0"
    async with (
        Docket(name=make_docket_name(), url=url) as docket,
        Worker(docket, reconnection_delay=timedelta(milliseconds=50)) as worker,
    ):
        docket.register(echo)
        running = asyncio.create_task(worker.run_forever())
        await wait_until(
            lambda: "reconnecting... (AuthenticationError: " in caplog.text,
            timeout=10,
            description="the worker to be refused",
        )

        await server.acl_setuser(
            user,
            enabled=True,
            passwords=["+late"],
            keys=["*"],
            channels=["*"],
            commands=["+@all"],
        )

        execution = await docket.add(echo)("late")
        assert await asyncio.wait_for(execution.get_result(), 10) == "late"
        running.cancel()
        await asyncio.gather(running, return_exceptions=True)
    await server.acl_deluser(user)
