"""A cluster URL whose username and password both need percent-encoding.

This starts a cluster of its own and runs only on the cluster legs.
"""

import asyncio

import pytest

from docket import Docket, Worker
from tests._own_cluster import needs_own_cluster, own_cluster

pytestmark = [needs_own_cluster, pytest.mark.timeout(180)]


async def echo(text: str) -> str:
    return text


async def test_subscribes_with_a_username_and_password_that_the_url_has_to_encode():
    """The worker's own subscription, the wait for the result, and every command
    use the user that the URL names."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        await node.client.acl_setuser(
            "docket@example/orders",
            enabled=True,
            passwords=["+p@ss/w:rd%"],
            keys=["*"],
            channels=["*"],
            commands=["+@all"],
        )
        userinfo = "docket%40example%2Forders:p%40ss%2Fw%3Ard%25"
        url = f"redis+cluster://{userinfo}@localhost:{node.port}"
        async with Docket(name="encoded", url=url) as docket, Worker(docket) as worker:
            execution = await docket.add(echo)("encoded")
            waiting = asyncio.create_task(execution.get_result())
            await worker.run_until_finished()

            assert await asyncio.wait_for(waiting, 10) == "encoded"
