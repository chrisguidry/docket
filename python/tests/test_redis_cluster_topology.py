"""Which reply to CLUSTER SLOTS a topology read uses, and that the read closes
its connections.

The nodes here are servers of the tests' own, so these run without a cluster.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass

import pytest
from redis.exceptions import ConnectionError

from docket._redis_cluster_topology import Slots, TopologyNode, read_slots
from tests.test_cluster_silent_nodes import read_command

NEVER = 60.0


@dataclass
class Node:
    """A node that names itself the primary of the slots from ``first`` to
    ``last``, ``after`` a number of seconds."""

    first: int
    last: int
    after: float = 0.0
    port: int = 0
    connections: int = 0

    @property
    def topology(self) -> bytes:
        # An empty host means the node that answers.
        primary = b"*2\r\n$0\r\n\r\n:%d\r\n" % self.port
        replica = b"*2\r\n$9\r\n127.0.0.2\r\n:1\r\n"
        slots = b"*4\r\n:%d\r\n:%d\r\n" % (self.first, self.last)
        return b"*1\r\n" + slots + primary + replica

    async def serve(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.connections += 1
        try:
            while await read_command(reader) != "CLUSTER":
                writer.write(b"+OK\r\n")
            async with asyncio.timeout(self.after):
                await reader.read()
        except TimeoutError:
            writer.write(self.topology)
            await reader.read()
        except (ValueError, OSError, asyncio.IncompleteReadError):  # pragma: no cover
            pass
        finally:
            self.connections -= 1
            writer.close()


@asynccontextmanager
async def running(*nodes: Node) -> AsyncGenerator[list[TopologyNode], None]:
    async with AsyncExitStack() as stack:
        for node in nodes:
            server = await asyncio.start_server(node.serve, "127.0.0.1", 0)
            await stack.enter_async_context(server)
            node.port = server.sockets[0].getsockname()[1]
        yield [TopologyNode("127.0.0.1", n.port, protocol=2) for n in nodes]


async def read(nodes: list[TopologyNode], within: float) -> Slots:
    """Read who owns slot 0 from nodes that the last topology listed."""
    listed = {node.name for node in nodes}
    return await read_slots(nodes, slot=0, within=within, listed=listed)


@pytest.mark.parametrize(
    "unused, used",
    [
        pytest.param(Node(0, 5460), Node(0, 16383, after=0.2), id="complete"),
        pytest.param(Node(0, 99), Node(0, 5460, after=0.2), id="most-slots"),
        pytest.param(Node(0, 5460, after=0.2), Node(0, 5460), id="first-of-equals"),
        pytest.param(Node(1, 16383), Node(0, 99, after=0.2), id="names-a-primary"),
        pytest.param(Node(0, 16383, after=NEVER), Node(0, 99), id="not-silent"),
    ],
)
async def test_a_topology_read_prefers_the_reply_that_is(unused: Node, used: Node):
    async with running(unused, used) as nodes:
        slots = await read(nodes, within=1)

    assert (slots[0][0].host, slots[0][0].port) == ("127.0.0.1", used.port)


@pytest.mark.parametrize(
    "listed, used",
    [
        pytest.param(Node(0, 16383, after=0.2), "listed", id="complete"),
        pytest.param(Node(0, 5460, after=0.2), "unlisted", id="partial"),
        pytest.param(Node(0, 16383, after=NEVER), "unlisted", id="silent"),
    ],
)
async def test_a_complete_reply_from_an_unlisted_node_loses_only_to_a(
    listed: Node, used: str
):
    """The URL can name a primary that was cut off from the cluster and still
    covers every slot, or a discovery endpoint that no topology lists."""
    unlisted = Node(0, 16383)
    async with running(listed, unlisted) as nodes:
        async with asyncio.timeout(5):
            slots = await read_slots(nodes, 0, NEVER, listed={nodes[0].name})

    assert slots[0][0].port == {"listed": listed, "unlisted": unlisted}[used].port


async def test_a_silent_node_does_not_hold_up_a_complete_reply():
    async with running(Node(0, 16383, after=NEVER), Node(0, 16383)) as nodes:
        async with asyncio.timeout(5):
            assert await read(nodes, within=NEVER)


async def test_a_silent_node_does_not_hold_up_a_partial_reply_for_long():
    """A cluster that leaves slots unassigned has no complete reply to give."""
    async with running(Node(0, 16383, after=NEVER), Node(0, 99)) as nodes:
        async with asyncio.timeout(5):
            assert await read(nodes, within=NEVER)


async def test_a_topology_read_fails_when_no_reply_names_a_primary_for_the_slot():
    async with running(Node(1, 16383), Node(0, 16383, after=NEVER)) as nodes:
        with pytest.raises(ConnectionError, match="named a primary for slot 0"):
            await read(nodes, within=0.5)


class SlowToClose(TopologyNode):
    """A node that takes a moment to close, and counts the times it starts to."""

    closings = 0

    async def disconnect(self) -> None:
        self.closings += 1
        await asyncio.sleep(0.2)
        await super().disconnect()

    @property
    def is_open(self) -> bool:
        return any(connection.is_connected for connection in self._connections)

    async def starts_to_close(self, times: int) -> None:
        async with asyncio.timeout(5):
            while self.closings < times:
                await asyncio.sleep(0.01)


async def test_a_node_is_closed_when_another_nodes_reply_ends_the_read():
    partial, complete = Node(0, 99), Node(0, 16383, after=0.1)
    async with running(partial, complete) as [_, other]:
        node = SlowToClose("127.0.0.1", partial.port, protocol=2)
        assert await read([node, other], within=5)
        assert not node.is_open


async def test_a_node_is_closed_when_the_reads_caller_is_cancelled():
    """The caller is cancelled while the node closes after its reply, and again
    while the read closes it."""
    answers = Node(0, 99)
    async with running(answers):
        node = SlowToClose("127.0.0.1", answers.port, protocol=2)
        reading = asyncio.create_task(read([node], within=5))
        await node.starts_to_close(times=1)
        reading.cancel()
        await node.starts_to_close(times=2)
        reading.cancel()

        with pytest.raises(asyncio.CancelledError):
            await reading
        assert not node.is_open


async def test_only_slots_need_a_complete_topology():
    async with running(Node(0, 100)) as nodes:
        seed = TopologyNode(
            nodes[0].host, nodes[0].port, protocol=2, require_complete=True
        )
        assert await seed.execute_command("PING") == b"OK"
        with pytest.raises(ConnectionError, match="incomplete"):
            await seed.execute_command("CLUSTER SLOTS")


async def test_a_complete_seed_answer_reaches_the_data_client():
    async with running(Node(0, 16383)) as nodes:
        seed = TopologyNode(
            nodes[0].host, nodes[0].port, protocol=2, require_complete=True
        )
        [slots] = await seed.execute_command("CLUSTER SLOTS")
        assert slots[:2] == [0, 16383]
