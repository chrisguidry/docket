"""Keep a live subscription on the primary serving its Redis Cluster slot."""

import asyncio
import builtins
import logging
from collections.abc import AsyncIterator, Callable, Iterable
from contextlib import AbstractAsyncContextManager
from types import TracebackType

from redis.exceptions import (
    ConnectionError,
    RedisClusterException,
    RedisError,
    TimeoutError,
)

from . import _redis_cluster as cluster
from ._redis import PubSubClient, without_repeated_arguments
from ._subscription import PUBLISHED, Message, Subscription, ping

logger = logging.getLogger(__name__)

# How long, in seconds, a subscription that moved to another node goes on
# reading from the old one.  A cluster relays each PUBLISH to every node over
# the cluster bus, so a message published just before the new subscription is
# confirmed can still reach the old node after the confirmation arrives, and
# only the old connection receives it.
OVERLAP = 0.1


class ClusterSubscription(Subscription):  # pragma: no cover - needs a cluster
    """A ``Subscription`` that finds another node when its node fails.

    It tries the primary that owns the first channel's hash slot, or the URL's
    address if the topology gives that primary no address.  When that node
    fails to confirm the subscription in its share of the time, or the topology
    is outdated, it reads the topology again, tries the owner if that is now
    another node, and then tries the URL's address.

    A connection error that ends an open subscription also reads the topology
    again, so the reader's next subscription goes to the slot's current owner.

    After a read with a timeout returns nothing, an open subscription also
    moves when the slot's owner is not the node that it is on: another primary
    took over the slot, or it opened at the URL's address and the topology now
    names an owner.  The old primary can leave the cluster and keep running,
    and then its connection stays open and silent, and the messages published
    there before the move are lost: ``listen_with_gaps()`` yields None after
    each move. Timed readers such as a worker's cancellation listener use
    the topology their other commands learned. A caller that only listens
    also checks the slot through the cluster client. A message can arrive
    twice during a move.
    """

    def __init__(
        self,
        nodes: cluster.PubSubNodes,
        open_pubsub: Callable[[str | None], AbstractAsyncContextManager[PubSubClient]],
        *,
        channels: Iterable[str] = (),
        patterns: Iterable[str] = (),
    ) -> None:
        channels, patterns = list(channels), list(patterns)
        self._channel = next(iter(channels + patterns), None)
        self._slot = nodes.slot(self._channel)
        self._nodes = nodes
        self._open_pubsub = open_pubsub
        # The node that this subscription is on
        self._node_name: str | None = None
        self._next_move = 0.0
        # The last owner that refused a move, so each owner warns only once
        self._refused_by: str | None = None
        super().__init__(
            open_pubsub(self._channel), ping, channels=channels, patterns=patterns
        )

    async def __aenter__(self) -> Subscription:
        owner = self._nodes.owner(self._slot)
        self._since = self._nodes.refreshes
        if not self._nodes.outdated and await self._opens_in_its_share():
            return self
        await self._nodes.refresh(self._channel, self._since)
        new_owner = self._nodes.owner(self._slot)
        self._since = self._nodes.refreshes
        if new_owner not in (None, owner) and await self._opens_in_its_share():
            return self
        return await self._open(None, within=cluster.CONNECT_TIMEOUT)

    async def _opens_in_its_share(self) -> bool:
        try:
            await self._open(
                self._channel, within=cluster.CONNECT_TIMEOUT / cluster.SHARES
            )
        except (ConnectionError, TimeoutError):
            logger.debug("Could not subscribe on a cluster node", exc_info=True)
            return False
        except asyncio.CancelledError:
            # A caller with a time limit shorter than this share would
            # otherwise find the same node on each try.
            self._nodes.start_refresh(self._channel, self._since)
            raise
        return True

    async def get_message(self, timeout: float | None) -> Message | None:
        message = await super().get_message(timeout)
        if message is None and timeout and (owner := self._new_owner()) is not None:
            await self._move(owner)
        return message

    async def listen(self) -> AsyncIterator[Message]:
        async for message in self.listen_with_gaps():
            if message is not None:
                yield message

    async def listen_with_gaps(self) -> AsyncIterator[Message | None]:
        """Yield None after each move so the caller can recover missed updates."""
        while True:
            message = await super().get_message(timeout=1.0)
            if message is not None:
                yield message
                continue
            if self._new_owner() is None and self._channel is not None:
                await self._nodes.check_owner(self._channel)
            if (owner := self._new_owner()) is not None and await self._move(owner):
                yield None

    def _new_owner(self) -> str | None:
        """The slot's owner if it is known and is not the node that this
        subscription is on."""
        owner = self._nodes.owner(self._slot)
        if owner is None or owner.name == self._node_name:
            return None
        return owner.name

    async def _move(self, owner: str) -> bool:
        """Subscribe on the slot's new owner, and then close the subscription on
        the old one.  If the new owner doesn't confirm the subscription or
        refuses it, the old subscription stays, a read after ``cluster.CONNECT_TIMEOUT``
        tries again, and only the first failure for each owner logs a
        warning."""
        loop = asyncio.get_running_loop()
        if loop.time() < self._next_move:
            return False
        old_stack, old_pubsub = self._stack, self._pubsub
        self._since = self._nodes.refreshes
        try:
            await self._open(
                self._channel, within=cluster.CONNECT_TIMEOUT / cluster.SHARES
            )
        except asyncio.CancelledError:
            self._pubsub = old_pubsub
            raise
        except (RedisError, RedisClusterException) as error:
            self._pubsub = old_pubsub
            self._next_move = loop.time() + cluster.CONNECT_TIMEOUT
            if self._refused_by != owner:
                self._refused_by = owner
                logger.warning(
                    "The subscription to %s could not move to the slot's new "
                    "primary %s: %s",
                    self._channel,
                    owner,
                    without_repeated_arguments(error),
                )
            return False
        logger.info(
            "The subscription to %s moved to the slot's new primary %s",
            self._channel,
            owner,
        )
        end = loop.time() + OVERLAP
        try:
            while (left := end - loop.time()) > 0:
                # A read that takes a health-check pong ends at once with None,
                # so only the deadline ends this.  A dead connection does the
                # same on every read, so each None yields to the event loop.
                message = await old_pubsub.get_message(timeout=left)
                if message is None:
                    await asyncio.sleep(0)
                elif message["type"] in PUBLISHED:
                    self._early.append(message)
        except Exception:
            logger.debug("Could not read from the old cluster node", exc_info=True)
        finally:
            await old_stack.aclose()
        return True

    async def _open(self, channel: str | None, within: float) -> Subscription:
        # Nothing awaits between here and the open's choice of node.
        node_name = self._nodes.node_for(channel).name
        self._opening = self._open_pubsub(channel)
        try:
            async with asyncio.timeout(within):
                await super().__aenter__()
            self._node_name = node_name
            return self
        except builtins.TimeoutError as error:
            raise TimeoutError(
                f"The Redis Cluster node did not confirm the subscription within "
                f"{within:.1f} seconds"
            ) from error

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await super().__aexit__(exc_type, exc_value, traceback)
        if isinstance(exc_value, (ConnectionError, TimeoutError)):
            await self._nodes.refresh(self._channel, self._since)
