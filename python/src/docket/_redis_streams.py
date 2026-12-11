"""The shapes of redis-py's replies to stream commands.

docket always uses decode_responses=False, so stream replies are bytes all the
way down.  These aliases name the shapes that xrange, xread, xreadgroup,
xclaim, and xautoclaim return, so callers can annotate what they receive
without restating the nesting.
"""

from typing import Sequence, TypeAlias, TypedDict, cast

RedisStreamID: TypeAlias = bytes
RedisMessageID: TypeAlias = bytes
RedisMessage: TypeAlias = dict[bytes, bytes]
RedisMessages: TypeAlias = Sequence[tuple[RedisMessageID, RedisMessage]]
RedisStream: TypeAlias = tuple[RedisStreamID, RedisMessages]
RedisReadGroupResponse: TypeAlias = Sequence[RedisStream]

# redis-py returns an XREAD or XREADGROUP reply in one of three shapes.  Under
# RESP2 it is a list of (stream, messages) pairs.  Under RESP3, which a URL
# selects with ``?protocol=3``, it is a map from each stream to a one-item list
# that holds its messages.  With redis-py 8's ``legacy_responses=false`` it is a
# map from each stream to its messages, at either RESP version.
RedisStreamReads: TypeAlias = (
    RedisReadGroupResponse
    | dict[RedisStreamID, Sequence[RedisMessages]]
    | dict[RedisStreamID, RedisMessages]
)


def stream_reads(reply: RedisStreamReads | None) -> RedisReadGroupResponse:
    """An XREAD or XREADGROUP reply as (stream, messages) pairs, in any of the
    shapes redis-py gives it, and an empty list for a read that timed out."""
    if isinstance(reply, dict):
        return [(stream, _messages(entries)) for stream, entries in reply.items()]
    return reply or []


def _messages(entries: RedisMessages | Sequence[RedisMessages]) -> RedisMessages:
    """A stream's messages, taken out of the one-item list that RESP3's legacy
    shape wraps them in.  Each message is a tuple, never a list."""
    if entries and isinstance(entries[0], list):
        return cast(Sequence[RedisMessages], entries)[0]
    return cast(RedisMessages, entries)


class RedisStreamPendingMessage(TypedDict):
    """One entry returned by XPENDING ... IDLE/RANGE."""

    message_id: bytes
    consumer: bytes
    time_since_delivered: int
    times_delivered: int
