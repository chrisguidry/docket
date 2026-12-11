"""An XREAD or XREADGROUP reply in each shape that redis-py gives it."""

import pytest

from docket._redis_streams import (
    RedisReadGroupResponse,
    RedisStreamReads,
    stream_reads,
)

MESSAGES = [(b"1-0", {b"a": b"1"}), (b"2-0", {b"b": b"2"})]


@pytest.mark.parametrize(
    "reply, expected",
    [
        (None, []),
        ([], []),
        ({}, []),
        ([(b"stream", MESSAGES)], [(b"stream", MESSAGES)]),
        ({b"stream": [MESSAGES]}, [(b"stream", MESSAGES)]),
        ({b"stream": MESSAGES}, [(b"stream", MESSAGES)]),
        ({b"stream": MESSAGES[:1]}, [(b"stream", MESSAGES[:1])]),
    ],
    ids=[
        "resp2-timeout",
        "resp2-empty",
        "resp3-empty",
        "resp2",
        "resp3",
        "unified",
        "unified-one-message",
    ],
)
def test_stream_reads_gives_stream_and_message_pairs(
    reply: RedisStreamReads | None, expected: RedisReadGroupResponse
):
    assert stream_reads(reply) == expected
