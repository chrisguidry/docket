"""Each test's ``docket`` fixture starts empty, whatever the tests before it
left in Redis.  On the ACL legs, docket names repeat from test to test, because
the ACL lists each name's channels."""

import pytest

from docket import Docket


@pytest.mark.parametrize("run", ["one", "another"])
async def test_a_docket_starts_without_what_another_test_left(docket: Docket, run: str):
    """Each run leaves a key for the other to find, so whichever runs second on
    the same test process fails if nothing cleared Redis between them."""
    async with docket.redis() as redis:
        assert await redis.get(docket.key("left-behind")) is None
        await redis.set(docket.key("left-behind"), run, ex=600)
