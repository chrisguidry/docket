"""A strike stream entry that cannot be read must not stop the entries after it."""

import asyncio
from typing import Callable

import cloudpickle
import pytest

from docket import StrikeList
from docket._redis import EncodableT, KeyT
from docket.strikelist import Operator, Strike


@pytest.fixture
def strike_name(make_docket_name: Callable[[], str]) -> str:
    return make_docket_name()


# docket-rs writes strike values as JSON, which cloudpickle cannot load.
@pytest.mark.parametrize(
    "unreadable",
    [
        pytest.param(
            {
                b"direction": b"strike",
                b"parameter": b"customer_id",
                b"operator": b"typo",
                b"value": cloudpickle.dumps("ignored"),
            },
            id="invalid-operator",
        ),
        pytest.param(
            {
                b"direction": b"strike",
                b"parameter": b"customer_id",
                b"operator": b"==",
                b"value": b'"blocked"',
            },
            id="docket-rs-parameter-strike",
        ),
        pytest.param(
            {
                b"direction": b"strike",
                b"function": b"some_task",
                b"operator": b"==",
                b"value": b"null",
            },
            id="docket-rs-function-strike",
        ),
    ],
)
async def test_strike_after_an_unreadable_entry_takes_effect(
    redis_url: str, strike_name: str, unreadable: dict[KeyT, EncodableT]
):
    good: dict[KeyT, EncodableT] = {
        **Strike(None, "customer_id", Operator.EQUAL, "blocked").as_message()
    }
    async with StrikeList(url=redis_url, name=strike_name) as writer:
        assert writer._redis is not None
        async with writer._redis.client() as r:
            await r.xadd(writer.strike_key, unreadable)
            await r.xadd(writer.strike_key, good)

    async with StrikeList(url=redis_url, name=strike_name) as strikes:
        await asyncio.wait_for(strikes.wait_for_strikes_loaded(), timeout=5.0)

        assert strikes.is_stricken({"customer_id": "blocked"})
