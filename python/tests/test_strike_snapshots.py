"""A snapshot replaces every previous strike in one stream entry."""

import asyncio

import cloudpickle
import pytest
from docket import Disposition, Docket
from docket._redis import EncodableT, KeyT

from tests.conftest import wait_until


async def charge(customer: int) -> None:
    pass  # pragma: no cover


async def test_restoring_a_condition_leaves_the_whole_task_struck(docket: Docket):
    await docket.strike(charge)
    await docket.strike(charge, "customer", "==", 7)
    assert (await docket.add(charge)(8)).disposition == Disposition.STRUCK
    await docket.restore(charge, "customer", "==", 7)
    assert (await docket.add(charge)(7)).disposition == Disposition.STRUCK


async def snapshot(docket: Docket, count: int, **fields: bytes) -> None:
    message: dict[KeyT, EncodableT] = {
        "direction": "snapshot",
        "count": str(count),
        **fields,
    }
    async with docket.redis() as redis:
        await redis.xadd(docket.strike_list.strike_key, message)


@pytest.fixture
def rules() -> dict[str, bytes]:
    return {
        "0:function": b"charge",
        "0:operator": b"==",
        "0:value": cloudpickle.dumps(None),
        "1:parameter": b"region",
        "1:operator": b"==",
        "1:value": cloudpickle.dumps("west"),
    }


async def test_an_open_reader_replaces_old_rules_and_can_clear_them(
    docket: Docket, rules: dict[str, bytes]
):
    await docket.strike(None, "region", "==", "east")
    await snapshot(docket, 2, **rules)
    strikes = docket.strike_list
    await wait_until(lambda: strikes.is_stricken({"region": "west"}))
    assert not strikes.is_stricken({"region": "east"})
    assert (await docket.add(charge)(8)).disposition == Disposition.STRUCK

    await snapshot(docket, 0)
    await wait_until(lambda: not strikes.is_stricken({"region": "west"}))
    assert (await docket.add(charge)(8)).disposition == Disposition.SCHEDULED


async def test_a_new_reader_applies_only_changes_after_the_snapshot(
    docket: Docket, rules: dict[str, bytes]
):
    await docket.strike(None, "region", "==", "east")
    await snapshot(docket, 2, **rules)
    await docket.restore(charge)
    async with Docket(docket.name, docket.url) as reader:
        await asyncio.wait_for(reader.wait_for_strikes_loaded(), 5)
        assert not reader.strike_list.is_stricken({"region": "east"})
        assert reader.strike_list.is_stricken({"region": "west"})
        assert (await reader.add(charge)(8)).disposition == Disposition.SCHEDULED


@pytest.mark.parametrize("count", [2, 3])
async def test_a_partial_snapshot_leaves_the_previous_rules_in_force(
    docket: Docket, rules: dict[str, bytes], count: int
):
    await docket.strike(None, "region", "==", "east")
    del rules["1:parameter"]
    await snapshot(docket, count, **rules)
    await docket.strike(None, "region", "==", "south")
    async with Docket(docket.name, docket.url) as reader:
        await asyncio.wait_for(reader.wait_for_strikes_loaded(), 5)
        assert reader.strike_list.is_stricken({"region": "east"})
        assert not reader.strike_list.is_stricken({"region": "west"})
        assert reader.strike_list.is_stricken({"region": "south"})


async def test_restoring_a_whole_task_keeps_its_parameter_rules(docket: Docket):
    await docket.strike(charge)
    await docket.strike(charge, "customer", "==", 7)
    await docket.restore(charge)
    assert (await docket.add(charge)(7)).disposition == Disposition.STRUCK
    assert (await docket.add(charge)(8)).disposition == Disposition.SCHEDULED


async def test_a_strike_without_a_target_changes_nothing(docket: Docket):
    await docket.strike(None)
    assert (await docket.add(charge)(7)).disposition == Disposition.SCHEDULED
