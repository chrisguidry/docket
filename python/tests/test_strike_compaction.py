"""Writers compact the replicated strike list without losing newer changes."""

import asyncio

import cloudpickle
import pytest
from redis.exceptions import ResponseError

from docket import Docket
from docket.strikelist import Operator, Strike

from tests.conftest import wait_until


async def repeat(docket: Docket, count: int) -> bytes:
    """Seed ordinary changes like a writer that predates compaction."""
    message = Strike("charge", None, Operator.EQUAL, None).as_message()
    async with docket.redis() as redis:
        async with redis.pipeline() as pipe:
            for _ in range(count):
                pipe.xadd(docket.strike_list.strike_key, message)
            return (await pipe.execute())[-1]


async def test_compaction_replays_a_long_history_and_keeps_parameter_rules(
    docket: Docket,
):
    await repeat(docket, 213)
    await docket.strike(None, "customer", "==", 7)
    await docket.restore("charge")
    async with docket.redis() as redis:
        entries = await redis.xrange(docket.strike_list.strike_key)
    assert [fields[b"direction"] for _, fields in entries] == [b"snapshot", b"restore"]
    async with Docket(docket.name, docket.url) as reader:
        await asyncio.wait_for(reader.wait_for_strikes_loaded(), 5)
        assert reader.strike_list.is_stricken({"customer": 7})
        assert not reader.strike_list.task_strikes


async def test_reader_can_resume_after_last_strike_is_restored(docket: Docket):
    cursor = await repeat(docket, 99)
    await wait_until(lambda: "charge" in docket.strike_list.task_strikes)
    await docket.restore("charge")
    async with docket.redis() as redis:
        entries = await redis.xrange(docket.strike_list.strike_key)
    assert len(entries) == 1
    last, fields = entries[0]
    assert tuple(map(int, last.split(b"-"))) > tuple(map(int, cursor.split(b"-")))
    assert fields == {b"direction": b"snapshot", b"count": b"0"}


async def test_snapshot_does_not_count_as_a_change(docket: Docket):
    await repeat(docket, 99)
    await docket.strike(None, "customer", "==", 7)
    await repeat(docket, 98)
    await docket.restore("charge")
    async with docket.redis() as redis:
        assert await redis.xlen(docket.strike_list.strike_key) == 100
    await docket.restore(None, "customer", "==", 7)
    async with docket.redis() as redis:
        entries = await redis.xrange(docket.strike_list.strike_key)
    assert [fields[b"count"] for _, fields in entries] == [b"0"]


@pytest.mark.parametrize("direction", ["future-operation", "snapshot", "strike"])
async def test_unreadable_entries_prevent_destructive_compaction(
    docket: Docket, direction: str
):
    key = docket.strike_list.strike_key
    async with docket.redis() as redis:
        first = await redis.xadd(key, {"direction": direction})
    await repeat(docket, 98)
    await docket.restore("charge")
    async with docket.redis() as redis:
        entries = await redis.xrange(key)
    assert entries[0][0] == first
    assert entries[-1][1][b"direction"] == b"restore"


async def test_a_late_snapshot_cannot_overwrite_a_newer_restore(docket: Docket):
    last = await repeat(docket, 100)
    strikes = docket.strike_list
    async with docket.redis() as redis:
        restore = await redis.xadd(
            strikes.strike_key,
            {
                "direction": "restore",
                "function": "charge",
                "operator": "==",
                "value": cloudpickle.dumps(None),
            },
        )
        await strikes._compact(redis, last)
        entries = await redis.xrange(strikes.strike_key)
    assert entries[-1][0] == restore
    assert len(entries) == 101


async def test_a_slow_writer_does_nothing_after_another_compacts(docket: Docket):
    last = await repeat(docket, 100)
    await docket.restore("charge")
    strikes = docket.strike_list
    async with docket.redis() as redis:
        await strikes._compact(redis, last)
        entries = await redis.xrange(strikes.strike_key)
    assert [fields[b"count"] for _, fields in entries] == [b"0"]


async def test_snapshot_failure_without_a_newer_entry_surfaces_the_error(
    docket: Docket,
):
    last = await repeat(docket, 100)
    strikes = docket.strike_list
    # Redis remembers the highest ID even when that entry has been deleted.
    deleted = await repeat(docket, 1)
    async with docket.redis() as redis:
        await redis.xdel(strikes.strike_key, deleted)
        with pytest.raises(ResponseError):
            await strikes._compact(redis, last)
        assert await redis.xlen(strikes.strike_key) == 100
