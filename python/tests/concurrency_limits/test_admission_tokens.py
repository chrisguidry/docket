"""Each admission sends a token made for that call alone, so a repeat of the
admission script is told apart from a distinct delivery of the same key."""

from __future__ import annotations

import importlib
import time
from collections.abc import Awaitable, Callable
from typing import Protocol

import pytest
from docket import Docket

from tests._key_leak_checker import KeyCountChecker

concurrency = importlib.import_module("docket.dependencies._concurrency")
acquire_or_park = concurrency._acquire_or_park
release_and_wake = concurrency._release_and_wake

NOW = time.time()
TIMEOUT = 300.0
SAFEGUARD = "__safeguard__:k"
SAFEGUARD_MESSAGE = [
    *(b"key", SAFEGUARD.encode()),
    *(b"function", b"_safeguard_wake"),
    *(b"args", b"[]"),
    *(b"kwargs", b"{}"),
    *(b"generation", b"0"),
]


class Admit(Protocol):
    def __call__(
        self,
        *,
        token: str,
        generation: int = 1,
        message_id: bytes = b"0-1",
        is_redelivery: bool = False,
    ) -> Awaitable[int]: ...


@pytest.fixture
def slots(docket: Docket) -> str:
    return f"{docket.prefix}:concurrency:limited"


@pytest.fixture
async def admit(docket: Docket, slots: str, key_leak_checker: KeyCountChecker) -> Admit:
    """Sends the admission script for a delivery of task `k` under a limit of
    one, at the same instant every time.  The task's record holds generation
    1, as a scheduled task's record holds the generation its message carries.
    The record, the parked waiter, the waiter indexes, and the safeguard a
    park schedules stay behind with no expiry, as for a task that has not
    run, so those keys alone are exempt from the leak check."""
    for key in (
        f"{docket.prefix}:runs:k",
        f"{slots}:waiters",
        docket.waiter_index_key,
        docket.parked_total_key,
        docket.queue_key,
        docket.parked_task_key(SAFEGUARD),
        docket.runs_key(SAFEGUARD),
    ):
        key_leak_checker.add_exemption(key)
    async with docket.redis() as redis:
        await redis.hset(f"{docket.prefix}:runs:k", "generation", "1")

    async def send(
        *,
        token: str,
        generation: int = 1,
        message_id: bytes = b"0-1",
        is_redelivery: bool = False,
    ) -> int:
        async with docket.redis() as redis:
            return await acquire_or_park(
                redis,
                slots_key=slots,
                waiters_stream=f"{slots}:waiters",
                stream_key=docket.stream_key,
                runs_key=f"{docket.prefix}:runs:k",
                waiter_index=docket.waiter_index_key,
                parked_total=docket.parked_total_key,
                queue_key=docket.queue_key,
                safeguard_parked_key=docket.parked_task_key(SAFEGUARD),
                safeguard_runs_key=docket.runs_key(SAFEGUARD),
                max_concurrent=1,
                task_key="k",
                current_time=NOW,
                is_redelivery=is_redelivery,
                stale_threshold=NOW - TIMEOUT,
                key_ttl=60,
                message_id=message_id,
                worker_group_name=docket.worker_group_name,
                state_channel=f"{docket.prefix}:state:k",
                state_payload="{}",
                token=token,
                safeguard_when=NOW + TIMEOUT,
                safeguard_state_channel=f"{docket.prefix}:state:{SAFEGUARD}",
                safeguard_state_payload="{}",
                safeguard_length=len(SAFEGUARD_MESSAGE),
                fields=[
                    *SAFEGUARD_MESSAGE,
                    *(b"key", b"k"),
                    *(b"function", b"limited"),
                    *(b"args", b"[]"),
                    *(b"kwargs", b"{}"),
                    *(b"generation", str(generation).encode()),
                ],
            )

    return send


async def test_another_delivery_at_the_same_instant_parks(admit: Admit):
    """Only the token tells a repeat from a distinct delivery, so a delivery
    of the same key that arrives in the same instant still parks."""
    first = await admit(token="first")
    second = await admit(token="second", message_id=b"0-2")

    assert (first, second) == (1, 2)


@pytest.fixture
def release(docket: Docket, slots: str) -> Callable[[], Awaitable[None]]:
    async def release_k() -> None:
        async with docket.redis() as redis:
            await release_and_wake(
                redis,
                slots_key=slots,
                waiters_stream=f"{slots}:waiters",
                stream_key=docket.stream_key,
                queue_key=docket.queue_key,
                waiter_index=docket.waiter_index_key,
                parked_total=docket.parked_total_key,
                task_key="k",
                max_concurrent=1,
                stale_threshold=NOW - TIMEOUT,
                runs_prefix=f"{docket.prefix}:runs:",
                state_prefix=f"{docket.prefix}:state:",
                parked_prefix=f"{docket.prefix}:",
            )

    return release_k


async def test_a_repeat_of_an_acquire_that_a_replace_superseded_runs_once(
    docket: Docket,
    slots: str,
    admit: Admit,
    release: Callable[[], Awaitable[None]],
):
    """The first send took the slot, and a replace put a newer delivery in
    place, which parks behind that slot.  The repeat runs, as the first send
    would have, and its release wakes the replacement."""
    first = await admit(token="first")
    async with docket.redis() as redis:
        await redis.hset(f"{docket.prefix}:runs:k", "generation", "2")
    replacement = await admit(token="replacement", generation=2, message_id=b"0-2")
    repeat = await admit(token="first")
    await release()

    assert (first, replacement, repeat) == (1, 2, 1)
    async with docket.redis() as redis:
        assert await redis.zcard(slots) == 0
        assert await redis.xlen(f"{slots}:waiters") == 0
        woken = await redis.xrange(docket.stream_key)
        current = await redis.hget(f"{docket.prefix}:runs:k", "generation")
    # The woken replacement is the task's only message, and carries the
    # generation its claim checks against.
    assert [fields[b"generation"] for _, fields in woken] == [current]


async def test_a_repeat_of_a_takeover_of_its_own_stale_slot_is_admitted(
    docket: Docket, slots: str, admit: Admit
):
    async with docket.redis() as redis:
        await redis.zadd(slots, {"k": NOW - 2 * TIMEOUT})

    first = await admit(token="first", is_redelivery=True)
    repeat = await admit(token="first", is_redelivery=True)

    assert (first, repeat) == (1, 1)
