"""Deliveries that a newer generation of their task superseded between the
worker's claim and the concurrency check."""

from __future__ import annotations

import asyncio
import importlib
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from docket import ConcurrencyLimit, Docket, Worker

concurrency = importlib.import_module("docket.dependencies._concurrency")
acquire_or_park = getattr(concurrency, "_acquire_or_park")


async def test_a_delivery_replaced_before_its_concurrency_check_does_not_run(
    docket: Docket, worker: Worker, monkeypatch: pytest.MonkeyPatch
):
    """The superseded delivery never runs and leaves the stream at once,
    without waiting for a redelivery, and the replacement runs once."""
    ran: list[str] = []

    async def limited(text: str, limit: ConcurrencyLimit = ConcurrencyLimit(1)):
        ran.append(text)

    async def replaced_first(redis: Any, **kwargs: Any) -> Any:
        monkeypatch.setattr(concurrency, "_acquire_or_park", acquire_or_park)
        await docket.replace(limited, datetime.now(timezone.utc), "k")("new")
        return await acquire_or_park(redis, **kwargs)

    monkeypatch.setattr(concurrency, "_acquire_or_park", replaced_first)
    await docket.add(limited, key="k")("old")

    await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    assert ran == ["new"]
    assert (await docket.snapshot()).total_tasks == 0
    async with docket.redis() as redis:
        pending = await redis.xpending(docket.stream_key, docket.worker_group_name)
    assert pending["pending"] == 0


async def test_a_delivery_replaced_for_later_runs_once(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
):
    """A replace that moves the key to a later time supersedes the claimed
    delivery, which parks nothing and schedules no safeguard.  Only the
    replacement runs."""
    ran: list[str] = []

    async def limited(text: str, limit: ConcurrencyLimit = ConcurrencyLimit(1)):
        ran.append(text)

    async def replaced_first(redis: Any, **kwargs: Any) -> Any:
        monkeypatch.setattr(concurrency, "_acquire_or_park", acquire_or_park)
        later = datetime.now(timezone.utc) + timedelta(seconds=1)
        await docket.replace(limited, later, "k")("new")
        return await acquire_or_park(redis, **kwargs)

    monkeypatch.setattr(concurrency, "_acquire_or_park", replaced_first)
    await docket.add(limited, key="k")("old")

    async with Worker(
        docket,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
        redelivery_timeout=timedelta(milliseconds=500),
    ) as worker:
        await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    assert ran == ["new"]
    assert (await docket.snapshot()).total_tasks == 0


async def test_a_superseded_delivery_schedules_no_safeguard(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
):
    """A replace for later supersedes the claimed delivery before its
    concurrency check, so the script parks nothing, and a safeguard would
    have nothing to wake."""
    replies: list[int] = []
    safeguards_after: list[bool] = []

    async def limited(text: str, limit: ConcurrencyLimit = ConcurrencyLimit(1)):
        pass

    async def replaced_first(redis: Any, **kwargs: Any) -> Any:
        monkeypatch.setattr(concurrency, "_acquire_or_park", acquire_or_park)
        later = datetime.now(timezone.utc) + timedelta(milliseconds=200)
        await docket.replace(limited, later, "k")("new")
        reply = await acquire_or_park(redis, **kwargs)
        replies.append(reply)
        safeguards_after.append(
            await redis.exists(docket.runs_key("__safeguard__:k"))
            + await redis.exists(docket.parked_task_key("__safeguard__:k"))
            + (await redis.zscore(docket.queue_key, "__safeguard__:k") is not None)
            > 0
        )
        return reply

    monkeypatch.setattr(concurrency, "_acquire_or_park", replaced_first)
    await docket.add(limited, key="k")("old")

    async with Worker(
        docket,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
    ) as worker:
        await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    assert replies == [0]
    assert safeguards_after == [False]


async def test_a_delivery_without_a_generation_is_admitted(docket: Docket):
    """A message from before generations were tracked carries generation 0,
    and is admitted whatever generation the task's record holds."""
    runs_key = f"{docket.prefix}:runs:k"
    async with docket.redis() as redis:
        await redis.hset(runs_key, "generation", "5")
        acquired = await acquire_or_park(
            redis,
            slots_key=f"{docket.prefix}:concurrency:limited",
            waiters_stream=f"{docket.prefix}:concurrency:limited:waiters",
            stream_key=docket.stream_key,
            runs_key=runs_key,
            waiter_index=docket.waiter_index_key,
            parked_total=docket.parked_total_key,
            queue_key=docket.queue_key,
            safeguard_parked_key=docket.parked_task_key("__safeguard__:k"),
            safeguard_runs_key=docket.runs_key("__safeguard__:k"),
            max_concurrent=1,
            task_key="k",
            current_time=time.time(),
            is_redelivery=False,
            stale_threshold=0.0,
            key_ttl=60,
            message_id=b"0-1",
            worker_group_name=docket.worker_group_name,
            state_channel=f"{docket.prefix}:state:k",
            state_payload="{}",
            token="t",
            safeguard_when=0.0,
            safeguard_state_channel=f"{docket.prefix}:state:__safeguard__:k",
            safeguard_state_payload="{}",
            safeguard_length=0,
            fields=[b"key", b"k", b"generation", b"0"],
        )
        await redis.delete(runs_key, f"{docket.prefix}:concurrency:limited")

    assert acquired == 1
