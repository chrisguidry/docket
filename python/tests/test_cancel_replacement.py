"""Cancellation still reaches a replacement after the previous run exits."""

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta

import pytest
from docket import Docket, Execution, Perpetual, Worker
from docket.dependencies import TaskOutcome


@pytest.mark.parametrize("perpetual", [False, True], ids=["replace", "perpetual"])
async def test_cancel_reaches_new_run_after_old_run_exits(
    docket: Docket,
    monkeypatch: pytest.MonkeyPatch,
    perpetual: bool,
    now: Callable[[], datetime],
) -> None:
    first_started = asyncio.Event()
    second_started = asyncio.Event()
    finish_first = asyncio.Event()
    finish_second = asyncio.Event()
    second_cancelled = asyncio.Event()
    marker_started = asyncio.Event()
    key = "replaced-task"

    async def run_replacement() -> None:
        second_started.set()
        try:
            await finish_second.wait()
        except asyncio.CancelledError:
            second_cancelled.set()
            raise

    async def replaceable(replacement: bool) -> None:
        if replacement:
            await run_replacement()
        else:
            first_started.set()
            await finish_first.wait()

    schedule = Perpetual()

    async def periodic(_schedule: Perpetual = schedule) -> None:
        if first_started.is_set():
            await run_replacement()
        else:
            first_started.set()

    async def marker() -> None:
        marker_started.set()

    if perpetual:
        original_completion = Perpetual.on_complete

        async def complete(
            declaration: Perpetual, execution: Execution, outcome: TaskOutcome
        ) -> bool:
            handled = await original_completion(declaration, execution, outcome)
            if execution.key == key:
                # Rescheduling is complete, but hold the older runner in its
                # slot until the worker has installed the successor's handle.
                await asyncio.wait_for(second_started.wait(), timeout=5)
            return handled

        monkeypatch.setattr(Perpetual, "on_complete", complete)
        await docket.add(periodic, key=key)()
    else:
        await docket.add(replaceable, key=key)(False)

    async with Worker(
        docket,
        concurrency=2,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
    ) as worker:
        running = asyncio.create_task(worker.run_forever())
        try:
            await asyncio.wait_for(first_started.wait(), timeout=5)
            if not perpetual:
                await docket.replace(replaceable, now(), key)(True)
            await asyncio.wait_for(second_started.wait(), timeout=5)
            # Both slots were occupied; the marker proves the old slot
            # was processed before we cancel the still-blocked replacement.
            await docket.add(marker)()
            finish_first.set()
            await asyncio.wait_for(marker_started.wait(), timeout=5)

            await docket.cancel(key)
            await asyncio.wait_for(second_cancelled.wait(), timeout=2)
        finally:
            finish_first.set()
            running.cancel()
            finish_second.set()
            await asyncio.gather(running, return_exceptions=True)
