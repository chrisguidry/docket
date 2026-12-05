"""Regression tests for dependencies on positional-only task parameters."""

from __future__ import annotations

from datetime import timedelta
from typing import Annotated, Any

import pytest

from docket import Depends, Docket, Provided, Timeout, Worker


def get_database() -> str:
    return "db"


DB = Annotated[str, Depends(get_database)]


async def test_positional_only_default(docket: Docket, worker: Worker):
    calls = 0

    def get_db() -> str:
        nonlocal calls
        calls += 1
        return "db"

    async def task(customer: int, db: str = Depends(get_db), /) -> tuple[int, str]:
        return customer, db

    automatic = await docket.add(task)(5)
    explicit = await docket.add(task)(6, "override")
    await worker.run_until_finished()

    assert await automatic.get_result() == (5, "db")
    assert await explicit.get_result() == (6, "override")
    assert calls == 1


async def test_positional_only_annotated(docket: Docket, worker: Worker):
    async def task(db: DB, /) -> str:
        return db

    docket.register(task)
    execution = await docket.add("task")()
    await worker.run_until_finished()
    assert await execution.get_result() == "db"


async def test_positional_only_default_gap_and_runtime(docket: Docket, worker: Worker):
    async def task(
        prefix: str = "prefix",
        db: DB = Provided,
        /,
        *,
        label: str = "label",
        timeout: Timeout = Timeout(timedelta(seconds=5)),
    ) -> tuple[str, str, str]:
        return prefix, db, label

    execution = await docket.add(task)(label="custom")
    await worker.run_until_finished()
    assert await execution.get_result() == ("prefix", "db", "custom")


async def test_missing_required_positional_argument(docket: Docket, worker: Worker):
    def get_db() -> str:
        return "db"

    async def task(customer: int, db: str = Depends(get_db), /) -> str:
        return db

    docket.register(task)
    execution = await docket.add("task")()
    valid = await docket.add(task)(1)
    await worker.run_until_finished()
    with pytest.raises(TypeError, match="missing a required argument"):
        await execution.get_result()
    assert await valid.get_result() == "db"


async def test_positional_only_explicit_and_variadic_arguments(
    docket: Docket, worker: Worker
):
    def get_db() -> str:
        return "db"

    async def task(
        db: str = Depends(get_db), /, *args: int, **kwargs: Any
    ) -> tuple[str, tuple[int, ...], dict[str, Any]]:
        return db, args, kwargs

    execution = await docket.add(task)("override", 1, 2, label="custom")
    automatic = await docket.add(task)(label="automatic")
    await worker.run_until_finished()
    assert await execution.get_result() == ("override", (1, 2), {"label": "custom"})
    assert await automatic.get_result() == ("db", (), {"label": "automatic"})
