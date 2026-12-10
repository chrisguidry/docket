"""Regression tests for dependencies on positional-only task parameters."""

from __future__ import annotations

from datetime import timedelta
from functools import wraps
from typing import Annotated, Any, Awaitable, Callable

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


async def test_positional_only_default_with_same_named_payload(
    docket: Docket, worker: Worker
):
    calls = 0

    def get_db() -> str:
        nonlocal calls
        calls += 1
        return "db"

    async def task(
        db: str = Depends(get_db), /, *args: int, **payload: Any
    ) -> tuple[str, tuple[int, ...], dict[str, Any]]:
        return db, args, payload

    automatic = await docket.add(task)(db="payload", extra=1)
    explicit = await docket.add(task)("override", 2, db="payload", extra=3)
    await worker.run_until_finished()

    assert await automatic.get_result() == ("db", (), {"db": "payload", "extra": 1})
    assert await explicit.get_result() == (
        "override",
        (2,),
        {"db": "payload", "extra": 3},
    )
    assert calls == 1


async def test_positional_only_required_annotation_with_same_named_payload(
    docket: Docket, worker: Worker
):
    async def task(db: DB, /, **payload: Any) -> tuple[str, dict[str, Any]]:
        return db, payload

    docket.register(task)
    execution = await docket.add("task")(db="payload")
    await worker.run_until_finished()

    assert await execution.get_result() == ("db", {"db": "payload"})


async def test_positional_only_payload_order_and_runtime(
    docket: Docket, worker: Worker
):
    async def task(
        prefix: str = "prefix",
        db: DB = Provided,
        /,
        *,
        label: str = "label",
        timeout: Timeout = Timeout(timedelta(seconds=5)),
        **payload: Any,
    ) -> tuple[str, str, str, list[tuple[str, Any]]]:
        return prefix, db, label, list(payload.items())

    execution = await docket.add(task)(first=1, db="payload", label="custom", last=2)
    assert execution.bind_arguments().arguments == {
        "label": "custom",
        "payload": {"first": 1, "db": "payload", "last": 2},
    }
    await worker.run_until_finished()
    assert await execution.get_result() == (
        "prefix",
        "db",
        "custom",
        [("first", 1), ("db", "payload"), ("last", 2)],
    )


async def test_positional_only_keyword_without_variadic_keywords_is_invalid(
    docket: Docket, worker: Worker
):
    async def task(db: DB = Provided, /) -> str:
        return db

    docket.register(task)
    execution = await docket.add("task")(db="payload")
    valid = await docket.add("task")("explicit")
    with pytest.raises(TypeError):
        execution.bind_arguments()
    await worker.run_until_finished()
    with pytest.raises(TypeError):
        await execution.get_result()
    assert await valid.get_result() == "explicit"


async def test_a_positional_only_keyword_after_an_omitted_default_is_invalid(
    docket: Docket, worker: Worker
):
    """bind_partial accepts this call on some Python versions, and a strike
    would then match on an argument that the task never receives."""

    async def task(prefix: str = "prefix", db: DB = Provided, /) -> str:
        return db  # pragma: no cover

    docket.register(task)
    execution = await docket.add("task")(db="payload")
    with pytest.raises(TypeError, match="positional-only"):
        execution.bind_arguments()
    await worker.run_until_finished()
    with pytest.raises(TypeError, match="positional-only"):
        await execution.get_result()


def supplying_a_session(
    function: Callable[..., Awaitable[Any]],
) -> Callable[..., Awaitable[Any]]:
    """A decorator that reads one of the caller's keywords and adds its own."""

    @wraps(function)
    async def wrapper(*args: Any, **kwargs: Any) -> Any:
        return await function(*args, session=f"for {kwargs['customer']}", **kwargs)

    return wrapper


async def test_a_decorator_sees_the_callers_keywords_and_supplies_its_own(
    docket: Docket, worker: Worker
):
    """Only positional-only arguments move, so a decorator gets the keywords the
    caller passed and no defaults that the caller left out."""

    @supplying_a_session
    async def injected(
        db: DB = Provided, /, customer: int = 0, *, session: str = "none"
    ) -> tuple[str, int, str]:
        return db, customer, session

    @supplying_a_session
    async def ordinary(
        customer: int = 0, *, db: DB = Provided, session: str
    ) -> tuple[str, int, str]:
        return db, customer, session

    with_injection = await docket.add(injected)(customer=5)
    without_injection = await docket.add(ordinary)(customer=6)
    await worker.run_until_finished()

    assert await with_injection.get_result() == ("db", 5, "for 5")
    assert await without_injection.get_result() == ("db", 6, "for 6")
