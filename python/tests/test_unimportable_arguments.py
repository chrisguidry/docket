"""A task whose arguments hold a class this worker cannot import is left
pending for a worker that can, as during a deploy that adds the class.  So is
one whose class imports a module this worker cannot import while it
unpickles, as a lazy import in ``__setstate__`` does.

The worker that cannot import it keeps running, and the task returns on the
redelivery sweep, so it waits one redelivery timeout between attempts.
"""

from __future__ import annotations

import asyncio
import importlib
import logging
import sys
from collections.abc import Callable, Iterator
from datetime import timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from docket import Docket, Worker
from docket.execution import Execution, ExecutionState

from tests.conftest import wait_until

MODULE = "docket_test_argument_classes"
DEPENDENCY = "docket_test_argument_dependency"
BREAK = "DOCKET_TEST_BREAK_ARGUMENT_MODULE"
THING = f"""\
import os

if os.environ.get("{BREAK}"):
    raise AttributeError("raised by the module's top-level code")


class Thing:
    def __init__(self, n):
        self.n = n

    def __setstate__(self, state):
        from {DEPENDENCY} import VALUE

        self.__dict__.update(state)
"""


@pytest.fixture
def module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[ModuleType]:
    """A module, importable from a file, that defines the class `Thing`,
    which imports a name from a second module as it unpickles.  Its import
    raises AttributeError while the environment sets `BREAK`."""
    (tmp_path / f"{MODULE}.py").write_text(THING)
    (tmp_path / f"{DEPENDENCY}.py").write_text("VALUE = 1\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    yield importlib.import_module(MODULE)
    sys.modules.pop(MODULE, None)
    sys.modules.pop(DEPENDENCY, None)


def hide_the_module(patch: pytest.MonkeyPatch, module: ModuleType) -> None:
    patch.setitem(sys.modules, MODULE, None)


def hide_the_class(patch: pytest.MonkeyPatch, module: ModuleType) -> None:
    patch.delattr(module, "Thing")


def break_the_module(patch: pytest.MonkeyPatch, module: ModuleType) -> None:
    """Importing the module again raises AttributeError."""
    patch.delitem(sys.modules, MODULE)
    patch.setenv(BREAK, "1")


def hide_the_dependency(patch: pytest.MonkeyPatch, module: ModuleType) -> None:
    """``__setstate__`` raises ModuleNotFoundError."""
    patch.setitem(sys.modules, DEPENDENCY, None)


def hide_the_dependencys_name(patch: pytest.MonkeyPatch, module: ModuleType) -> None:
    """``__setstate__`` raises ImportError."""
    patch.delattr(importlib.import_module(DEPENDENCY), "VALUE")


Hide = Callable[[pytest.MonkeyPatch, ModuleType], None]


@pytest.fixture(
    params=[
        hide_the_module,
        break_the_module,
        hide_the_class,
        hide_the_dependency,
        hide_the_dependencys_name,
    ]
)
def hide(request: pytest.FixtureRequest) -> Hide:
    return request.param


@pytest.fixture
def received() -> list[Any]:
    return []


@pytest.fixture
async def sent(docket: Docket, module: ModuleType, received: list[Any]) -> Execution:
    async def receive(thing: Any) -> None:
        received.append(thing.n)

    docket.register(receive)
    return await docket.add(receive, key="thing")(module.Thing(1))


def warnings_about(caplog: pytest.LogCaptureFixture) -> int:
    return sum(
        1
        for record in caplog.records
        if record.levelno == logging.WARNING and "cannot import" in record.getMessage()
    )


async def run_without_the_class(
    docket: Docket,
    module: ModuleType,
    hide: Hide,
    caplog: pytest.LogCaptureFixture,
) -> bool:
    """Runs a worker that cannot import the class until it has handled the
    task's message once, and a little longer, and returns whether the worker
    was still running at the end."""
    async with Worker(
        docket, minimum_check_interval=timedelta(milliseconds=5)
    ) as worker:
        with pytest.MonkeyPatch.context() as patch, caplog.at_level(logging.WARNING):
            hide(patch, module)
            run = asyncio.create_task(worker.run_forever())

            async def handled() -> bool:
                if run.done() or warnings_about(caplog) > 0:
                    return True
                async with docket.redis() as redis:
                    return await redis.xlen(docket.stream_key) == 0

            await wait_until(handled)
            await asyncio.sleep(0.2)
            running = not run.done()
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)
    return running


async def pending_count(docket: Docket) -> int:
    async with docket.redis() as redis:
        pending = await redis.xpending(docket.stream_key, docket.worker_group_name)
    return pending["pending"]


async def test_the_worker_keeps_running(
    docket: Docket,
    module: ModuleType,
    hide: Hide,
    sent: Execution,
    caplog: pytest.LogCaptureFixture,
):
    assert await run_without_the_class(docket, module, hide, caplog)


async def test_the_task_stays_queued_and_pending(
    docket: Docket,
    module: ModuleType,
    hide: Hide,
    sent: Execution,
    caplog: pytest.LogCaptureFixture,
):
    await run_without_the_class(docket, module, hide, caplog)

    await sent.sync()
    assert sent.state == ExecutionState.QUEUED
    assert await pending_count(docket) == 1


async def test_the_task_is_logged_once_per_delivery(
    docket: Docket,
    module: ModuleType,
    hide: Hide,
    sent: Execution,
    caplog: pytest.LogCaptureFixture,
):
    await run_without_the_class(docket, module, hide, caplog)

    assert warnings_about(caplog) == 1
    assert "receive" in caplog.text
    assert "thing" in caplog.text


async def test_a_worker_that_can_import_the_class_runs_the_task(
    docket: Docket,
    module: ModuleType,
    hide: Hide,
    sent: Execution,
    caplog: pytest.LogCaptureFixture,
    received: list[Any],
):
    await run_without_the_class(docket, module, hide, caplog)

    async with Worker(
        docket,
        minimum_check_interval=timedelta(milliseconds=5),
        redelivery_timeout=timedelta(milliseconds=100),
    ) as worker:
        await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    await sent.sync()
    assert sent.state == ExecutionState.COMPLETED
    assert received == [1]


@pytest.mark.parametrize("hide_it", [hide_the_module, break_the_module])
async def test_a_module_argument_this_worker_cannot_import_stays_pending(
    docket: Docket,
    module: ModuleType,
    caplog: pytest.LogCaptureFixture,
    hide_it: Hide,
):
    """cloudpickle sends a module as a call that imports it by name, so the
    failed import happens outside the lookup of a class."""

    async def receive(thing: Any) -> None:
        pass  # pragma: no cover

    docket.register(receive)
    sent = await docket.add(receive, key="thing")(module)

    await run_without_the_class(docket, module, hide_it, caplog)

    await sent.sync()
    assert sent.state == ExecutionState.QUEUED
    assert await pending_count(docket) == 1
    assert warnings_about(caplog) == 1
