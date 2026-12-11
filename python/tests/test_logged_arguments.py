"""Which arguments a log line shows when a task takes *args or **kwargs."""

import asyncio
import logging
from typing import Annotated, Any

import pytest

from docket import Docket, Logged, Worker
from docket.execution import TaskFunction


async def positional_only(a: Annotated[str, Logged()], /, **kwargs: Any): ...


async def marked_args(*args: Annotated[str, Logged()], **kwargs: Any): ...


async def marked_kwargs(*args: str, **kwargs: Annotated[str, Logged()]): ...


@pytest.mark.parametrize(
    "task, keyword, expected",
    [
        (positional_only, "a", "positional_only('1', a=...)"),
        (marked_args, "args", "marked_args('1', args=...)"),
        (marked_kwargs, "kwargs", "marked_kwargs(..., kwargs=...)"),
    ],
)
async def test_a_keyword_is_not_logged_for_a_parameter_that_it_does_not_bind_to(
    docket: Docket,
    worker: Worker,
    caplog: pytest.LogCaptureFixture,
    task: TaskFunction,
    keyword: str,
    expected: str,
):
    """Each keyword has the name of a Logged parameter, but goes into **kwargs"""
    await docket.add(task)("1", **{keyword: "unmarked"})

    with caplog.at_level(logging.INFO):
        await worker.run_until_finished()

    assert expected in caplog.text


async def unmarked_items(*items: str, label: Annotated[str, Logged()]): ...


async def marked_items(*items: Annotated[str, Logged()], label: str): ...


async def items_after_parameters(
    a: Annotated[str, Logged()], b: str, *items: str, label: Annotated[str, Logged()]
): ...


async def no_items(a: str, *, label: Annotated[str, Logged()]): ...  # pragma: no cover


@pytest.mark.parametrize(
    "task, args, expected",
    [
        (unmarked_items, ("1", "2"), "unmarked_items(..., ..., label='x')"),
        (unmarked_items, ("1", "2", "3"), "unmarked_items(..., ..., label='x')"),
        (marked_items, ("1", "2"), "marked_items('1', '2', label=...)"),
        (
            items_after_parameters,
            ("1", "2", "3", "4"),
            "items_after_parameters('1', ..., ..., ..., label='x')",
        ),
        (no_items, ("1", "2"), "no_items(..., ..., label='x')"),
    ],
)
async def test_a_positional_argument_is_never_logged_as_a_keyword_only_parameter(
    docket: Docket,
    worker: Worker,
    caplog: pytest.LogCaptureFixture,
    task: TaskFunction,
    args: tuple[str, ...],
    expected: str,
):
    """From *items onward, every positional argument belongs to *items.  A task
    without one refuses the extra argument, and its log line still hides it."""
    await docket.add(task)(*args, label="x")

    with caplog.at_level(logging.INFO):
        await worker.run_until_finished()

    assert expected in caplog.text


class UnprintableArgument:
    def __repr__(self) -> str:
        raise RuntimeError("no repr for you")


ran_with: list[UnprintableArgument] = []


async def takes_an_unprintable(argument: Annotated[UnprintableArgument, Logged()]):
    ran_with.append(argument)


async def test_a_logged_argument_whose_repr_raises_still_runs(
    docket: Docket, worker: Worker, caplog: pytest.LogCaptureFixture
):
    """The worker formats the arguments for its own log line, so an argument
    whose ``__repr__`` raises must not stop the task from running."""
    ran_with.clear()
    await docket.add(takes_an_unprintable)(UnprintableArgument())

    with caplog.at_level(logging.INFO):
        await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    assert len(ran_with) == 1
    assert (
        "takes_an_unprintable(<tests.test_logged_arguments.UnprintableArgument object at 0x"
        in caplog.text
    )
