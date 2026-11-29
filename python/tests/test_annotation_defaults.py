import inspect
from typing import Annotated

import pytest

from docket import Docket, Logged, Worker


DEFAULTS: list[object] = [[], ["a"], {}, {"a": 1}, (), ("a",)]


@pytest.mark.parametrize("default", DEFAULTS)
@pytest.mark.parametrize("metadata", [Logged, Logged(length_only=True)])
async def test_annotation_lookup_with_container_defaults(
    default: object, metadata: type[Logged] | Logged
):
    async def task(items: Annotated[object, metadata] = default) -> object:
        return items

    signature = inspect.signature(task)
    first = Logged.annotated_parameters(signature)
    second = Logged.annotated_parameters(signature)

    assert first.keys() == second.keys() == {"items"}
    assert first["items"].length_only == second["items"].length_only
    assert first["items"].length_only == isinstance(metadata, Logged)
    assert first["items"].format(default) == second["items"].format(default)
    assert await task() == default
    if isinstance(default, tuple):
        assert first is second


@pytest.mark.parametrize("default", DEFAULTS)
async def test_worker_runs_container_default_and_following_task(
    docket: Docket, worker: Worker, default: object
):
    ran: list[object] = []

    async def before():
        ran.append("before")

    async def task(items: Annotated[object, Logged(length_only=True)] = default):
        ran.append(items)

    async def after():
        ran.append("after")

    worker.concurrency = 1
    await docket.add(before)()
    await docket.add(task)()
    await docket.add(after)()
    await worker.run_until_finished()

    assert ran == ["before", default, "after"]
