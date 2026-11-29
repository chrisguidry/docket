import gc
import types
import weakref
from typing import Annotated, Any

import pytest

from docket import Docket, Logged, Worker
from docket.execution import get_signature


DEFAULTS: list[object] = [[], ["a"], {}, {"a": 1}, (), ("a",)]


@pytest.mark.parametrize("default", DEFAULTS)
@pytest.mark.parametrize("metadata", [Logged, Logged(length_only=True)])
async def test_annotation_lookup_with_container_defaults(
    default: object, metadata: type[Logged] | Logged
):
    async def task(
        items: Annotated[object, metadata] = default,
    ) -> None: ...  # pragma: no cover

    logged = Logged.annotated_parameters(get_signature(task))

    assert logged.keys() == {"items"}
    assert logged["items"].length_only == isinstance(metadata, Logged)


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


PLUGIN = """
from typing import Annotated

from docket import Logged


def describe(name: str) -> str: ...


async def task(name: Annotated[str, Logged], formatter=describe) -> None: ...
"""


def _load_and_drop_plugin() -> weakref.ref[Any]:
    module = types.ModuleType("plugin")
    exec(compile(PLUGIN, "plugin.py", "exec", dont_inherit=True), module.__dict__)
    assert Logged.annotated_parameters(get_signature(module.task)).keys() == {"name"}
    return weakref.ref(module.task)


def test_a_dropped_task_module_is_collected():
    """A task's signature leads back to its module through a default's
    ``__globals__``, so nothing that holds the signature may outlive the task."""
    task = _load_and_drop_plugin()
    gc.collect()

    assert task() is None
