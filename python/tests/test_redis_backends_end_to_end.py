"""A docket on a backend from the docket.backends entry points, end to end.

The backend forwards to the test Redis, so this needs a real Redis server."""

from importlib.metadata import EntryPoint, EntryPoints
from typing import Any, Callable

import pytest
from redis.asyncio import ConnectionPool

from docket import Docket, Worker, _redis_backends
from tests._container import PROVIDER_ENABLED, ACLCredentials
from tests.conftest import skip_cluster, skip_memory

pytestmark = [skip_memory, skip_cluster]

target_url = ""


def forwarding_pool(url: str, **kwargs: Any) -> ConnectionPool:
    """A backend for forwarded:// URLs that serves them from the test Redis."""
    assert url == "forwarded://"
    return ConnectionPool.from_url(target_url, **kwargs)


async def test_tasks_run_on_a_backend_from_an_entry_point(
    redis_url: str,
    acl_credentials: ACLCredentials,
    make_docket_name: Callable[[], str],
    monkeypatch: pytest.MonkeyPatch,
):
    # The provider legs' redis_url has no credentials, and docket gives no
    # streaming provider to a backend from another package, so this backend
    # takes the credentials in its URL.
    userinfo = (
        f"{acl_credentials.username}:{acl_credentials.password}@"
        if PROVIDER_ENABLED
        else ""
    )
    target = redis_url.replace("://", f"://{userinfo}", 1)
    monkeypatch.setitem(globals(), "target_url", target)
    found = EntryPoints(
        [
            EntryPoint(
                name="forwarded",
                value=f"{__name__}:forwarding_pool",
                group=_redis_backends.ENTRY_POINT_GROUP,
            )
        ]
    )

    def entry_points(*, group: str, name: str) -> EntryPoints:
        return found.select(group=group, name=name)

    monkeypatch.setattr(_redis_backends, "entry_points", entry_points)

    ran: list[str] = []

    async def remember(value: str) -> None:
        ran.append(value)

    async with Docket(name=make_docket_name(), url="forwarded://") as docket:
        docket.register(remember)
        await docket.add(remember)("hello")
        async with Worker(docket) as worker:
            await worker.run_until_finished()

    assert ran == ["hello"]
