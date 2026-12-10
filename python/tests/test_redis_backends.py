"""Backends added by installed packages through the docket.backends entry points."""

import asyncio
from importlib.metadata import EntryPoint, EntryPoints
from typing import Any

import pytest
from redis.asyncio import ConnectionPool
from redis.credentials import UsernamePasswordCredentialProvider

from docket import Docket, _redis_backends
from docket._redis import RedisConnection
from docket._redis_backends import (
    BUILT_IN_SCHEMES,
    ENTRY_POINT_GROUP,
    connection_pool_factory,
)
from tests._rotating_provider import RotatingProvider

calls: list[tuple[str, dict[str, Any]]] = []


def recording_pool(url: str, **kwargs: Any) -> ConnectionPool:
    """A backend that records how docket called it.  Its pool never connects."""
    calls.append((url, kwargs))
    return ConnectionPool.from_url("redis://localhost:1/0")


class FalseLookingFactory:
    """A backend factory whose truth value is False."""

    def __len__(self) -> int:
        return 0

    def __call__(self, url: str, **kwargs: Any) -> ConnectionPool:
        return recording_pool(url, **kwargs)


false_looking_pool = FalseLookingFactory()


def installed(*entries: tuple[str, str]) -> Any:
    """Stand-in for importlib.metadata.entry_points with these entries."""
    found = EntryPoints(
        EntryPoint(name=name, value=value, group=ENTRY_POINT_GROUP)
        for name, value in entries
    )

    def entry_points(*, group: str, name: str) -> EntryPoints:
        return found.select(group=group, name=name)

    return entry_points


@pytest.fixture(autouse=True)
def fake_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    calls.clear()
    monkeypatch.setattr(
        _redis_backends,
        "entry_points",
        installed(
            ("fake", "tests.test_redis_backends:recording_pool"),
            ("falsy", "tests.test_redis_backends:false_looking_pool"),
            ("flaky", "tests.test_redis_backends:flaky_backend"),
        ),
    )


@pytest.mark.parametrize("scheme", sorted(BUILT_IN_SCHEMES))
def test_built_in_schemes_are_never_looked_up(
    scheme: str, monkeypatch: pytest.MonkeyPatch
):
    """A package registering a built-in scheme cannot take it over."""
    monkeypatch.setattr(
        _redis_backends,
        "entry_points",
        installed((scheme, "tests.test_redis_backends:recording_pool")),
    )
    assert connection_pool_factory(scheme) is None


def test_an_installed_scheme_loads_its_entry_point():
    assert connection_pool_factory("fake") is recording_pool


def test_an_unknown_scheme_names_the_entry_point_group():
    with pytest.raises(ValueError, match="docket.backends") as raised:
        connection_pool_factory("nope")
    assert "nope://" in str(raised.value)


def test_a_scheme_two_packages_provide_is_refused(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(
        _redis_backends,
        "entry_points",
        installed(("fake", "one.backend:pool"), ("fake", "two.backend:pool")),
    )
    with pytest.raises(ValueError, match="one.backend:pool, two.backend:pool"):
        connection_pool_factory("fake")


async def test_a_connection_builds_its_pools_through_the_backend():
    """Both pools of a standalone connection come from the backend, which gets
    the whole URL and the options docket gives a redis:// pool."""
    async with RedisConnection("fake:///some/where?x=1") as connection:
        assert connection.is_connected
        assert not connection.is_memory

    assert [url for url, _ in calls] == ["fake:///some/where?x=1"] * 2
    data, pubsub = (kwargs for _, kwargs in calls)
    assert data["decode_responses"] is False
    assert "socket_timeout" in data and "socket_connect_timeout" in data
    assert "credential_provider" not in data
    assert set(pubsub) >= set(data)


async def test_a_credential_provider_reaches_the_backend():
    """A backend decides what a credential provider means for it."""
    provider = UsernamePasswordCredentialProvider("user", "password")
    async with RedisConnection("fake://", credential_provider=provider):
        pass
    assert all(kwargs["credential_provider"] is provider for _, kwargs in calls)


@pytest.mark.parametrize(
    "url, message",
    [
        ("fake://", "streaming credential provider can't be used with fake://"),
        ("redis://user:password@localhost", "not both"),
    ],
)
def test_a_streaming_credential_provider_is_refused_before_it_is_registered(
    url: str, message: str
):
    """Only docket's own pools re-authenticate a rotated connection before the
    next task can take it.  A provider keeps one refresh callback, so a refused
    Docket must leave the provider's callback alone."""
    provider = RotatingProvider("user", "password")
    with pytest.raises(ValueError, match=message):
        Docket(name="refused", url=url, credential_provider=provider)
    assert provider.registrations == 0


async def test_a_url_without_a_scheme_is_reported_before_a_streaming_provider():
    """The URL is the mistake here, so the error is about the URL."""
    connection = RedisConnection(
        "", credential_provider=RotatingProvider("user", "password")
    )
    with pytest.raises(ValueError, match="no usable scheme"):
        await connection.__aenter__()


async def test_a_factory_whose_truth_value_is_false_is_still_used():
    assert not false_looking_pool
    async with RedisConnection("falsy://"):
        pass
    assert [url for url, _ in calls] == ["falsy://", "falsy://"]


async def test_an_unknown_scheme_fails_when_connecting():
    with pytest.raises(ValueError, match="nope://"):
        async with RedisConnection("nope://somewhere"):
            pass  # pragma: no cover


@pytest.mark.parametrize("url", ["my_scheme://somewhere", "//somewhere", ""])
async def test_a_url_without_a_usable_scheme_fails_when_connecting(url: str):
    """urlparse finds no scheme in these, so there is no name to look up."""
    connection = RedisConnection(url)
    with pytest.raises(ValueError, match="no usable scheme"):
        await connection.__aenter__()


class ClosingPool(ConnectionPool):
    """A pool that records that docket closed it."""

    closed = False

    async def aclose(self) -> None:
        await super().aclose()
        self.closed = True


class FlakyBackend:
    """A backend that fails to build one pool, the ``failing_call``th."""

    def __init__(self, failing_call: int | None = None) -> None:
        self.failing_call = failing_call
        self.calls = 0
        self.pools: list[ClosingPool] = []

    def __call__(self, url: str, **kwargs: Any) -> ConnectionPool:
        self.calls += 1
        if self.calls == self.failing_call:
            raise RuntimeError("the engine is locked")
        pool = ClosingPool(host="localhost", port=1)
        self.pools.append(pool)
        return pool


flaky_backend = FlakyBackend()


async def test_a_docket_builds_five_pools_and_closes_each(
    monkeypatch: pytest.MonkeyPatch,
):
    backend = FlakyBackend()
    monkeypatch.setitem(globals(), "flaky_backend", backend)

    async with Docket(name="five-pools", url="flaky://"):
        assert [pool.closed for pool in backend.pools] == [False] * 5

    assert [pool.closed for pool in backend.pools] == [True] * 5


@pytest.mark.parametrize("failing_call", [1, 2, 3, 4, 5])
async def test_a_docket_that_fails_to_open_closes_what_it_opened(
    failing_call: int, monkeypatch: pytest.MonkeyPatch
):
    """The caller never enters the Docket, so nothing else would close the
    earlier pools or stop the strike monitor, and the Docket can open later."""
    backend = FlakyBackend(failing_call)
    monkeypatch.setitem(globals(), "flaky_backend", backend)
    docket = Docket(name="fails-to-open", url="flaky://")

    with pytest.raises(RuntimeError, match="the engine is locked"):
        await docket.__aenter__()

    assert [pool.closed for pool in backend.pools] == [True] * (failing_call - 1)
    running = {task.get_name() for task in asyncio.all_tasks()}
    assert "fails-to-open - strike monitor" not in running

    async with docket:
        assert len(backend.pools) == failing_call - 1 + 5
