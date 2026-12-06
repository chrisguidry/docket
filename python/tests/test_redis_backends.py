"""Backends added by installed packages through the docket.backends entry points."""

from importlib.metadata import EntryPoint, EntryPoints
from typing import Any

import pytest
from redis.asyncio import ConnectionPool
from redis.credentials import UsernamePasswordCredentialProvider

from docket import _redis_backends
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


async def test_a_streaming_credential_provider_is_refused():
    """Only docket's own pools re-authenticate a rotated connection before the
    next task can take it."""
    provider = RotatingProvider("user", "password")
    with pytest.raises(ValueError, match="streaming credential provider"):
        async with RedisConnection("fake://", credential_provider=provider):
            pass  # pragma: no cover
    assert calls == []


async def test_a_factory_whose_truth_value_is_false_is_still_used():
    assert not false_looking_pool
    async with RedisConnection("falsy://"):
        pass
    assert [url for url, _ in calls] == ["falsy://", "falsy://"]


async def test_an_unknown_scheme_fails_when_connecting():
    with pytest.raises(ValueError, match="nope://"):
        async with RedisConnection("nope://somewhere"):
            pass  # pragma: no cover
