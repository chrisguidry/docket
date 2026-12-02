"""Backends that other packages add to docket, chosen by URL scheme.

A package adds a backend by declaring an entry point in the ``docket.backends``
group, named for the URL scheme it serves::

    [project.entry-points."docket.backends"]
    myscheme = "mypackage.docket:connection_pool"

The entry point is a callable with the signature of
``redis.asyncio.ConnectionPool.from_url``.  docket calls it with the whole URL
and the keyword arguments it gives a ``redis://`` pool: ``decode_responses``,
the RESP protocol options, the socket timeouts, and ``credential_provider``
when the Docket was given one.  It returns a ``redis.asyncio.ConnectionPool``,
and past that pool docket treats the connection exactly as it treats
``redis://``.  A backend that cannot use a credential provider should refuse
one rather than ignore it.

docket's own schemes are never looked up, so no package can replace them, and
a URL that uses one costs no entry-point scan.
"""

from importlib.metadata import entry_points
from typing import Any, Protocol

from redis.asyncio import ConnectionPool

ENTRY_POINT_GROUP = "docket.backends"

BUILT_IN_SCHEMES = frozenset(
    {
        "redis",
        "rediss",
        "unix",
        "redis+sentinel",
        "rediss+sentinel",
        "redis+cluster",
        "rediss+cluster",
        "memory",
    }
)


class ConnectionPoolFactory(Protocol):
    """What a ``docket.backends`` entry point loads to."""

    def __call__(self, url: str, **kwargs: Any) -> ConnectionPool: ...


def connection_pool_factory(scheme: str) -> ConnectionPoolFactory | None:
    """The installed backend for a URL scheme, or None for docket's own schemes.

    Raises:
        ValueError: If no installed package provides the scheme, or more than
            one does.
    """
    if scheme in BUILT_IN_SCHEMES:
        return None
    found = entry_points(group=ENTRY_POINT_GROUP, name=scheme)
    if not found:
        raise ValueError(
            f"docket has no backend for {scheme}:// URLs.  Use redis://, "
            "rediss://, unix://, redis+sentinel://, redis+cluster:// or "
            "memory://, or install a package that registers "
            f"{scheme!r} in the {ENTRY_POINT_GROUP!r} entry-point group."
        )
    if len(found) > 1:
        providers = ", ".join(sorted(ep.value for ep in found))
        raise ValueError(
            f"More than one installed package provides {scheme}:// URLs: {providers}"
        )
    factory: ConnectionPoolFactory = next(iter(found)).load()
    return factory
