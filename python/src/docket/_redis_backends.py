"""Backends that other packages add to docket, chosen by URL scheme.

A package adds a backend by declaring an entry point in the ``docket.backends``
group, named for the URL scheme it serves::

    [project.entry-points."docket.backends"]
    myscheme = "mypackage.docket:connection_pool"

The entry point is a callable with the signature of
``redis.asyncio.ConnectionPool.from_url``.  docket calls it with the whole URL
and the keyword arguments it gives a ``redis://`` pool: ``decode_responses``,
the RESP protocol options, the socket timeouts, and ``credential_provider``
when the Docket was given one, unless that provider is a streaming one.  It
returns a ``redis.asyncio.ConnectionPool``,
and past that pool docket treats the connection exactly as it treats
``redis://``.  A backend that cannot use a credential provider should refuse
one rather than ignore it.

A streaming credential provider is refused before any backend sees it.  When
its token rotates, a connection that is in use gets its ``AUTH`` as it goes
back to its pool, and only docket's own pools send that ``AUTH`` before the
next task can take the connection (``ReauthenticatingPool``).  A pool another
package builds would hand the connection on first, and the next task could
read the ``AUTH`` reply as the reply to its own command.

docket's own schemes are never looked up, so no package can replace them, and
a URL that uses one costs no entry-point scan.
"""

from importlib.metadata import entry_points
from typing import Any, Protocol

from redis.asyncio import ConnectionPool
from redis.credentials import CredentialProvider, StreamingCredentialProvider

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


def connection_pool_factory(
    scheme: str, credential_provider: CredentialProvider | None = None
) -> ConnectionPoolFactory | None:
    """The installed backend for a URL scheme, or None for docket's own schemes.

    Raises:
        ValueError: If no installed package provides the scheme, if more than
            one does, or if the credential provider is a streaming one.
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
    if isinstance(credential_provider, StreamingCredentialProvider):
        raise ValueError(
            f"A streaming credential provider can't be used with {scheme}:// "
            "URLs: docket re-authenticates rotated connections only in the "
            "connection pools it builds itself.  Give the backend credentials "
            "it accepts, or a credential provider that doesn't stream."
        )
    factory: ConnectionPoolFactory = next(iter(found)).load()
    return factory
