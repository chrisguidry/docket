"""Backends that other packages add to docket, chosen by URL scheme.

A package adds a backend by declaring an entry point in the ``docket.backends``
group, named for the URL scheme it serves::

    [project.entry-points."docket.backends"]
    myscheme = "mypackage.docket:connection_pool"

The entry point is a ``ConnectionPoolFactory``.  "Backends from Other Packages"
in docs/production.md is the contract with the packages that provide one.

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
    """What a ``docket.backends`` entry point loads to.

    It has the signature of ``redis.asyncio.ConnectionPool.from_url``.  docket
    calls it once for each pool, with the whole URL and the keyword arguments it
    gives a ``redis://`` pool, and closes each pool with ``aclose()``.
    """

    def __call__(self, url: str, **kwargs: Any) -> ConnectionPool: ...


def refuse_streaming_provider(
    scheme: str, credential_provider: CredentialProvider | None
) -> None:
    """Raise ValueError for a streaming provider with a scheme that isn't docket's.

    When a streaming provider's token rotates, a connection that is in use gets
    its ``AUTH`` as it goes back to its pool.  redis-py's ``ConnectionPool``
    makes the connection available first, so the next task could read the
    ``AUTH`` reply as the reply to its own command.  docket's pools send the
    ``AUTH`` first (``ReauthenticatingPool``), and docket can't count on that
    from a pool another package builds.

    A URL with no scheme passes, so that connecting reports the URL itself.
    """
    if not scheme or scheme in BUILT_IN_SCHEMES:
        return
    if isinstance(credential_provider, StreamingCredentialProvider):
        raise ValueError(
            f"A streaming credential provider can't be used with {scheme}:// URLs, "
            "only with docket's own schemes, such as redis://.  docket "
            "re-authenticates rotated connections only in the connection pools it "
            "builds itself.  Give the backend credentials it accepts, or a "
            "credential provider that doesn't stream."
        )


def connection_pool_factory(scheme: str) -> ConnectionPoolFactory | None:
    """The installed backend for a URL scheme, or None for docket's own schemes.

    Raises:
        ValueError: If the scheme is empty, if no installed package provides
            it, or if more than one does.
    """
    if scheme in BUILT_IN_SCHEMES:
        return None
    if not scheme:
        # urlparse reports a scheme with any other character as no scheme.
        raise ValueError(
            "The docket URL has no usable scheme.  It must start with a scheme "
            "like redis://, and a scheme is a letter followed by letters, "
            "digits, '+', '-', or '.'."
        )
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
