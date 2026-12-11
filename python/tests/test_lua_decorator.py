"""Tests for the ``@redis_script`` decorator.

These exercise the decorator in isolation -- partitioning of parameters
into KEYS / ARGV, encoding of bool / int / float / str / bytes values,
flattening of ``Args[dict]`` and spreading of ``Args[list]`` /
``Args[tuple]``, the check of each script's header against its stub, and
the NOSCRIPT-retry path that's load-bearing for the in-process memory
backend.  Every Lua-backed code path in docket goes through this
decorator, so these unit tests guard the contract every production
wrapper relies on.  The scripts live in ``tests/lua/``, named after their
stubs.
"""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import pytest

from docket import Docket
from docket._lua import Arg, Args, Key, ScriptDirectory
from docket._redis import RedisClient
from tests.conftest import skip_cluster, skip_memory

# Each test builds its keys off the docket fixture's prefix.  The
# ``Docket`` factory in conftest already gives that prefix the
# ACL-permitted shape -- and on Redis Cluster wraps it in a ``{...}``
# hash tag -- so the keys land in the right slot and pass the ACL
# allowlist.  The ``@redis_script``-decorated helpers below live at
# module scope so their decoration happens at import time and is
# covered even when the test that uses them is skipped on a particular
# backend.

redis_script = ScriptDirectory(Path(__file__).parent / "lua")


@redis_script
async def _echo_keys_and_args(
    redis: RedisClient,
    *,
    first_key: Key[str],
    second_key: Key[str],
    first_arg: Arg[str],
    second_arg: Arg[str],
) -> list[bytes]: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _echo_bool(
    redis: RedisClient,
    *,
    key: Key[str],
    flag: Arg[bool],
) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _echo_numbers(
    redis: RedisClient,
    *,
    key: Key[str],
    count: Arg[int],
    ratio: Arg[float],
) -> list[bytes]: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _echo_dict(
    redis: RedisClient,
    *,
    key: Key[str],
    fields: Args[dict[str, str]],
) -> list[bytes]: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _echo_list(
    redis: RedisClient,
    *,
    key: Key[str],
    items: Args[list[str]],
) -> list[bytes]: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _echo_tuple(
    redis: RedisClient,
    *,
    key: Key[str],
    items: Args[tuple[str, ...]],
) -> list[bytes]: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _calc(
    redis: RedisClient,
    *,
    key: Key[str],
    count: Arg[int],
    ratio: Arg[float],
    flag: Arg[bool],
) -> list[int]: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _join_variadic(
    redis: RedisClient,
    *,
    key: Key[str],
    leading: Arg[str],
    also_leading: Arg[str],
    items: Args[list[str]],
) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _count_argv(
    redis: RedisClient,
    *,
    key: Key[str],
    leading: Arg[str],
    rest: Args[dict[str, str]],
) -> int: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _load_misses_echo(
    redis: RedisClient,
    *,
    key: Key[str],
) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _noscript_echo(
    redis: RedisClient,
    *,
    key: Key[str],
) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


def _k(docket: Docket, suffix: str) -> str:
    """Build a key off the docket's ACL-permitted, cluster-safe prefix."""
    return f"{docket.prefix}:lua-test:{suffix}"


async def test_keys_and_args_arrive_in_declaration_order(docket: Docket) -> None:
    async with docket.redis() as redis:
        result = await _echo_keys_and_args(
            redis,
            first_key=_k(docket, "K-one"),
            second_key=_k(docket, "K-two"),
            first_arg="A-one",
            second_arg="A-two",
        )

    assert result == [
        _k(docket, "K-one").encode(),
        _k(docket, "K-two").encode(),
        b"A-one",
        b"A-two",
    ]


async def test_positional_script_parameters_are_rejected(docket: Docket) -> None:
    """Key/Arg values must be passed by keyword.

    The wrapper looks arguments up by name, so a positional value would be
    silently dropped -- the guard turns that into an immediate TypeError.
    """
    async with docket.redis() as redis:
        with pytest.raises(TypeError, match="keyword only"):
            await _echo_bool(redis, _k(docket, "k"), flag=True)  # ty: ignore[missing-argument, too-many-positional-arguments]


async def test_enqueue_rejects_positional_script_parameters(docket: Docket) -> None:
    """The pipelined form applies the same keyword-only guard."""
    async with docket.redis() as redis:
        pipeline = redis.pipeline()
        with pytest.raises(TypeError, match="keyword only"):
            _echo_bool.enqueue(pipeline, _k(docket, "k"), flag=True)  # ty: ignore[missing-argument, too-many-positional-arguments]


async def test_enqueue_shares_one_pipelined_round_trip() -> None:
    """N enqueued EVALSHAs execute together after one SCRIPT LOAD.

    Runs against the in-process memory backend on every CI leg, because
    redis-py refuses pipelined EVALSHA in cluster mode outright -- the very
    reason ``schedule_many()`` switches to ``enqueue_eval()`` on clusters.
    """
    async with Docket(name="enqueue-evalsha", url="memory://enqueue-evalsha") as docket:
        async with docket.redis() as redis:
            await redis.script_load(_echo_bool.lua)
            async with redis.pipeline() as pipeline:  # pragma: no branch
                _echo_bool.enqueue(pipeline, key=_k(docket, "k"), flag=True)
                _echo_bool.enqueue(pipeline, key=_k(docket, "k"), flag=False)
                assert await pipeline.execute() == [b"1", b"0"]


async def test_enqueue_eval_carries_the_full_source(docket: Docket) -> None:
    """enqueue_eval ships the Lua source with each command, so it works
    without any prior SCRIPT LOAD -- the property the cluster path relies on."""
    async with docket.redis() as redis:
        async with redis.pipeline() as pipeline:
            _echo_bool.enqueue_eval(pipeline, key=_k(docket, "k"), flag=True)
            _echo_bool.enqueue_eval(pipeline, key=_k(docket, "k"), flag=False)
            assert await pipeline.execute() == [b"1", b"0"]


async def test_bool_encodes_as_one_or_zero(docket: Docket) -> None:
    async with docket.redis() as redis:
        true_value = await _echo_bool(redis, key=_k(docket, "k"), flag=True)
        false_value = await _echo_bool(redis, key=_k(docket, "k"), flag=False)

    assert true_value == b"1"
    assert false_value == b"0"


async def test_int_and_float_encode_via_str(docket: Docket) -> None:
    async with docket.redis() as redis:
        result = await _echo_numbers(redis, key=_k(docket, "k"), count=42, ratio=3.14)

    assert result == [b"42", b"3.14"]


async def test_args_dict_flattens_preserving_insertion_order(docket: Docket) -> None:
    async with docket.redis() as redis:
        result = await _echo_dict(
            redis,
            key=_k(docket, "k"),
            fields={"alpha": "1", "beta": "2", "gamma": "3"},
        )

    assert result == [b"alpha", b"1", b"beta", b"2", b"gamma", b"3"]


async def test_args_list_spreads_element_wise(docket: Docket) -> None:
    async with docket.redis() as redis:
        result = await _echo_list(redis, key=_k(docket, "k"), items=["x", "y", "z"])

    assert result == [b"x", b"y", b"z"]


async def test_args_tuple_spreads_element_wise(docket: Docket) -> None:
    async with docket.redis() as redis:
        result = await _echo_tuple(redis, key=_k(docket, "k"), items=("a", "b"))

    assert result == [b"a", b"b"]


async def test_header_binds_typed_locals(docket: Docket) -> None:
    """``Arg[int]`` / ``Arg[float]`` / ``Arg[bool]`` arrive as typed Lua locals.

    The script body refers to the parameters as locals (no ARGV indexing)
    and does arithmetic / boolean ops on them.  Without the header's
    ``tonumber`` wrapper, ``count + 1`` would be a string-concat error;
    without its ``== '1'`` decode, ``if flag then`` would always be truthy.
    """
    async with docket.redis() as redis:
        result = await _calc(redis, key=_k(docket, "k"), count=41, ratio=2.5, flag=True)

    assert result == [42, 25, 1]


async def test_header_exposes_variadic_start_offset(docket: Docket) -> None:
    """``Args[...]`` binds a ``<name>_start`` local at the right offset.

    Without it the script body would have to hard-code the 1-indexed ARGV
    position where the variadic begins (after all the scalar args).  The
    constant lets us iterate without that bookkeeping.
    """
    async with docket.redis() as redis:
        result = await _join_variadic(
            redis,
            key=_k(docket, "k"),
            leading="L1",
            also_leading="L2",
            items=["A", "B", "C"],
        )

    assert result == b"A|B|C"


async def test_empty_variadic_emits_no_argv_entries(docket: Docket) -> None:
    async with docket.redis() as redis:
        result = await _count_argv(redis, key=_k(docket, "k"), leading="solo", rest={})

    assert result == 1


@redis_script
async def _echo_described_key(
    redis: RedisClient,
    *,
    key: Key[Annotated[str, "metadata of its own"]],
) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


async def test_marker_is_found_past_other_annotated_metadata(docket: Docket) -> None:
    """A ``Key`` whose type carries its own ``Annotated`` metadata is still a key."""
    async with docket.redis() as redis:
        result = await _echo_described_key(redis, key=_k(docket, "described"))

    assert result == _k(docket, "described").encode()


@skip_memory
@skip_cluster
async def test_noscript_path_recovers_after_script_flush(  # pragma: no cover
    docket: Docket,
) -> None:
    """Real-Redis NOSCRIPT recovery via SCRIPT FLUSH.

    The memory backend's cross-instance NOSCRIPT path is exercised by
    every existing dependency test that creates two ``Docket`` fixtures
    against ``memory://`` (each owning a separate ``BurnerRedis``).
    Here we explicitly drive the real-Redis path that ``SCRIPT FLUSH``
    enables.  Skipped on cluster because ``SCRIPT FLUSH`` is a
    server-wide admin command that needs ``target_nodes`` routing the
    cluster client doesn't infer; the cluster jobs exercise the same
    recovery code path through every production wrapper anyway.  The
    body is unreachable on memory and cluster by design, so it's marked
    ``no cover`` -- per-job ``--cov-fail-under=100`` is enforced on
    every backend independently.
    """
    async with docket.redis() as redis:
        first = await _noscript_echo(redis, key=_k(docket, "k"))
        assert first == b"hello"

        # Wipe the server's script cache.  The next call's EVALSHA fails
        # with NOSCRIPT and the decorator must transparently reload via
        # SCRIPT LOAD and retry.
        await redis.execute_command("SCRIPT", "FLUSH")  # ty: ignore[missing-attribute]

        second = await _noscript_echo(redis, key=_k(docket, "k"))
        assert second == b"hello"


async def test_a_script_runs_when_its_load_misses_the_node(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
) -> None:
    """redis-py loads a missing script on the nodes it takes for primaries,
    which before redis-py 7.2 can leave out a cluster's new primary."""
    async with docket.redis() as redis:

        async def misses(self: RedisClient, script: str) -> str:
            return _load_misses_echo.sha

        monkeypatch.setattr(type(redis), "script_load", misses)

        assert (
            await _load_misses_echo(redis, key=_k(docket, "k")) == b"loaded elsewhere"
        )


def test_a_header_that_decodes_differently_is_rejected() -> None:
    """The header must decode each argument the way the stub types it."""
    with pytest.raises(TypeError, match="must be exactly these lines"):

        @redis_script
        async def _misdecoded_flag(
            redis: RedisClient, *, key: Key[str], flag: Arg[bool]
        ) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


def test_a_binding_beyond_the_signature_is_rejected() -> None:
    """The blank line ends the header, so an undeclared binding fails too."""
    with pytest.raises(TypeError, match="must be exactly these lines"):

        @redis_script
        async def _extra_binding(redis: RedisClient, *, key: Key[str]) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


def test_missing_redis_parameter_is_rejected_at_decoration_time() -> None:
    with pytest.raises(TypeError, match="must take a RedisClient"):
        # The decorator's signature requires a leading RedisClient parameter,
        # so this invalid shape is now also a static error -- keep the runtime
        # check covered anyway.
        @redis_script  # ty: ignore[invalid-argument-type]
        async def no_redis(*, key: Key[str]) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


def test_untagged_parameter_is_rejected_at_decoration_time() -> None:
    with pytest.raises(TypeError, match="must be annotated as Key"):

        @redis_script
        async def untagged(
            redis: RedisClient,
            *,
            key: Key[str],
            mystery: str,
        ) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


def test_missing_key_parameter_is_rejected_at_decoration_time() -> None:
    with pytest.raises(TypeError, match="at least one Key"):

        @redis_script
        async def keyless(
            redis: RedisClient,
            *,
            something: Arg[str],
        ) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


async def test_encode_scalar_rejects_none(docket: Docket) -> None:
    """Passing ``None`` for an ``Arg[str]`` raises ``TypeError`` immediately.

    The TypeVar bound on ``Arg[T]`` catches obvious mistakes at decoration
    time, but a payload dict built dynamically (the ``extra_fields`` list
    in ``_terminal`` is the canonical example) can still smuggle ``None``
    through.  We want the failure to surface here -- with a precise local
    message naming the bad value -- instead of as an opaque DataError from
    redis-py three frames down.
    """
    async with docket.redis() as redis:
        with pytest.raises(TypeError, match="must be str/bytes/int/float/bool"):
            await _echo_keys_and_args(
                redis,
                first_key=_k(docket, "k1"),
                second_key=_k(docket, "k2"),
                first_arg="ok",
                second_arg=None,  # ty: ignore[invalid-argument-type]
            )


async def test_encode_scalar_rejects_variadic_with_unsupported_element(
    docket: Docket,
) -> None:
    """Variadic ``Args[list[str]]`` elements go through the same encoder,
    so a ``None`` (or any non-scalar) hiding inside the list also raises."""
    async with docket.redis() as redis:
        with pytest.raises(TypeError, match="must be str/bytes/int/float/bool"):
            await _echo_list(
                redis,
                key=_k(docket, "k"),
                items=["ok", None, "also-ok"],  # ty: ignore[invalid-argument-type]
            )


async def test_encode_scalar_rejects_dict_value(docket: Docket) -> None:
    """Variadic ``Args[dict[str, str]]`` values flow through the encoder too,
    so a ``None`` value raises just like a None list element."""
    async with docket.redis() as redis:
        with pytest.raises(TypeError, match="must be str/bytes/int/float/bool"):
            await _echo_dict(
                redis,
                key=_k(docket, "k"),
                fields={"good": "ok", "bad": None},  # ty: ignore[invalid-argument-type]
            )


def test_arg_after_args_is_rejected_at_decoration_time() -> None:
    """``Args[...]`` must be the trailing parameter.

    A variadic ``Args[...]`` consumes an unknown number of ARGV slots at
    runtime, so any scalar ``Arg[...]`` declared after it would have an
    indeterminate index in the script's header (the header would bind the
    wrong ``ARGV[N]`` and the script would silently read the wrong value).
    Reject the signature at decoration time instead.
    """
    with pytest.raises(TypeError, match="must be the last parameter"):

        @redis_script
        async def trailing(
            redis: RedisClient,
            *,
            key: Key[str],
            fields: Args[dict[str, str]],
            tail: Arg[str],
        ) -> bytes: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]
