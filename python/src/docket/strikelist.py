"""Strike list with optional Redis synchronization.

This module provides the StrikeList class which manages strike conditions
for blocking task execution. When connected to Redis, it monitors a stream
for strike/restore instructions issued by external processes.
"""

import abc
import asyncio
import enum
import logging
from contextlib import AsyncExitStack, contextmanager
from types import TracebackType
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Generator,
    Hashable,
    Literal,
    Mapping,
    NoReturn,
    cast,
)

import cloudpickle
import redis.exceptions
from redis.credentials import CredentialProvider
from typing_extensions import Self

from ._cancellation import CANCEL_MSG_CLEANUP, cancel_task
from ._telemetry import suppress_instrumentation

if TYPE_CHECKING:
    from .execution import Execution

from ._redis import RedisClient, RedisConnection
from ._redis_streams import RedisMessageID, stream_reads

logger: logging.Logger = logging.getLogger(__name__)

Message = dict[bytes, bytes]
_COMPACT_AFTER = 100


def _next_id(message_id: bytes) -> str:
    millis, sequence = message_id.decode().split("-")
    return f"{millis}-{int(sequence) + 1}"


class Operator(str, enum.Enum):
    EQUAL = "=="
    NOT_EQUAL = "!="
    GREATER_THAN = ">"
    GREATER_THAN_OR_EQUAL = ">="
    LESS_THAN = "<"
    LESS_THAN_OR_EQUAL = "<="
    BETWEEN = "between"


LiteralOperator = Literal["==", "!=", ">", ">=", "<", "<=", "between"]


def value_repr(value: Any) -> str:
    """Show a strike value for logs and metrics, even when its repr raises.

    The strike monitor logs every instruction it applies, so a repr that
    raises would stop it on that entry and no later strike would apply.
    """
    try:
        return repr(value)
    except Exception:
        return f"<unrepresentable {type(value).__name__}>"


class StrikeInstruction(abc.ABC):
    direction: Literal["strike", "restore"]
    operator: Operator

    def __init__(
        self,
        function: str | None,
        parameter: str | None,
        operator: Operator,
        value: Hashable,
    ) -> None:
        self.function = function
        self.parameter = parameter
        self.operator = operator
        self.value = value

    def as_message(self) -> Message:
        message: dict[bytes, bytes] = {b"direction": self.direction.encode()}
        if self.function:
            message[b"function"] = self.function.encode()
        if self.parameter:
            message[b"parameter"] = self.parameter.encode()
        message[b"operator"] = self.operator.encode()
        message[b"value"] = cloudpickle.dumps(self.value)
        return message

    @classmethod
    def from_message(cls, message: Message) -> "StrikeInstruction":
        direction = cast(Literal["strike", "restore"], message[b"direction"].decode())
        function = message[b"function"].decode() if b"function" in message else None
        parameter = message[b"parameter"].decode() if b"parameter" in message else None
        operator = Operator(message[b"operator"].decode())
        value = cloudpickle.loads(message[b"value"])
        if direction == "strike":
            return Strike(function, parameter, operator, value)
        else:
            return Restore(function, parameter, operator, value)

    def labels(self) -> Mapping[str, str]:
        labels: dict[str, str] = {}
        if self.function:
            labels["docket.task"] = self.function

        if self.parameter:
            labels["docket.parameter"] = self.parameter
            labels["docket.operator"] = self.operator
            labels["docket.value"] = value_repr(self.value)

        return labels

    def call_repr(self) -> str:
        return (
            f"{self.function or '*'}"
            "("
            f"{self.parameter or '*'}"
            " "
            f"{self.operator.value}"
            " "
            f"{value_repr(self.value) if self.parameter else '*'}"
            ")"
        )


class Strike(StrikeInstruction):
    direction: Literal["strike", "restore"] = "strike"


class Restore(StrikeInstruction):
    direction: Literal["strike", "restore"] = "restore"


MinimalStrike = tuple[Operator, Hashable]
ParameterStrikes = dict[str, set[MinimalStrike]]
TaskStrikes = dict[str, ParameterStrikes]


class StrikeList:
    """A strike list that manages conditions for blocking task execution.

    When a URL is provided, the strike list will connect to Redis and monitor
    a stream for strike/restore instructions. External processes (like Docket)
    can issue strikes, and all StrikeList instances listening to the same
    stream will receive and apply those updates.

    Example using context manager with Redis:
        async with StrikeList(url="redis://localhost:6379/0", name="my-docket") as strikes:
            # External process issues: await docket.strike("my_task", "customer_id", "==", "blocked")

            if strikes.is_stricken({"customer_id": "blocked"}):
                print("Customer is blocked")

    Example with Docket (managed internally):
        async with Docket(name="my-docket", url="redis://localhost:6379/0") as docket:
            # Docket manages its own StrikeList internally
            await docket.strike(None, "customer_id", "==", "blocked")

    Example using explicit connect/close:
        strikes = StrikeList(url="redis://localhost:6379/0", name="my-docket")
        await strikes.connect()
        try:
            if strikes.is_stricken({"customer_id": "blocked"}):
                print("Customer is blocked")
        finally:
            await strikes.close()

    Example without Redis (local-only):
        strikes = StrikeList()  # No URL = no Redis connection
        strikes.update(Strike(None, "customer_id", Operator.EQUAL, "blocked"))
        if strikes.is_stricken({"customer_id": "blocked"}):
            print("Customer is blocked")
    """

    task_strikes: TaskStrikes
    parameter_strikes: ParameterStrikes
    _conditions: list[Callable[["Execution"], bool]]
    _redis: RedisConnection | None
    _monitor_task: asyncio.Task[NoReturn] | None
    _strikes_loaded: asyncio.Event | None
    _stack: AsyncExitStack

    def __init__(
        self,
        url: str | None = None,
        name: str = "strikelist",
        enable_internal_instrumentation: bool = False,
        credential_provider: CredentialProvider | None = None,
    ) -> None:
        """Initialize a StrikeList.

        Args:
            url: Redis connection URL. Use "memory://" for in-memory testing.
                 If None, no Redis connection is made (local-only mode).
            name: Name used as prefix for Redis keys (should match the Docket name
                  if you want to receive strikes from that Docket).
            enable_internal_instrumentation: If True, allows OpenTelemetry spans
                for internal Redis operations. Default False suppresses these spans.
            credential_provider: A redis-py CredentialProvider for the Redis
                connection, in place of credentials in the URL.
        """
        self.url = url
        self.name = name
        self.enable_internal_instrumentation = enable_internal_instrumentation
        self.task_strikes = {}
        self._whole_tasks: set[str] = set()
        self.parameter_strikes = {}
        self._counted: dict[tuple[Hashable, ...], Strike] = {}
        self._conditions = [self._matches_task_or_parameter_strike]
        self._redis = RedisConnection(url, credential_provider) if url else None
        self._monitor_task = None
        self._strikes_loaded = None

    @property
    def prefix(self) -> str:
        """Return the key prefix for this strike list.

        All Redis keys for this strike list are prefixed with this value.

        For Redis Cluster mode, returns a hash-tagged prefix like "{myapp}"
        to ensure all keys hash to the same slot.
        """
        if self._redis is not None:
            return self._redis.prefix(self.name)
        return self.name

    @property
    def strike_key(self) -> str:
        """Redis stream key for strike instructions."""
        return f"{self.prefix}:strikes"

    @contextmanager
    def _maybe_suppress_instrumentation(self) -> Generator[None, None, None]:
        """Suppress OTel auto-instrumentation for internal Redis operations."""
        if not self.enable_internal_instrumentation:
            with suppress_instrumentation():
                yield
        else:  # pragma: no cover
            yield

    async def __aenter__(self) -> Self:
        """Async context manager entry - connects to Redis if URL provided."""
        from .instrumentation import STRIKES_IN_EFFECT

        # Checked before anything changes, so that a StrikeList that is already
        # open keeps the stack that closes it.
        assert self._redis is None or not self._redis.is_connected, (
            "StrikeList is not reentrant"
        )

        self._stack = AsyncExitStack()
        await self._stack.__aenter__()

        if self._redis is None:
            return self  # No Redis connection needed (local-only mode)

        await self._stack.enter_async_context(self._redis)

        self._strikes_loaded = asyncio.Event()
        self._stack.callback(lambda: setattr(self, "_strikes_loaded", None))

        self._monitor_task = asyncio.create_task(
            self._monitor_strikes(), name=f"{self.name} - strike monitor"
        )
        self._stack.callback(lambda: setattr(self, "_monitor_task", None))
        self._stack.callback(self._count_none, STRIKES_IN_EFFECT)
        self._stack.push_async_callback(
            cancel_task, self._monitor_task, CANCEL_MSG_CLEANUP
        )

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Async context manager exit - closes Redis connection."""
        try:
            await self._stack.__aexit__(exc_type, exc_value, traceback)
        finally:
            del self._stack

    def add_condition(self, condition: Callable[["Execution"], bool]) -> None:
        """Adds a temporary condition that indicates an execution is stricken."""
        self._conditions.insert(0, condition)

    def remove_condition(self, condition: Callable[["Execution"], bool]) -> None:
        """Removes a temporary condition that indicates an execution is stricken."""
        assert condition is not self._matches_task_or_parameter_strike
        self._conditions.remove(condition)

    async def wait_for_strikes_loaded(self) -> None:
        """Wait for all existing strikes to be loaded from the stream.

        This method blocks until the strike monitor has completed its initial
        non-blocking read of all existing strike messages. Call this before
        making decisions that depend on the current strike state.

        If not connected to Redis (local-only mode), returns immediately.
        """
        if self._strikes_loaded is None:
            return
        await self._strikes_loaded.wait()

    async def send_instruction(self, instruction: StrikeInstruction) -> None:
        """Send a strike instruction to Redis and update local state.

        After 100 changes, try to replace the history with the active rules.
        A failed compaction leaves the instruction in Redis.

        Args:
            instruction: The Strike or Restore instruction to send.

        Raises:
            RuntimeError: If not connected to Redis.
        """
        if self._redis is None or not self._redis.is_connected:
            raise RuntimeError(
                "Cannot send strike instruction: not connected to Redis. "
                "Use connect() or async context manager first."
            )

        async with self._redis.client() as r:
            async with r.pipeline() as pipe:
                pipe.xadd(self.strike_key, instruction.as_message())
                pipe.xlen(self.strike_key)
                last, length = await pipe.execute()
            self.update(instruction)
            if length >= _COMPACT_AFTER:
                try:
                    await self._compact(r, last)
                except Exception:
                    # The instruction already succeeded. Asking the caller to
                    # retry it could undo a concurrent restore.
                    logger.warning(
                        "Could not compact %s", self.strike_key, exc_info=True
                    )

    async def _compact(self, r: RedisClient, last: bytes) -> None:
        # The monitor may be behind and local updates can run ahead of it.
        # Replay only the history up to the instruction we just appended.
        rules = StrikeList()
        start = "-"
        changes = 0
        while True:
            entries = await r.xrange(self.strike_key, start, last.decode(), count=100)
            if not entries:
                return  # Another writer already trimmed past our instruction.
            for message_id, fields in entries:
                if fields[b"direction"] == b"snapshot":
                    rules = self._from_snapshot(fields)
                    changes = 0
                else:
                    if fields[b"direction"] not in (b"strike", b"restore"):
                        raise ValueError(f"Unknown strike instruction {message_id!r}")
                    rules.update(StrikeInstruction.from_message(fields))
                    changes += 1
            if entries[-1][0] == last:
                break
            start = _next_id(entries[-1][0])

        if changes < _COMPACT_AFTER:
            return

        active = rules.active()
        snapshot = {b"direction": b"snapshot", b"count": str(len(active)).encode()}
        for index, rule in enumerate(active):
            for name, value in rule.as_message().items():
                if name != b"direction":
                    snapshot[f"{index}:".encode() + name] = value

        # Redis rejects this exact successor if anyone appended after last.
        # Trimming by ID also preserves writes between XADD and XTRIM.
        successor = _next_id(last)
        try:
            await r.xadd(self.strike_key, snapshot, id=successor)  # ty: ignore[invalid-argument-type]
        except redis.exceptions.ResponseError:
            # Redis and the memory backend report a stale ID differently.
            # Only suppress a rejection if another writer actually won.
            if await r.xrange(self.strike_key, min=successor, count=1):
                return
            raise
        await r.xtrim(self.strike_key, minid=successor, approximate=False)

    async def strike(
        self,
        function: str | None = None,
        parameter: str | None = None,
        operator: "Operator | LiteralOperator" = "==",
        value: Hashable | None = None,
    ) -> None:
        """Issue a strike to block matching tasks or parameters.

        Args:
            function: Task function name to strike, or None for all tasks.
            parameter: Parameter name to match, or None for entire task.
            operator: Comparison operator for the value.
            value: Value to compare against.
        """
        instruction = Strike(function, parameter, Operator(operator), value)
        await self.send_instruction(instruction)

    async def restore(
        self,
        function: str | None = None,
        parameter: str | None = None,
        operator: "Operator | LiteralOperator" = "==",
        value: Hashable | None = None,
    ) -> None:
        """Restore a previously issued strike.

        Args:
            function: Task function name to restore, or None for all tasks.
            parameter: Parameter name to match, or None for entire task.
            operator: Comparison operator for the value.
            value: Value to compare against.
        """
        instruction = Restore(function, parameter, Operator(operator), value)
        await self.send_instruction(instruction)

    def is_stricken(self, target: "Execution | Mapping[str, Any]") -> bool:
        """Check if a target matches any strike condition.

        Args:
            target: Either an Execution object (for Docket/Worker use) or
                   a dictionary of parameter names to values (for standalone use).

        Returns:
            True if any parameter matches a strike condition.
        """
        # Check if this is a dict-like object (Mapping)
        if isinstance(target, Mapping):
            return self._is_dict_stricken(target)

        # Otherwise it's an Execution - use the full condition checking
        return any(condition(target) for condition in self._conditions)

    def _is_dict_stricken(self, params: Mapping[str, Any]) -> bool:
        """Check if a parameter dict matches any strike condition.

        Args:
            params: Dictionary of parameter names to values.

        Returns:
            True if any parameter matches a strike condition.
        """
        for parameter, argument in params.items():
            if parameter not in self.parameter_strikes:
                continue

            for operator, strike_value in self.parameter_strikes[parameter]:
                if self._is_match(argument, operator, strike_value):
                    return True

        return False

    def _matches_task_or_parameter_strike(self, execution: "Execution") -> bool:
        function_name = execution.function_name

        # Check if the entire task is stricken (without parameter conditions)
        task_strikes = self.task_strikes.get(function_name, {})
        if function_name in self._whole_tasks:
            return True

        try:
            bound_args = execution.bind_arguments()
            bound_args.apply_defaults()
        except TypeError:
            # If we can't make sense of the arguments, just assume the task is fine
            return False

        all_arguments = {
            **bound_args.arguments,
            **{
                k: v
                for k, v in execution.kwargs.items()
                if k not in bound_args.arguments
            },
        }

        for parameter, argument in all_arguments.items():
            for strike_source in [task_strikes, self.parameter_strikes]:
                if parameter not in strike_source:
                    continue

                for operator, strike_value in strike_source[parameter]:
                    if self._is_match(argument, operator, strike_value):
                        return True

        return False

    def _is_match(self, value: Any, operator: Operator, strike_value: Any) -> bool:
        """Determines if a value matches a strike condition."""
        try:
            match operator:
                case "==":
                    return value == strike_value
                case "!=":
                    return value != strike_value
                case ">":
                    return value > strike_value
                case ">=":
                    return value >= strike_value
                case "<":
                    return value < strike_value
                case "<=":
                    return value <= strike_value
                case "between":  # pragma: no branch
                    lower, upper = strike_value
                    return lower <= value <= upper
                case _:  # pragma: no cover
                    raise ValueError(f"Unknown operator: {operator}")
        except (ValueError, TypeError):
            # If we can't make the comparison due to incompatible types, just log the
            # error and assume the task is not stricken
            logger.warning(
                "Incompatible type for strike condition: %r %s %r",
                strike_value,
                operator,
                value,
                exc_info=True,
            )
            return False

    def update(self, instruction: StrikeInstruction) -> bool:
        """Apply an instruction, and return whether it could apply."""
        try:
            hash(instruction.value)
        except TypeError:
            logger.warning(
                "Incompatible type for strike condition: %s %r",
                instruction.operator,
                instruction.value,
            )
            return False

        if isinstance(instruction, Strike):
            self._strike(instruction)
        elif isinstance(instruction, Restore):  # pragma: no branch
            self._restore(instruction)
        return True

    def _strike(self, strike: StrikeInstruction) -> None:
        conditions = self.parameter_strikes
        if strike.function:
            conditions = self.task_strikes.setdefault(strike.function, {})
            if not strike.parameter:
                # A task can be struck both unconditionally and by parameter.
                # Restoring either rule must leave the other one in force.
                self._whole_tasks.add(strike.function)
                return
        if strike.parameter:
            conditions.setdefault(strike.parameter, set()).add(
                (strike.operator, strike.value)
            )

    def _restore(self, restore: Restore) -> None:
        conditions = self.parameter_strikes
        if restore.function:
            conditions = self.task_strikes.get(restore.function, {})
            if not restore.parameter:
                self._whole_tasks.discard(restore.function)
        if restore.parameter:
            values = conditions.get(restore.parameter, set())
            values.discard((restore.operator, restore.value))
            if not values:
                conditions.pop(restore.parameter, None)
        if (
            restore.function
            and not conditions
            and restore.function not in self._whole_tasks
        ):
            self.task_strikes.pop(restore.function, None)

    def active(self) -> list[Strike]:
        """The rules currently in force, without temporary local conditions."""
        rules = [Strike(name, None, Operator.EQUAL, None) for name in self._whole_tasks]
        for function, parameters in [
            (None, self.parameter_strikes),
            *self.task_strikes.items(),
        ]:
            for parameter, values in parameters.items():
                rules.extend(
                    Strike(function, parameter, operator, value)
                    for operator, value in values
                )
        return rules

    @staticmethod
    def _from_snapshot(message: Message) -> "StrikeList":
        # Decode the whole entry before publishing any of it. A bad value in
        # the last rule must not silently lift earlier strikes.
        rows: dict[bytes, Message] = {}
        for field, value in message.items():
            if field in (b"direction", b"count"):
                continue
            index, name = field.split(b":", 1)
            rows.setdefault(index, {})[name] = value

        if len(rows) != int(message[b"count"]):
            raise ValueError("Incomplete strike snapshot")

        replacement = StrikeList()
        for index in range(len(rows)):
            row = rows[str(index).encode()]
            instruction = StrikeInstruction.from_message(
                {**row, b"direction": b"strike"}
            )
            if not (instruction.function or instruction.parameter):
                raise ValueError("Missing strike target")
            replacement._strike(instruction)
        return replacement

    def _count(self, strikes_in_effect: Any, instruction: StrikeInstruction) -> None:
        """Count a rule once however often it is struck, until it is restored.

        This follows the stream and not the rules in force, because those can
        include local changes that the monitor has yet to read.
        """
        rule = (instruction.function, instruction.parameter)
        if instruction.parameter:
            rule += (instruction.operator, instruction.value)

        if isinstance(instruction, Strike):
            if rule not in self._counted:
                self._counted[rule] = instruction
                strikes_in_effect.add(
                    1, {"docket.name": self.name, **instruction.labels()}
                )
        elif counted := self._counted.pop(rule, None):
            strikes_in_effect.add(-1, {"docket.name": self.name, **counted.labels()})

    def _count_none(self, strikes_in_effect: Any) -> None:
        for strike in self._counted.values():
            strikes_in_effect.add(-1, {"docket.name": self.name, **strike.labels()})
        self._counted.clear()

    def _load_snapshot(self, message: Message, strikes_in_effect: Any) -> None:
        replacement = self._from_snapshot(message)
        self._whole_tasks = replacement._whole_tasks
        self.task_strikes = replacement.task_strikes
        self.parameter_strikes = replacement.parameter_strikes
        self._count_none(strikes_in_effect)
        for rule in self.active():
            self._count(strikes_in_effect, rule)

    async def _monitor_strikes(self) -> NoReturn:
        """Background task that monitors Redis for strike updates."""
        from .instrumentation import REDIS_DISRUPTIONS, STRIKES_IN_EFFECT

        assert self._redis is not None

        last_id: RedisMessageID = b"0-0"
        initial_load_complete = False
        while True:
            try:
                async with self._redis.client() as r:
                    while True:
                        last_id, initial_load_complete = await self._read_strikes(
                            r, last_id, initial_load_complete, STRIKES_IN_EFFECT
                        )
            except redis.exceptions.RedisError:  # pragma: no cover
                REDIS_DISRUPTIONS.add(1, {"docket": self.name})
                logger.warning("Redis is unavailable, sleeping for 1 second...")
                await asyncio.sleep(1)
            except Exception:  # pragma: no cover
                logger.exception("Error monitoring strikes")
                await asyncio.sleep(1)

    async def _read_strikes(
        self,
        r: RedisClient,
        last_id: RedisMessageID,
        initial_load_complete: bool,
        strikes_in_effect: Any,
    ) -> tuple[RedisMessageID, bool]:
        """Read and process strike messages from Redis stream.

        Returns:
            Tuple of (last_id, initial_load_complete) to allow state persistence.
        """
        with self._maybe_suppress_instrumentation():
            # Non-blocking for initial load (block=None), then block
            # for new messages (block=60_000). Note: block=0 means
            # "block forever" in Redis, not "non-blocking".
            streams = stream_reads(
                await r.xread(
                    {self.strike_key: last_id},
                    count=100,
                    block=60_000 if initial_load_complete else None,
                )
            )

        # If no messages and we haven't signaled yet, initial load is done
        if not streams and not initial_load_complete:
            initial_load_complete = True
            # _strikes_loaded is always set when _monitor_strikes runs
            assert self._strikes_loaded is not None
            self._strikes_loaded.set()
            return last_id, initial_load_complete

        if not streams:  # pragma: no cover
            return last_id, initial_load_complete

        for _, messages in streams:
            for message_id, message in messages:
                last_id = message_id
                # Skip an entry that cannot be read.  Raising would end this
                # read with last_id still before the entry, so every retry
                # would read it again and no later strike would take effect.
                try:
                    if message.get(b"direction") == b"snapshot":
                        self._load_snapshot(message, strikes_in_effect)
                        continue
                    instruction = StrikeInstruction.from_message(message)
                except Exception:
                    logger.warning(
                        "Skipping unreadable strike instruction %r",
                        message_id,
                        exc_info=True,
                    )
                    continue
                if self.update(instruction):
                    self._count(strikes_in_effect, instruction)
                logger.info(
                    "%s %r",
                    ("Striking" if instruction.direction == "strike" else "Restoring"),
                    instruction.call_repr(),
                )

        return last_id, initial_load_complete
