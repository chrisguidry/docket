"""The redis-py connection class for each transport Docket uses."""

import functools
from typing import Any, TypeVar, cast

from redis.asyncio.connection import AbstractConnection
from redis.exceptions import ResponseError

from ._cancellation import KeepsCancels


def without_repeated_arguments(error: BaseException) -> str:
    """``error``'s message without the arguments that Redis repeats when it
    doesn't know a command.  A server without HELLO repeats HELLO's, and with
    a credential provider those are the username and password."""
    return str(error).split(", with args beginning with")[0]


class DocketConnection(KeepsCancels):
    """Keep cancellation on sends and remove echoed credentials on reads."""

    async def read_response(self, *args: Any, **kwargs: Any) -> Any:
        try:
            return await super().read_response(*args, **kwargs)
        except ResponseError as error:
            # redis-py can chain a failed HELLO into a later error during
            # RESP2 fallback or cluster discovery. Clean the original before
            # either can keep it in a traceback.
            message = without_repeated_arguments(error)
            if message != str(error):
                error.args = (message,)
            raise


C = TypeVar("C", bound=AbstractConnection)


@functools.cache
def docket_connection(connection_class: type[C]) -> type[C]:
    """Apply Docket's send and read behavior to redis-py's chosen transport."""
    name = f"Docket{connection_class.__name__}"
    return cast("type[C]", type(name, (DocketConnection, connection_class), {}))
