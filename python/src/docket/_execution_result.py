"""Reading what a finished task returned or raised from the result storage."""

import asyncio
import base64
from datetime import datetime
from typing import Any

import cloudpickle
from key_value.aio.protocols.key_value import AsyncKeyValue

# The least time, in seconds, to allow for reading a result.  The task has
# finished, so a caller whose deadline has passed, or is about to, still gets
# the result from a storage that answers.
MINIMUM_READ_TIME = 1.0


async def read_outcome(
    storage: AsyncKeyValue, key: str, result_key: str, deadline: datetime | None
) -> Any:
    """The value or the exception stored for the execution ``key``, or None if
    nothing is stored.

    Raises TimeoutError if the storage doesn't answer by ``deadline``, or within
    ``MINIMUM_READ_TIME`` if that is later.  An error that the storage raises
    itself, including a TimeoutError, is not changed.
    """
    limit = None
    if deadline is not None:
        remaining = deadline - datetime.now(deadline.tzinfo)
        limit = max(remaining.total_seconds(), MINIMUM_READ_TIME)
    try:
        async with asyncio.timeout(limit) as reading:
            stored = await storage.get(result_key)
    except TimeoutError:
        if not reading.expired():
            raise
        raise TimeoutError(f"Timeout reading the result of execution {key}")
    if stored is None or "data" not in stored:
        return None
    return cloudpickle.loads(base64.b64decode(stored["data"]))
