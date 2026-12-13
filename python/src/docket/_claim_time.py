"""Start times for claims that tell one claim from the next."""

import threading
from datetime import datetime, timedelta, timezone

_lock = threading.Lock()
_last: datetime | None = None


def claim_started_at() -> str:
    """Return the current UTC time as an ISO string, later than the last one.

    A hand-back gives a delivery back only when the runs hash still holds the
    worker name and start time of the claim that is handing it back.  Workers
    in one process can share a name, so two claims of a task there must never
    write the same start time.  The system clock can return the same time
    twice: on Windows before Python 3.13 it advances about every 15
    milliseconds.  When it does, this returns the last time plus one
    microsecond.
    """
    global _last
    with _lock:
        now = datetime.now(timezone.utc)
        if _last is not None and now <= _last:
            now = _last + timedelta(microseconds=1)
        _last = now
        return now.isoformat()
