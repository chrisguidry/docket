"""Reading the text of an exception that a task raised.

An exception's ``__str__`` is the task author's code, and it can raise.  The
worker reads the text after the task has failed, so an error raised there must
not take the place of the task's own failure, and must not stop the worker.
"""

import traceback

from opentelemetry import trace

# The text Python's own traceback prints for such an exception, so the stored
# error matches the logged traceback.
UNREADABLE = "<exception str() failed>"


def exception_message(exception: BaseException) -> str:
    """``str(exception)``, or ``UNREADABLE`` when its ``__str__`` raises."""
    try:
        return str(exception)
    except Exception:
        return UNREADABLE


def escape_surrogates(text: str) -> str:
    """``text`` with each lone surrogate written as a backslash escape.

    ``os.fsdecode`` and the ``surrogateescape`` handler put lone surrogates in
    ordinary text, and UTF-8 cannot encode them for Redis or for a reader of the
    state event.  ``backslashreplace`` writes them as Python's stderr does, so
    the stored error matches the logged traceback.
    """
    return text.encode("utf-8", "backslashreplace").decode("utf-8")


def record_exception(span: trace.Span, exception: BaseException) -> None:
    """Record a task's exception on its span.

    A recording span reads ``str(exception)`` itself.  When that raises, the
    span gets the event that the OpenTelemetry SDK's ``record_exception`` writes,
    with the text from ``exception_message``.  ``traceback`` prints its own
    placeholder for the text, so the stack trace can still be formatted.
    """
    try:
        span.record_exception(exception)
    except Exception:
        kind = type(exception)
        module = kind.__module__
        span.add_event(
            "exception",
            {
                "exception.type": (
                    f"{module}.{kind.__qualname__}"
                    if module and module != "builtins"
                    else kind.__qualname__
                ),
                "exception.message": exception_message(exception),
                "exception.stacktrace": "".join(traceback.format_exception(exception)),
                "exception.escaped": "False",
            },
        )
