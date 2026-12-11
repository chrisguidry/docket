"""Reading the text of an exception that a task raised.

An exception's ``__str__`` is the task author's code, and it can raise.  The
worker reads the text after the task has failed, so an error raised there must
not take the place of the task's own failure, and must not stop the worker.
"""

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


def record_exception(span: trace.Span, exception: BaseException) -> None:
    """Record a task's exception on its span.

    A recording span reads ``str(exception)`` itself.  When that raises, the
    span gets the same event with the text from ``exception_message``.
    """
    try:
        span.record_exception(exception)
    except Exception:
        kind = type(exception)
        span.add_event(
            "exception",
            {
                "exception.type": f"{kind.__module__}.{kind.__qualname__}",
                "exception.message": exception_message(exception),
            },
        )
