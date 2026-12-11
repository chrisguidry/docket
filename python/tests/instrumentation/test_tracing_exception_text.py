"""The span of a task that raised an exception whose ``__str__`` raises."""

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import Span, TracerProvider
from opentelemetry.trace import StatusCode

from docket import Docket, Worker
from docket._exception_text import record_exception

pytestmark = pytest.mark.usefixtures("tracer_provider")


class Unprintable(Exception):
    def __str__(self) -> str:
        raise RuntimeError("no text")


class UnprintableWithoutAModule(Unprintable):
    __module__ = ""


class UnprintableKey:
    def __repr__(self) -> str:
        raise RuntimeError("no text")


spans: list[Span] = []


async def raises_unprintable():
    span = trace.get_current_span()
    assert isinstance(span, Span)
    spans.append(span)
    raise Unprintable()


async def test_exception_whose_str_raises_is_recorded_on_the_span(
    docket: Docket, worker: Worker
):
    """A recording span reads the exception's text.  When ``__str__`` raises,
    the span is still ERROR and still carries the exception event."""
    spans.clear()
    await docket.add(raises_unprintable)()
    await worker.run_until_finished()

    (span,) = spans
    assert span.status.status_code == StatusCode.ERROR
    assert span.status.description == "<exception str() failed>"
    assert [event.name for event in span.events] == ["exception"]
    assert span.events[0].attributes
    assert span.events[0].attributes["exception.type"] == (
        f"{Unprintable.__module__}.{Unprintable.__qualname__}"
    )
    assert span.events[0].attributes["exception.message"] == "<exception str() failed>"


async def test_the_exception_event_keeps_the_stacktrace(docket: Docket, worker: Worker):
    """The SDK's own event carries the traceback, which the fallback can still
    format: traceback prints its own placeholder for the text."""
    spans.clear()
    await docket.add(raises_unprintable)()
    await worker.run_until_finished()

    (span,) = spans
    assert span.events[0].attributes
    assert "raises_unprintable" in str(
        span.events[0].attributes.get("exception.stacktrace")
    )
    assert span.events[0].attributes.get("exception.escaped") == "False"


@pytest.mark.parametrize(
    "exception, expected",
    [
        (Unprintable(), f"{Unprintable.__module__}.Unprintable"),
        (KeyError(UnprintableKey()), "KeyError"),
        (UnprintableWithoutAModule(), "UnprintableWithoutAModule"),
    ],
    ids=["module", "builtin", "no-module"],
)
def test_the_exception_event_names_the_type_like_the_sdk(
    tracer_provider: TracerProvider, exception: Exception, expected: str
):
    """The SDK names a builtin, or a type whose ``__module__`` is empty, by its
    qualname alone.  str(KeyError(key)) is repr(key), so a builtin exception
    can take the fallback too."""
    with tracer_provider.get_tracer(__name__).start_as_current_span("task") as span:
        record_exception(span, exception)

    assert isinstance(span, Span)
    assert span.events[0].attributes
    assert span.events[0].attributes["exception.type"] == expected
