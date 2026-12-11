"""The span of a task that raised an exception whose ``__str__`` raises."""

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import Span
from opentelemetry.trace import StatusCode

from docket import Docket, Worker

pytestmark = pytest.mark.usefixtures("tracer_provider")


async def test_exception_whose_str_raises_is_recorded_on_the_span(
    docket: Docket, worker: Worker
):
    """A recording span reads the exception's text.  When ``__str__`` raises,
    the span is still ERROR and still carries the exception event."""
    captured: list[Span] = []

    class Unprintable(Exception):
        def __str__(self) -> str:
            raise RuntimeError("no text")

    async def the_failing_task():
        span = trace.get_current_span()
        assert isinstance(span, Span)
        captured.append(span)
        raise Unprintable()

    await docket.add(the_failing_task)()
    await worker.run_until_finished()

    (span,) = captured
    assert span.status.status_code == StatusCode.ERROR
    assert span.status.description == "<exception str() failed>"
    assert [event.name for event in span.events] == ["exception"]
    assert span.events[0].attributes
    assert span.events[0].attributes["exception.type"] == (
        f"{Unprintable.__module__}.{Unprintable.__qualname__}"
    )
    assert span.events[0].attributes["exception.message"] == "<exception str() failed>"
