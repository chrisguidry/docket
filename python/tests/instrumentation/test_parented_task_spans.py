"""Tests for parent_task_spans: task spans that join the trace that
scheduled them, instead of starting their own and linking back."""

import asyncio
from datetime import timedelta

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import Span

from docket import Docket, Perpetual, Worker
from docket.dependencies import Retry

pytestmark = pytest.mark.usefixtures("tracer_provider")

tracer = trace.get_tracer(__name__)


async def test_task_spans_can_be_parented_to_the_originating_span(docket: Docket):
    """With parent_task_spans, the task span joins the trace that scheduled it."""
    captured: list[Span] = []

    async def the_task():
        span = trace.get_current_span()
        assert isinstance(span, Span)
        captured.append(span)

    with tracer.start_as_current_span("originating_span") as originating_span:
        await docket.add(the_task)()

    assert isinstance(originating_span, Span)
    assert originating_span.context

    async with Worker(docket, parent_task_spans=True) as worker:
        with tracer.start_as_current_span("worker_loop") as worker_span:
            await worker.run_until_finished()

    (task_span,) = captured
    assert task_span.context
    assert task_span.parent

    assert task_span.context.trace_id == originating_span.context.trace_id
    assert task_span.context.trace_id != worker_span.get_span_context().trace_id
    assert task_span.parent.trace_id == originating_span.context.trace_id
    assert task_span.parent.is_remote

    (link,) = task_span.links
    assert link.context.span_id == task_span.parent.span_id


async def test_parented_retries_nest_under_the_attempt_that_failed(docket: Docket):
    """Each retry is rescheduled from inside the failed attempt, so with
    parent_task_spans every attempt stays in the scheduling trace as a child of
    the attempt before it."""
    captured: list[Span] = []

    async def the_failing_task(retry: Retry = Retry(attempts=3)):
        span = trace.get_current_span()
        assert isinstance(span, Span)
        captured.append(span)
        raise ValueError("fail")

    with tracer.start_as_current_span("originating_span") as originating_span:
        await docket.add(the_failing_task)()

    async with Worker(docket, parent_task_spans=True) as worker:
        await worker.run_until_finished()

    first, second, third = captured
    trace_id = originating_span.get_span_context().trace_id
    assert {span.get_span_context().trace_id for span in captured} == {trace_id}
    assert second.parent and second.parent.span_id == first.get_span_context().span_id
    assert third.parent and third.parent.span_id == second.get_span_context().span_id


async def test_parented_perpetual_task_parents_only_its_first_run(docket: Docket):
    """A perpetual task's later runs are not scheduled from a traced span, so
    each starts its own trace instead of growing the scheduling trace forever."""
    captured: list[Span] = []

    async def the_perpetual_task(
        perpetual: Perpetual = Perpetual(every=timedelta(milliseconds=10)),
    ):
        span = trace.get_current_span()
        assert isinstance(span, Span)
        captured.append(span)
        if len(captured) == 3:
            perpetual.cancel()

    with tracer.start_as_current_span("originating_span") as originating_span:
        await docket.add(the_perpetual_task)()

    async with Worker(docket, parent_task_spans=True) as worker:
        await worker.run_until_finished()

    first, *later = captured
    trace_id = originating_span.get_span_context().trace_id
    assert first.get_span_context().trace_id == trace_id
    for span in later:
        assert span.parent is None
        assert span.get_span_context().trace_id != trace_id


async def test_parented_perpetual_task_slower_than_its_interval_starts_new_traces(
    docket: Docket,
):
    """A run that takes longer than `every` reschedules straight onto the
    stream rather than parking, and its later runs still start their own
    traces."""
    captured: list[Span] = []

    async def the_slow_perpetual_task(
        perpetual: Perpetual = Perpetual(every=timedelta(milliseconds=10)),
    ):
        span = trace.get_current_span()
        assert isinstance(span, Span)
        captured.append(span)
        await asyncio.sleep(0.02)
        if len(captured) == 3:
            perpetual.cancel()

    with tracer.start_as_current_span("originating_span") as originating_span:
        await docket.add(the_slow_perpetual_task)()

    async with Worker(docket, parent_task_spans=True) as worker:
        await worker.run_until_finished()

    first, *later = captured
    trace_id = originating_span.get_span_context().trace_id
    assert first.get_span_context().trace_id == trace_id
    for span in later:
        assert span.parent is None
        assert span.get_span_context().trace_id != trace_id
