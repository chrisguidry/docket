import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider


@pytest.fixture(scope="session")
def tracer_provider() -> TracerProvider:
    """Sets up a "real" TracerProvider so that spans are recorded for the tests.

    OpenTelemetry sets the global provider only once per process, so a second
    provider would record nothing; every module in a worker shares this one."""
    provider = TracerProvider()
    trace.set_tracer_provider(provider)
    return provider
