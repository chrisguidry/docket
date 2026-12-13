import pytest

from conformance.implementations import refusal


@pytest.mark.parametrize("scenario", ["same-key", "retry-after-replace", "chaos"])
def test_a_scenario_on_one_docket_refuses_two_languages(scenario: str):
    message = refusal(scenario, ["python@main", "rust@main"])

    assert message is not None
    assert scenario in message
    assert "python and rust" in message


@pytest.mark.parametrize(
    ("scenario", "names"),
    [
        ("telemetry", ["python@main", "rust@main"]),
        ("operators", ["python@main", "rust@main"]),
        ("chaos", ["python@main", "python@release"]),
        ("same-key", ["rust@main"]),
        ("same-key", ["python@main"]),
    ],
)
def test_other_runs_are_allowed(scenario: str, names: list[str]):
    assert refusal(scenario, names) is None
