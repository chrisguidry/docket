"""docket_strikes_in_effect counts the rules in force, not the instructions."""

from collections import Counter
from unittest.mock import Mock

import pytest
from docket import Docket

from tests.conftest import wait_until


@pytest.fixture
def in_effect(monkeypatch: pytest.MonkeyPatch) -> Counter[str]:
    """The metric's value for each struck task or parameter value."""
    values: Counter[str] = Counter()

    def add(change: int, labels: dict[str, str]) -> None:
        values[labels.get("docket.value") or labels["docket.task"]] += change

    monkeypatch.setattr(
        "docket.instrumentation.STRIKES_IN_EFFECT.add", Mock(side_effect=add)
    )
    return values


async def test_repeated_instructions_count_one_rule(
    docket: Docket, in_effect: Counter[str]
):
    await docket.strike("charge")
    await docket.strike("charge")
    await docket.strike("first")
    await wait_until(lambda: in_effect["first"] == 1)
    assert in_effect["charge"] == 1

    await docket.restore("charge")
    await docket.restore("charge")
    await docket.strike("second")
    await wait_until(lambda: in_effect["second"] == 1)
    assert in_effect["charge"] == 0


async def test_a_strike_that_cannot_apply_is_not_counted(
    docket: Docket, in_effect: Counter[str]
):
    await docket.strike("charge", "customers", "==", [7])  # ty: ignore[invalid-argument-type]
    await docket.strike("charge", "customer", "==", 7)
    await wait_until(lambda: in_effect["7"] == 1)
    assert in_effect["[7]"] == 0


async def test_a_closed_docket_counts_no_strikes(
    docket: Docket, in_effect: Counter[str]
):
    await docket.strike("charge")
    await wait_until(lambda: in_effect["charge"] == 1)

    for _ in range(2):
        async with Docket(docket.name, docket.url) as reader:
            await reader.wait_for_strikes_loaded()
            assert in_effect["charge"] == 2
        assert in_effect["charge"] == 1
