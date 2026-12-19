import decimal
import os
from datetime import timedelta
from typing import Any
from uuid import UUID

import pytest
from docket.cli import interpret_python_value
from docket.docket import Docket

from tests.cli.run import run_cli
from tests.conftest import wait_until

# Skip CLI tests when using memory backend since CLI rejects memory:// URLs
pytestmark = pytest.mark.skipif(
    os.environ.get("REDIS_VERSION") == "memory",
    reason="CLI commands require a persistent Redis backend",
)


async def test_strikes_stops_waiting_for_an_unreachable_server():
    result = await run_cli("strikes", "--url", "redis://127.0.0.1:1", timeout=20)
    assert result.exit_code != 0
    assert "Timed out loading strikes" in result.output


async def test_list_and_reset_strikes(docket: Docket):
    await docket.strike("charge")
    await docket.strike("charge", "customer", "==", 7)
    await docket.strike(None, "customer", "==", 8)
    options = ("--url", docket.url, "--docket", docket.name)
    listing = await run_cli("strikes", *options)
    assert listing.exit_code == 0, listing.output
    assert "charge(* == *)" in listing.output
    assert "charge(customer == 7)" in listing.output
    assert "*(customer == 8)" in listing.output
    reset = await run_cli("strikes", "--reset", *options)
    assert reset.exit_code == 0, reset.output
    assert "Restored 3 strikes" in reset.output
    empty = await run_cli("strikes", *options)
    assert "No active strikes" in empty.output
    await wait_until(lambda: not docket.strike_list.is_stricken({"customer": 8}))


async def test_strike(docket: Docket):
    """Should strike a task"""
    result = await run_cli(
        "strike",
        "--url",
        docket.url,
        "--docket",
        docket.name,
        "example_task",
        "some_parameter",
        "==",
        "some_value",
    )

    assert result.exit_code == 0, result.output

    assert "Striking example_task some_parameter == 'some_value'" in result.output

    await wait_until(
        lambda: "example_task" in docket.strike_list.task_strikes,
        description="example_task strike to propagate via CLI",
    )


async def test_restore(docket: Docket):
    """Should restore a task"""
    await docket.strike("example_task", "some_parameter", "==", "some_value")
    assert "example_task" in docket.strike_list.task_strikes

    result = await run_cli(
        "restore",
        "--url",
        docket.url,
        "--docket",
        docket.name,
        "example_task",
        "some_parameter",
        "==",
        "some_value",
    )

    assert result.exit_code == 0, result.output

    assert "Restoring example_task some_parameter == 'some_value'" in result.output

    await wait_until(
        lambda: "example_task" not in docket.strike_list.task_strikes,
        description="example_task restore to propagate via CLI",
    )


async def test_task_only_strike(docket: Docket):
    """Should strike a task without specifying parameter conditions"""
    result = await run_cli(
        "strike",
        "--url",
        docket.url,
        "--docket",
        docket.name,
        "example_task",
    )

    assert result.exit_code == 0, result.output
    assert "Striking example_task" in result.output

    await wait_until(
        lambda: "example_task" in docket.strike_list.task_strikes,
        description="example_task strike to propagate via CLI",
    )


async def test_task_only_restore(docket: Docket):
    """Should restore a task without specifying parameter conditions"""
    await docket.strike("example_task")

    result = await run_cli(
        "restore",
        "--url",
        docket.url,
        "--docket",
        docket.name,
        "example_task",
    )

    assert result.exit_code == 0, result.output
    assert "Restoring example_task" in result.output

    await wait_until(
        lambda: "example_task" not in docket.strike_list.task_strikes,
        description="example_task restore to propagate via CLI",
    )


async def test_parameter_only_strike(docket: Docket):
    """Should strike tasks with matching parameter conditions regardless of task name"""
    result = await run_cli(
        "strike",
        "--url",
        docket.url,
        "--docket",
        docket.name,
        "",
        "some_parameter",
        "==",
        "some_value",
    )

    assert result.exit_code == 0, result.output
    assert "Striking (all tasks) some_parameter == 'some_value'" in result.output

    await wait_until(
        lambda: "some_parameter" in docket.strike_list.parameter_strikes,
        description="some_parameter strike to propagate via CLI",
    )

    parameter_strikes = docket.strike_list.parameter_strikes["some_parameter"]
    assert ("==", "some_value") in parameter_strikes


async def test_parameter_only_restore(docket: Docket):
    """Should restore tasks with matching parameter conditions regardless of task
    name"""
    await docket.strike("", "some_parameter", "==", "some_value")

    result = await run_cli(
        "restore",
        "--url",
        docket.url,
        "--docket",
        docket.name,
        "",
        "some_parameter",
        "==",
        "some_value",
    )

    assert result.exit_code == 0, result.output
    assert "Restoring (all tasks) some_parameter == 'some_value'" in result.output

    await wait_until(
        lambda: "some_parameter" not in docket.strike_list.parameter_strikes,
        description="some_parameter restore to propagate via CLI",
    )


@pytest.mark.parametrize("operation", ["strike", "restore"])
async def test_strike_with_no_function_or_parameter(docket: Docket, operation: str):
    """Should fail when neither function nor parameter is provided"""
    result = await run_cli(
        operation,
        "--url",
        docket.url,
        "--docket",
        docket.name,
        "",
    )

    assert result.exit_code != 0, result.output


@pytest.mark.parametrize(
    "input_value,expected_result",
    [
        (None, None),
        ("hello", "hello"),
        (":42", "42"),
        ("str:hello", "hello"),
        # The value may contain colons of its own; only the first colon
        # separates it from the type hint.
        ("str:12:30", "12:30"),
        ("str:hello:world", "hello:world"),
        ("int:42", 42),
        ("float:3.14", 3.14),
        ("decimal.Decimal:3.14", decimal.Decimal("3.14")),
        ("bool:True", True),
        ("bool:False", False),
        ("datetime.timedelta:10", timedelta(seconds=10)),
        (
            "uuid.UUID:123e4567-e89b-12d3-a456-426614174000",
            UUID("123e4567-e89b-12d3-a456-426614174000"),
        ),
    ],
)
def test_interpret_python_value(input_value: str | None, expected_result: Any):
    """Should interpret Python values correctly from strings"""
    result = interpret_python_value(input_value)
    assert result == expected_result


@pytest.mark.parametrize(
    "input_value",
    [
        "12:30",  # a plain string with a colon needs the str: hint
        "nosuchtype:42",
        "nosuchmodule.Thing:42",
    ],
)
def test_interpret_python_value_unknown_type(input_value: str):
    """An unknown type hint should say how to write the value instead"""
    with pytest.raises(ValueError, match="Unknown type"):
        interpret_python_value(input_value)


@pytest.mark.parametrize("input_value", ["bool:yes", "bool:1", "bool:"])
def test_interpret_python_value_invalid_bool(input_value: str):
    """A bool value other than true/false should not silently become False"""
    with pytest.raises(ValueError, match="Invalid bool value"):
        interpret_python_value(input_value)
