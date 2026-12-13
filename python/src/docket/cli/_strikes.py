"""Issue, inspect and lift strikes from the command line."""

import asyncio
from typing import Annotated

import typer

from docket.cli._support import (
    handle_strike_wildcard,
    interpret_python_value,
    validate_url,
)
from docket.docket import Docket
from docket.strikelist import Operator


def strike(
    function: Annotated[
        str,
        typer.Argument(
            help="The function to strike",
            callback=handle_strike_wildcard,
        ),
    ] = "*",
    parameter: Annotated[
        str,
        typer.Argument(
            help="The parameter to strike",
            callback=handle_strike_wildcard,
        ),
    ] = "*",
    operator: Annotated[
        Operator,
        typer.Argument(
            help="The operator to compare the value against",
        ),
    ] = Operator.EQUAL,
    value: Annotated[
        str | None,
        typer.Argument(
            help="The value to strike from the docket",
        ),
    ] = None,
    docket_: Annotated[
        str,
        typer.Option(
            "--docket",
            help="The name of the docket",
            envvar="DOCKET_NAME",
        ),
    ] = "docket",
    url: Annotated[
        str,
        typer.Option(
            help="The URL of the Redis server",
            envvar="DOCKET_URL",
            callback=validate_url,
        ),
    ] = "redis://localhost:6379/0",
) -> None:
    if not function and not parameter:
        raise typer.BadParameter(
            message="Must provide either a function and/or a parameter",
        )

    value_ = interpret_python_value(value)
    if parameter:
        function_name = f"{function or '(all tasks)'}"
        print(f"Striking {function_name} {parameter} {operator.value} {value_!r}")
    else:
        print(f"Striking {function}")

    async def run() -> None:
        async with Docket(name=docket_, url=url) as docket:
            await docket.strike(function, parameter, operator, value_)

    asyncio.run(run())


def restore(
    function: Annotated[
        str,
        typer.Argument(
            help="The function to restore",
            callback=handle_strike_wildcard,
        ),
    ] = "*",
    parameter: Annotated[
        str,
        typer.Argument(
            help="The parameter to restore",
            callback=handle_strike_wildcard,
        ),
    ] = "*",
    operator: Annotated[
        Operator,
        typer.Argument(
            help="The operator to compare the value against",
        ),
    ] = Operator.EQUAL,
    value: Annotated[
        str | None,
        typer.Argument(
            help="The value to restore to the docket",
        ),
    ] = None,
    docket_: Annotated[
        str,
        typer.Option(
            "--docket",
            help="The name of the docket",
            envvar="DOCKET_NAME",
        ),
    ] = "docket",
    url: Annotated[
        str,
        typer.Option(
            help="The URL of the Redis server",
            envvar="DOCKET_URL",
            callback=validate_url,
        ),
    ] = "redis://localhost:6379/0",
) -> None:
    if not function and not parameter:
        raise typer.BadParameter(
            message="Must provide either a function and/or a parameter",
        )

    value_ = interpret_python_value(value)
    if parameter:
        function_name = f"{function or '(all tasks)'}"
        print(f"Restoring {function_name} {parameter} {operator.value} {value_!r}")
    else:
        print(f"Restoring {function}")

    async def run() -> None:
        async with Docket(name=docket_, url=url) as docket:
            await docket.restore(function, parameter, operator, value_)

    asyncio.run(run())


def strikes(
    docket_: Annotated[str, typer.Option("--docket", envvar="DOCKET_NAME")] = "docket",
    url: Annotated[
        str, typer.Option(envvar="DOCKET_URL", callback=validate_url)
    ] = "redis://localhost:6379/0",
    reset: Annotated[
        bool, typer.Option("--reset", help="Restore each listed strike.")
    ] = False,
) -> None:
    async def run() -> None:
        async with Docket(name=docket_, url=url) as docket:
            # A worker keeps retrying Redis. An operator needs a failure
            # instead of an incomplete list or a reset of only some rules.
            try:
                async with asyncio.timeout(10):
                    await docket.wait_for_strikes_loaded()
            except TimeoutError:
                typer.echo("Timed out loading strikes after 10 seconds", err=True)
                raise typer.Exit(1) from None
            rules = docket.strike_list.active()
            if reset:
                for rule in rules:
                    await docket.restore(
                        rule.function, rule.parameter, rule.operator, rule.value
                    )
                print(f"Restored {len(rules)} strikes")
            else:
                print(
                    "\n".join(sorted(rule.call_repr() for rule in rules))
                    or "No active strikes"
                )

    asyncio.run(run())
