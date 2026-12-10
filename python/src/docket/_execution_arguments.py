"""Bind a task's caller arguments to its parameters, and show them in logs."""

import inspect
from typing import Any

from .annotations import Logged


def bind_task_arguments(
    signature: inspect.Signature, args: tuple[Any, ...], kwargs: dict[str, Any]
) -> inspect.BoundArguments:
    """Bind partial arguments as a call would.

    A keyword that matches a positional-only name belongs to ``**kwargs``.  When
    that parameter has no value yet, ``bind_partial`` accepts the keyword on some
    Python versions and rejects it on others, so it never sees one here.
    """
    parameters = signature.parameters
    collisions = {
        name
        for name in kwargs
        if name in parameters
        and parameters[name].kind is inspect.Parameter.POSITIONAL_ONLY
    }
    if not collisions:
        return signature.bind_partial(*args, **kwargs)

    *_, last = parameters.values()
    if last.kind is not inspect.Parameter.VAR_KEYWORD:
        names = ", ".join(sorted(collisions))
        raise TypeError(f"positional-only arguments passed as keywords: {names}")

    bound = signature.bind_partial(
        *args,
        **{name: value for name, value in kwargs.items() if name not in collisions},
    )
    extras = collisions | bound.arguments.get(last.name, {}).keys()
    bound.arguments[last.name] = {
        name: value for name, value in kwargs.items() if name in extras
    }
    return bound


def shown_arguments(
    signature: inspect.Signature, args: tuple[Any, ...], kwargs: dict[str, Any]
) -> list[str]:
    """Return each argument as a log line shows it: ``...`` unless its parameter
    is ``Logged``."""
    arguments: list[str] = []
    logged_parameters = Logged.annotated_parameters(signature)
    parameter_names = list(signature.parameters.keys())

    for i, argument in enumerate(args[: len(parameter_names)]):
        parameter_name = parameter_names[i]
        if logged := logged_parameters.get(parameter_name):
            arguments.append(logged.format(argument))
        else:
            arguments.append("...")

    for parameter_name, argument in kwargs.items():
        logged = logged_parameters.get(parameter_name)
        # A keyword named like a positional-only parameter goes to **kwargs, so
        # that parameter's Logged does not cover it.
        if (
            logged
            and signature.parameters[parameter_name].kind
            is not inspect.Parameter.POSITIONAL_ONLY
        ):
            arguments.append(f"{parameter_name}={logged.format(argument)}")
        else:
            arguments.append(f"{parameter_name}=...")

    return arguments
