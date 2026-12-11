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
    is ``Logged``.  It leaves out the positional arguments past the number of
    parameters, which only ``*items`` can take."""
    parameters = signature.parameters.values()
    logged_parameters = Logged.annotated_parameters(signature)

    # A positional argument never reaches a keyword-only parameter or **kwargs,
    # so the positions from *items onward all take the Logged of *items.
    logged_items = next(
        (
            logged_parameters.get(parameter.name)
            for parameter in parameters
            if parameter.kind is parameter.VAR_POSITIONAL
        ),
        None,
    )
    logged_positions = [
        logged_parameters.get(parameter.name)
        if parameter.kind
        in (parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD)
        else logged_items
        for parameter in parameters
    ]
    arguments = [
        shown_argument(logged, argument) if logged else "..."
        for logged, argument in zip(logged_positions, args)
    ]

    # A keyword named like any other kind of parameter goes into **kwargs, so that
    # parameter's Logged does not cover it.
    logged_keywords = {
        parameter.name: logged_parameters.get(parameter.name)
        for parameter in parameters
        if parameter.kind in (parameter.POSITIONAL_OR_KEYWORD, parameter.KEYWORD_ONLY)
    }
    for name, argument in kwargs.items():
        logged = logged_keywords.get(name)
        shown = shown_argument(logged, argument) if logged else "..."
        arguments.append(f"{name}={shown}")

    return arguments


def shown_argument(logged: Logged, argument: Any) -> str:
    """``logged.format(argument)``, or ``object.__repr__`` when that raises.

    The argument's ``__repr__`` and ``__len__`` are the caller's code.  The worker
    shows the call in log lines before and after the task runs, and outside the
    task's own error handling, so a failure there would stop the worker.
    """
    try:
        return logged.format(argument)
    except Exception:
        return object.__repr__(argument)
