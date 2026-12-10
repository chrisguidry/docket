"""Bind a task's caller arguments to its parameters."""

import inspect
from typing import Any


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
