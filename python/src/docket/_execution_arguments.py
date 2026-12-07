"""Bind task caller arguments while preserving positional-only keyword collisions."""

import inspect
from typing import Any


def bind_task_arguments(
    signature: inspect.Signature, args: tuple[Any, ...], kwargs: dict[str, Any]
) -> inspect.BoundArguments:
    """Bind partial arguments, retaining same-named keys in **kwargs."""
    # A keyword matching a positional-only name belongs to **kwargs, not
    # to that parameter. bind_partial may reject it when the slot is absent.
    variadic = next(
        (
            name
            for name, parameter in signature.parameters.items()
            if parameter.kind is inspect.Parameter.VAR_KEYWORD
        ),
        None,
    )
    collisions = {
        name
        for name, parameter in signature.parameters.items()
        if parameter.kind is inspect.Parameter.POSITIONAL_ONLY and name in kwargs
    }
    if variadic is not None and collisions:
        bound = signature.bind_partial(
            *args,
            **{name: value for name, value in kwargs.items() if name not in collisions},
        )
        extras = bound.arguments.get(variadic, {})
        bound.arguments[variadic] = {
            name: value
            for name, value in kwargs.items()
            if name in collisions or name in extras
        }
        return bound
    return signature.bind_partial(*args, **kwargs)
