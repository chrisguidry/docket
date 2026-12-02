"""Unpickling a task's arguments, with an AttributeError from the lookup of a
module's class or function told apart from one raised anywhere else.

A pickle names each module and global it needs, and the unpickler imports
them as it reads.  A global missing from its module depends on the process:
another worker, or this one after a deploy, may have it.  An AttributeError
raised elsewhere, such as by an argument's ``__setstate__``, fails the same
way in every process.  An ImportError depends on the process wherever it is
raised, so it passes through unchanged.
"""

from __future__ import annotations

import io
import pickle
from typing import Any


class MissingGlobal(Exception):
    """Unpickling a task's arguments looked up a module's class or function,
    and the lookup raised AttributeError, which is the exception's
    ``__cause__``."""


class _ArgumentsUnpickler(pickle.Unpickler):
    def find_class(self, module: str, name: str) -> Any:
        try:
            return super().find_class(module, name)
        except AttributeError as error:
            raise MissingGlobal(f"{module}.{name}") from error


def loads(data: bytes) -> Any:
    """Unpickle ``data`` as ``cloudpickle.loads`` does, raising
    ``MissingGlobal`` in place of an AttributeError from a global's lookup."""
    return _ArgumentsUnpickler(io.BytesIO(data)).load()
