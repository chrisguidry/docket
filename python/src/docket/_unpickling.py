"""Unpickling a task's arguments, with an AttributeError from importing a
module or looking up its class or function told apart from one raised
anywhere else.

A pickle names each module and global it needs, and the unpickler imports
them as it reads.  A module whose import fails, or a global missing from its
module, depends on the process: another worker, or this one after a deploy,
may have it.  An AttributeError raised elsewhere, such as by an argument's
``__setstate__``, fails the same way in every process.  An ImportError
depends on the process wherever it is raised, so it passes through
unchanged.
"""

from __future__ import annotations

import io
import pickle
from typing import Any

from cloudpickle.cloudpickle import subimport


class MissingGlobal(Exception):
    """Unpickling a task's arguments imported a module or looked up its class
    or function, and that raised AttributeError, which is the exception's
    ``__cause__``."""


def _subimport(name: str) -> Any:
    # cloudpickle sends a module, such as an argument or one that a function
    # pickled by value refers to, as a call to ``subimport`` with the
    # module's name, so its import runs outside ``find_class``.  The import
    # runs the module's top-level code, which can raise AttributeError.
    try:
        return subimport(name)
    except AttributeError as error:
        raise MissingGlobal(name) from error


class _ArgumentsUnpickler(pickle.Unpickler):
    def find_class(self, module: str, name: str) -> Any:
        try:
            found = super().find_class(module, name)
        except AttributeError as error:
            raise MissingGlobal(f"{module}.{name}") from error
        return _subimport if found is subimport else found


def loads(data: bytes) -> Any:
    """Unpickle ``data`` as ``cloudpickle.loads`` does, raising
    ``MissingGlobal`` in place of an AttributeError from a module's import or
    a global's lookup."""
    return _ArgumentsUnpickler(io.BytesIO(data)).load()
