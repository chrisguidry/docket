"""Unpickling a task's arguments, with a module or class that this process
cannot import told apart from every other unpickling error.

A pickle names each module and class it needs, and the unpickler imports
them as it reads.  A missing module or class depends on the process: another
worker, or this one after a deploy, may import it.  Any other error, such as
one that an argument's ``__setstate__`` raises, fails the same way in every
process, whatever its type.
"""

from __future__ import annotations

import io
import pickle
from typing import Any

from cloudpickle.cloudpickle import subimport


class UnimportableArguments(Exception):
    """Unpickling a task's arguments needed a module or class that this
    process cannot import.  The ImportError or AttributeError of that lookup
    is the exception's ``__cause__``."""


def _subimport(name: str) -> Any:
    # cloudpickle sends a module, such as one that a function pickled by
    # value refers to, as a call to ``subimport`` with the module's name, so
    # its import runs outside ``find_class``.
    try:
        return subimport(name)
    except (ImportError, AttributeError) as error:
        raise UnimportableArguments(name) from error


class _ArgumentsUnpickler(pickle.Unpickler):
    def find_class(self, module: str, name: str) -> Any:
        try:
            found = super().find_class(module, name)
        except (ImportError, AttributeError) as error:
            raise UnimportableArguments(f"{module}.{name}") from error
        return _subimport if found is subimport else found


def loads(data: bytes) -> Any:
    """Unpickle ``data`` as ``cloudpickle.loads`` does, raising
    ``UnimportableArguments`` when it needs a module or class that this
    process cannot import."""
    return _ArgumentsUnpickler(io.BytesIO(data)).load()
