# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""What the recursive deletions share: their action's state, and what they yield.

`_Deletion` is the `glob.PathAction` both `tree.rm._tree_rm` and
`flat.rm._flat_rm` build on: the operation's state counted, and each event
mapped to what the operation yields. `_check_found` raises for a deletion,
copy or move that matched nothing, as fsspec's methods raise.

This module depends on `glob` and `operation`.
"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast

from .glob import PathAction

if TYPE_CHECKING:
    from fsspec_alt_strategies.states import RmState

    from .handler import StorageHandler
    from .operation import Operation

__all__: list[str] = []


def _check_found(op: Operation[Any, Any], found: bool, path: Any) -> None:
    """Raise FileNotFoundError if nothing matched was found, as fsspec does, unless an error may have hidden it."""
    if not found and not op.state.errors and not op.cancelling():
        raise FileNotFoundError(path)


class _Deletion(PathAction):
    """What both deletions share: the operation's state, and what it yields of each event.

    A matched path is deleted, with all below it, and one only on the way to
    the matches is kept. Each deletion's event is ``("deleted", path,
    is_directory)`` or ``(entry, error)``, which `map_event` turns into what
    the operation yields.
    """

    def __init__(
        self,
        emit_event: Any,
        op: Operation[str, RmState],
        handler: StorageHandler,
        roots: set[str],
    ) -> None:
        super().__init__(emit_event)
        self.op = op
        self.handler = handler
        # The trees' roots, made from the paths given, not listed: their
        # entries prove nothing exists. A root missing is the task's to tell,
        # by its own missing_raises.
        self.roots = roots
        # Whether any path matched was found: none raises, as with fsspec's rm.
        self.found = False

    def map_event(self, event: Any) -> str | Exception:
        """What the operation yields of an event: the path deleted, or the error, its state counting it."""
        op = self.op
        state = op.state
        if event[0] == "deleted":
            op.state = replace(state, current=event[1])  # Counted as done: see counted.
            return cast("str", event[1])
        entry, error = event
        op.state = replace(
            state, current=self.handler.trim(entry["name"]), errors=state.errors + 1
        )
        return cast("Exception", error)

    def count_found(self, count: int) -> None:
        """Count files found in the state."""
        state = self.op.state
        self.op.state = replace(state, files_found=state.files_found + count)

    def counted(self, *, files: int = 0, directories: int = 0) -> None:
        """Count paths deleted in the state, as they are: whether yielded or not, e.g. once closed."""
        state = self.op.state
        self.op.state = replace(
            state,
            files_deleted=state.files_deleted + files,
            directories_deleted=(state.directories_deleted or 0) + directories,
        )
