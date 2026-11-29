# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""A recursive delete that walks the tree and deletes while it walks, for a storage whose directories are real.

`_tree_rm` is an alternative to fsspec's recursive ``_rm``. fsspec's lists the
whole tree first, then deletes each path. `_tree_rm` deletes in
`common.tree`'s traversal's map-reduce: each file as its directory's listing
finds it, and each directory in its reduce, once all below it is gone. The
traversal's order is the deletion's, and its parallelism too. `flat.rm`'s
`_flat_rm` is the one for object stores.

This module depends on `glob` and `walk`, and `glob`, `operation`, `paths`,
`rm` and `tree` of `common`.
"""

from __future__ import annotations

from contextlib import aclosing
from glob import has_magic
from typing import TYPE_CHECKING, Any

from fsspec_alt_strategies.states import RmState

from ..common.glob import VisitDirectory
from ..common.operation import Operation
from ..common.paths import _check_maxdepth
from ..common.patterns import _search_roots
from ..common.rm import _check_found, _Deletion
from ..common.tree import TreeTraversal, _write
from .walk import _MAX_RUNNING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence

    from ..common.handler import Entry, StoragePath
    from .handler import TreeFileOperationHandler

__all__: list[str] = []


def _tree_rm(
    handler: TreeFileOperationHandler,
    path: StoragePath | Sequence[StoragePath],
    *,
    maxdepth: int | None = None,
    ils_kwargs: dict[str, Any] | None = None,
    max_running: int = _MAX_RUNNING,
) -> Operation[str, RmState]:
    """Delete a directory and everything in it, on a storage whose directories are real.

    The tree is listed a directory per ``ils``, several at once, never by
    ``ils_recursive``: so the deletions run as parallel as the listings. It is
    deleted as it is listed: each file by ``rm_file`` as its directory's listing finds it,
    and each directory by ``rm_dir`` once all below it is gone. So the
    deletions start after the first listing, as many at once as the limit
    lets them, and the deepest directories go first. A directory with
    anything in it that failed is kept, and so is each above it.

    It wins over fsspec's ``_rm`` on storages that list one directory per
    request and have no recursive delete of their own, such as local disks,
    SFTP or Databricks volumes. It also keeps going past a failure, and
    reports each. On an object store it is correct, but sends an ``rm_dir``
    per directory, and deletes no keys in batches: `_flat_rm` wins there.

    With the profile's ``deletes_directories=True``, each root is deleted
    whole by one ``rm_tree``, with no walk, concurrently, under the same limit
    and cancelling. A root whose deletion fails yields the error, and is
    kept. A root deleted whole is yielded once, and counted as a directory:
    what was in it is neither listed, yielded nor counted. ``rm_tree`` is not
    used with ``maxdepth``, as it would delete what is deeper.

    It yields each file and directory once deleted, and the error of each
    directory that failed to list or path that failed to be deleted, as the
    storage raised it: the state's ``current`` is then its path. A file
    found already gone is deleted: it is yielded. A directory found already
    gone is not.

    A glob pattern deletes each path it matches, and all in it, as fsspec's
    ``_rm`` with ``recursive=True`` does. So does a list of paths and
    patterns. They are matched as `_tree_glob` matches them, in the same
    traversal that deletes: each directory is listed once, and the deletions
    start with the first match. A literal path missing in a list matches
    nothing, as fsspec's ``_expand_path`` leaves it out.

    With ``maxdepth``, it deletes what fsspec's ``_rm`` deletes with it: the
    paths at most ``maxdepth`` levels below ``path``, or below a pattern's
    matches one level less, then ``path`` itself. Directories deeper are not
    listed. A directory at the limit is found but not listed, so it is deleted
    by one ``rm_dir``, as fsspec deletes each path it finds. One with
    anything in it then fails, and the directories above it are kept.

    Once cancelled, it starts no new listing or deletion, and yields the
    outcomes of the deletions already sent. Closed, it waits for those
    deletions without yielding them, as their outcome would otherwise be
    unknown. Iterating it raises FileNotFoundError if ``path`` does not exist,
    or matches nothing, and a root's other failure to list.

    Requests: as `_tree_walk` lists bottom up, per root, then one ``rm_file``
    per file and one ``rm_dir`` per directory, each holding a permit of the
    handler's ``operation_limit``. Patterns, or a list, list the directories
    on the way to their matches too, as `_tree_glob` does. With
    ``deletes_directories``, a root costs one
    ``rm_tree`` instead. ``rm_dir`` is the handler's ``rmdir``: its
    FileNotFoundError counts as deleted.

    ``path`` is the directory deleted from ``handler``, as its ``ils`` takes
    it. A file is deleted alone. ``maxdepth`` of 1 deletes only what is in
    ``path``, and ``path`` if it is then empty. ``ils_kwargs`` go to each
    ``ils``, a pattern's glob's too. ``max_running`` bounds the directories in
    flight.

    The operation yields each path deleted, or an error, and its state is an
    `RmState`. The call raises ValueError if ``maxdepth`` is less than 1.
    """
    _check_maxdepth(maxdepth)
    single = isinstance(path, str) and not has_magic(path)

    async def run(op: Operation[str, RmState]) -> AsyncGenerator[str | Exception]:
        await handler.open()
        engine = TreeTraversal(max_running=max_running, split=handler.segments)
        op._on_cancel = engine.cancel
        roots = _search_roots(handler, path, maxdepth=maxdepth)
        deletion = _TreeDeletion(
            engine._emit_event,
            op,
            handler,
            {root for root, _ in roots},
            # rm_tree would delete what is deeper than maxdepth.
            use_rm_tree=maxdepth is None
            and handler.profile.deletes_directories is True,
        )
        # Each match takes all below it, maxdepth counted from it.
        tasks = [
            VisitDirectory(
                engine,
                {"name": root, "type": "directory"},
                deletion,
                handler,
                patterns=group,
                maxdepth=maxdepth,
                expand=True,
                missing_raises=single,
                ils_kwargs=ils_kwargs,
            )
            for root, group in roots
        ]
        events = engine.events(tasks)
        async with aclosing(events):
            async for event in events:
                yield deletion.map_event(event)
        _check_found(op, deletion.found, path)

    return Operation(run, RmState(directories_deleted=0))


class _TreeDeletion(_Deletion):
    """`_tree_rm`'s map-reduce, which deletes: each file in its reduce, and each directory after all below it.

    Each outcome is emitted as the traversal's event as its request ends. A
    directory's value is whether all below it is gone: False keeps it, and
    each above it.
    """

    handler: TreeFileOperationHandler

    def __init__(
        self,
        emit_event: Any,
        op: Operation[str, RmState],
        handler: TreeFileOperationHandler,
        roots: set[str],
        *,
        use_rm_tree: bool,
    ) -> None:
        super().__init__(emit_event, op, handler, roots)
        # Each directory deleted whole by one rm_tree, unlisted: so only roots are.
        self.use_rm_tree = use_rm_tree

    def descends(self, entry: Entry, value: Any) -> bool:
        return not (self.use_rm_tree and value)

    async def map(self, entry: Entry, match: bool, parent_value: Any) -> Any:
        return match  # Deleted, with all below it: else only on the way.

    async def failed(self, entry: Entry) -> Any:
        return False  # Kept, with all in it.

    async def reduce(
        self, entry: Entry, match: bool, value: Any, values: AsyncGenerator[Any]
    ) -> Any:
        if not match:
            async for _ in values:
                pass
            return None  # Only on the way to the matches: kept.
        if entry["type"] != "directory":
            self.count_found(1)
            return await self.emitted(await self.delete_file(entry))
        if self.use_rm_tree:
            return await self.delete_tree(entry)
        gone = True
        async for below in values:
            gone &= below is True
        if not gone:
            return False  # Kept, with what stayed in it.
        return await self.emitted(
            await self.delete(self.handler.rmdir, entry, directory=True)
        )

    async def delete_file(self, entry: Entry) -> Any:
        """Delete a file by ``rm_file``: its outcome, as `_delete` gives it."""
        return await self.delete(self.handler.rm_file, entry, directory=False)

    async def delete_tree(self, entry: Entry) -> bool:
        """Delete a directory whole, by one ``rm_tree``: whether it is gone.

        A root found missing raises FileNotFoundError, as its listing would
        have: its task raises it, or matches nothing, as its
        ``missing_raises`` says.
        """
        outcome = await self.delete(self.handler.rm_tree, entry, directory=True)
        if outcome == () and (name := self.handler.trim(entry["name"])) in self.roots:
            raise FileNotFoundError(name)
        return await self.emitted(outcome)

    async def delete(
        self,
        func: Callable[[Entry], Awaitable[Any]],
        entry: Entry,
        *,
        directory: bool,
    ) -> Any:
        """Delete a path by `func`, a primitive, as a `common.tree._write`: its outcome, or None if not sent.

        It holds a permit of the handler's ``operation_limit`` while it runs,
        and checks for cancelling once it has it: so none starts once the
        operation is cancelled. A file found already gone is deleted. A
        directory found already gone, which then was none, e.g. an object
        store's, is ``()``: it is not yielded.
        """
        handler = self.handler
        entry = {**entry, "name": handler.trim(entry["name"])}

        async def run() -> bool:
            async with handler.operation_limit:
                if self.op.cancelling():
                    return False
                try:
                    await func(entry)
                except FileNotFoundError:
                    if directory:
                        raise
                self.counted(files=not directory, directories=directory)
                return True

        try:
            sent = await _write(run())
        except FileNotFoundError:
            return ()
        except Exception as error:
            return (entry, error)
        return ("deleted", entry["name"], directory) if sent else None

    async def emitted(self, outcome: Any) -> bool:
        """Emit an outcome, if any: whether the path is gone."""
        if outcome:
            self.found = True  # It was there.
            await self._emit_event(outcome)
        return outcome is not None and (not outcome or outcome[0] == "deleted")
