# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""A recursive delete for an object store, whose directories are the prefixes of its keys.

`_flat_rm` is an alternative to fsspec's recursive ``_rm``. fsspec's lists the
whole tree first, then deletes each path. `_flat_rm` only lists in
`common.tree`'s traversal: it emits the keys, which the operation deletes in
batches of ``rm_batch_size``, as they come. No order needs keeping.
`tree.rm`'s `_tree_rm` is the one for real directories.

This module depends on `glob`, `handler` and `walk` of `tree`, and `glob`,
`operation`, `paths`, `rm`, `strategy` and `tree` of `common`.
"""

from __future__ import annotations

from contextlib import aclosing
from glob import has_magic
from typing import TYPE_CHECKING, Any

from fsspec_alt_strategies.states import RmState

from ..common.glob import TraverseSubtree
from ..common.operation import Operation
from ..common.paths import _check_maxdepth
from ..common.patterns import _search_roots, _shared_start
from ..common.rm import _check_found, _Deletion
from ..common.strategy import _check_batch_size
from ..common.tree import TreeTraversal
from ..tree.walk import _MAX_RUNNING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence

    from ..common.handler import Entry, StoragePath
    from ..common.tree import PathTask
    from ..tree.handler import TreeFileOperationHandler

__all__: list[str] = []


def _flat_rm(
    handler: TreeFileOperationHandler,
    path: StoragePath | Sequence[StoragePath],
    *,
    maxdepth: int | None = None,
    ils_kwargs: dict[str, Any] | None = None,
    max_running: int = _MAX_RUNNING,
) -> Operation[str, RmState]:
    """Delete a prefix and every key under it, on an object store, in batches.

    It assumes a storage whose directories are the prefixes of its keys, as
    the profile's ``implicit_directories=True`` declares: a directory goes
    with its last key. So it deletes only keys, in no order. The tree is
    listed by one ``ils_recursive`` per root, which the handler must
    implement, whatever the profile's ``recursive_ls``. The traversal only lists, and emits each key found. The operation deletes
    them as they come, by the handler's ``rm_files``, in batches of its
    ``rm_batch_size``, as it is once open, one batch at a time.

    A directory's marker, an entry with ``"marker"``, goes in the batches
    with the keys, in no order either. So does each root, which may have one
    whatever its listing says: none with ``maxdepth``, as what is deeper
    stays. A marker deleted while a key below it stayed leaves its directory
    there, as the key implies it: it is still yielded as deleted. Other
    directories send nothing, and are not yielded.

    It wins over fsspec's ``_rm`` on object stores deleting many keys by one
    request, such as S3's DeleteObjects: the deletions start after the first
    listing, not after the last. It also keeps going past a failure, and
    reports each. On a storage whose directories are real it leaves them:
    `_tree_rm` is correct there.

    A batch is the keys emitted while the last was deleted, up to
    ``rm_batch_size``: the traversal holds the larger of 16 and it unread.
    A key its batch refused yields its error. A batch failing whole yields
    one error.

    Patterns, lists, ``maxdepth``, cancelling, closing, the errors raised and
    those yielded are as `_tree_rm`'s, but a directory at ``maxdepth``'s
    limit, which sends nothing unless it is a marker.

    Requests: as `_tree_walk` lists, per root, then one ``rm_files`` per batch
    of ``rm_batch_size`` keys and markers, by default one ``rm_file`` per key
    and one ``rmdir`` per marker. A list lists a tree per root, as
    `_tree_glob` does, narrowed to what its matches start with where the
    profile declares ``recursive_ls_with_prefix``. ``rm_files`` takes its
    own permits of the handler's ``operation_limit``.

    The arguments are as `_tree_rm` takes them. The operation yields each
    path deleted, or an error, and its state is an `RmState`. The call raises
    ValueError if ``maxdepth`` is less than 1, and iterating it if the
    handler's ``rm_batch_size`` is, read once it is open.
    """
    _check_maxdepth(maxdepth)

    single = isinstance(path, str) and not has_magic(path)

    async def run(op: Operation[str, RmState]) -> AsyncGenerator[str | Exception]:
        await handler.open()
        batch_size = handler.rm_batch_size
        _check_batch_size(batch_size, "rm_batch_size")
        engine = TreeTraversal(
            max_running=max_running,
            # Enough to fill a batch.
            max_events=max(16, batch_size),
            split=handler.segments,
        )
        op._on_cancel = engine.cancel
        roots = _search_roots(handler, path, maxdepth=maxdepth)
        deletion = _FlatDeletion(
            engine._emit_event,
            op,
            handler,
            {root for root, _ in roots},
            batch_size,
            emptied=maxdepth is None,
        )
        use_prefix = handler.profile.recursive_ls_with_prefix is True
        # Each match takes all below it, maxdepth counted from it.
        tasks: list[PathTask] = []
        for root, group in roots:
            # Narrowed to what every match starts with, where the storage lists so.
            prefix = _shared_start([s.literal for s in group]) if use_prefix else None
            tasks.append(
                TraverseSubtree(
                    engine,
                    {"name": root, "type": "directory"},
                    deletion,
                    handler,
                    patterns=group,
                    maxdepth=maxdepth,
                    expand=True,
                    missing_raises=single,
                    ils_kwargs=ils_kwargs,
                    prefix=prefix,
                )
            )
        # Each batch is what the traversal emitted while the last was deleted.
        batches = engine.event_batches(tasks, batch_size)
        async with aclosing(batches):
            async for keys in batches:
                if op.cancelling():
                    # Nothing new sent, and nothing is in flight: the listing,
                    # whose keys would all be left, ends at once.
                    break
                for event in await deletion.delete_batch(keys):
                    yield deletion.map_event(event)
        _check_found(op, deletion.found, path)

    return Operation(run, RmState(directories_deleted=0))


class _FlatDeletion(_Deletion):
    """`_flat_rm`'s map-reduce, which only plans, and `delete_batch`, which deletes.

    A file's `reduce` emits its entry. So does a directory's where it has a
    marker, or is a root emptied, with ``"marker"``, as it has an object to
    delete. The events are only these: each root is one `TraverseSubtree`,
    whose listing's error is raised, never emitted. `_flat_rm` hands them to
    `delete_batch`, a batch of ``rm_batch_size`` at a time, in no order. Each
    path deleted is an event ``("deleted", path, is_directory)``, and each
    error ``(entry, error)``.
    """

    handler: TreeFileOperationHandler

    def __init__(
        self,
        emit_event: Any,
        op: Operation[str, RmState],
        handler: TreeFileOperationHandler,
        roots: set[str],
        batch_size: int,
        *,
        emptied: bool,
    ) -> None:
        super().__init__(emit_event, op, handler, roots)
        self.batch_size = batch_size
        # Whether the roots are emptied: each may then have a marker, which its
        # entry, made from the path given, cannot tell. Not with maxdepth, as
        # what is deeper stays. Below a root, a listing tells each marker.
        self.emptied = emptied

    async def map(self, entry: Entry, match: bool, parent_value: Any) -> Any:
        return match  # Deleted, with all below it: else only on the way.

    async def reduce(
        self, entry: Entry, match: bool, value: Any, values: AsyncGenerator[Any]
    ) -> Any:
        if not match:
            async for _ in values:
                pass
            return None  # Only on the way to the matches: kept.
        if entry["type"] != "directory":
            self.count_found(1)
            self.found = True
            await self._emit_event(self.trimmed(entry))
            return True
        async for _ in values:
            pass
        # An object store's directory exists by its keys, or its marker: one
        # listed, unlike a root, which is the path given.
        name = entry["name"].rstrip("/")
        root = name in self.roots
        self.found |= bool(entry.get("marker")) or not root
        if entry.get("marker") or (root and self.emptied):
            await self._emit_event(self.trimmed({**entry, "marker": True}))
        return True

    def trimmed(self, entry: Entry) -> Entry:
        """An entry to delete, its name as ``rm_files`` takes it."""
        return {**entry, "name": self.handler.trim(entry["name"])}

    async def delete_batch(self, entries: list[Entry]) -> list[Any]:
        """A batch's outcomes, by the handler's ``rm_files``: an error raised fails it whole.

        Its entries are as the listing gave them, never their names alone:
        two files listed under one name, e.g. on Google Drive, are two. A
        marker's is a directory's: it is yielded and counted as one.
        """
        markers = {e["name"] for e in entries if e.get("marker")}

        async def delete() -> list[Any]:
            async with self.handler.rm_files(entries) as operation:
                outcomes = [outcome async for outcome in operation]
            # Counted as done, whether yielded or not, e.g. once closed.
            deleted = [o for o in outcomes if not isinstance(o, Exception)]
            directories = sum(o in markers for o in deleted)
            self.counted(files=len(deleted) - directories, directories=directories)
            return outcomes

        try:
            outcomes = await self.run_to_end(delete())
        except Exception as error:
            return [(entries[0], error)]
        deleted = {o for o in outcomes if not isinstance(o, Exception)}
        undone = [e for e in entries if e["name"] not in deleted] or entries
        return [
            (undone[0], o) if isinstance(o, Exception) else ("deleted", o, o in markers)
            for o in outcomes
        ]
