# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""A recursive copy and move from an object store, whose directories are the prefixes of its keys.

`_flat_cp` and `_flat_mv` are alternatives to fsspec's recursive ``copy`` and
``mv``. fsspec's lists the whole tree first, then copies each path. These
only list in `common.tree`'s traversal, by `_FlatCopy`: it emits what each key
needs, and the operation sends it in rounds, the keys by ``cp_files`` or
``mv_files`` in batches. `tree.cp`'s are the ones for real directories.

This module depends on `walk` of `tree`, and `cp`, `glob`, `handler`,
`paths`, `patterns`, `strategy`, `transfer` and `tree` of `common`.
"""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from typing import TYPE_CHECKING, Any

from ..common.cp import _copies, _Copy, _count, _Dir
from ..common.glob import TraverseSubtree, VisitDirectory
from ..common.handler import FileTransfer
from ..common.paths import _check_maxdepth
from ..common.patterns import _shared_start
from ..common.strategy import _check_batch_size
from ..common.transfer import _moves_of, _transfer_of
from ..common.tree import _write
from ..tree.walk import _MAX_RUNNING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable, Sequence

    from fsspec_alt_strategies.states import CpState, MvState

    from ..common.handler import Entry, StorageHandler, StoragePath
    from ..common.operation import Operation
    from ..common.transfer import _Transfer
    from ..common.tree import PathTask, TreeTraversal
    from ..tree.handler import TreeFileOperationHandler

__all__: list[str] = []


def _flat_cp(
    src: TreeFileOperationHandler,
    dst: StorageHandler,
    path1: StoragePath | Sequence[StoragePath],
    path2: StoragePath,
    *,
    cp_entry: _Transfer | None = None,
    same_storage: bool | None = None,
    maxdepth: int | None = None,
    path1_entry: dict[str, Any] | None = None,
    ils_kwargs: dict[str, Any] | None = None,
    max_running: int = _MAX_RUNNING,
) -> Operation[tuple[str, str], CpState]:
    """Copy a prefix and every key under it, from an object store, in batches.

    It assumes a source whose directories are the prefixes of its keys, as
    the profile's ``implicit_directories=True`` declares. The tree is listed
    by one ``ils_recursive`` per root, which the handler must implement,
    narrowed to what its matches start with where the profile declares
    ``recursive_ls_with_prefix``. The traversal only lists, and emits what
    each key needs, which the operation sends in rounds: those emitted while
    the last round was sent, up to the larger of 16 and the batch size. A
    round's destination directories go first, then its keys.

    Within one storage, unless ``cp_entry`` is given, the keys go to the
    source's ``cp_files`` in batches of its ``cp_batch_size``, as it is once
    open: by default each by ``cp_file``. Else each goes by ``cp_entry``. A
    directory's marker is not copied: the destination makes its own
    directories, as its profile says.

    It wins over fsspec's ``copy`` on object stores, and more on those copying
    many keys by one request: the copies start after the first page, not
    after the last. On a storage whose directories are real, `tree.cp`'s
    `_tree_cp` wins.

    Placement, patterns, lists, ``maxdepth``, the destination's directories,
    cancelling, closing, and the errors raised and yielded are as
    `_tree_cp`'s. A key its batch refused yields its error, and one the
    destination refused to overwrite is replaced alone. A batch failing whole
    yields one error. Once cancelled, the listing ends too.

    The arguments are as `_tree_cp` takes them. The operation yields
    ``(source, destination)`` for each key copied, or an error, and its state
    is a `CpState`. The call raises ValueError if ``maxdepth`` is less than 1,
    and iterating it if the handler's ``cp_batch_size`` is.
    """
    _check_maxdepth(maxdepth)
    given = cp_entry
    cp_entry, same_storage = _transfer_of(src, dst, cp_entry, same_storage)
    return _copies(
        _FlatCopy,
        src,
        dst,
        cp_entry,
        move=False,
        path1=path1,
        path2=path2,
        same_storage=same_storage,
        maxdepth=maxdepth,
        path1_entry=path1_entry,
        ils_kwargs=ils_kwargs,
        max_running=max_running,
        batching=same_storage and given is None,
    )


def _flat_mv(
    src: TreeFileOperationHandler,
    dst: StorageHandler,
    path1: StoragePath | Sequence[StoragePath],
    path2: StoragePath,
    *,
    cp_entry: _Transfer | None = None,
    mv_entry: _Transfer | None = None,
    same_storage: bool | None = None,
    maxdepth: int | None = None,
    path1_entry: dict[str, Any] | None = None,
    ils_kwargs: dict[str, Any] | None = None,
    max_running: int = _MAX_RUNNING,
) -> Operation[tuple[str, str], MvState]:
    """Move a prefix and every key under it, from an object store, in batches.

    It lists and sends as `_flat_cp` does. Within one storage, unless
    ``mv_entry`` is given, the keys go to the source's ``mv_files`` in
    batches of its ``mv_batch_size``: by default each by ``mv_file``. Where
    the profile declares ``renames_files=False``, as on S3, a move is a copy
    then a deletion: the keys go to ``cp_files`` in batches of
    ``cp_batch_size``, then those copied to ``rm_files`` in batches of
    ``rm_batch_size``, even once cancelled, so that none stays in both places.
    Else each goes by ``mv_entry``.

    A source directory with a marker, and each root emptied, which may have
    one, are deleted by ``rmdir`` once their round's keys went. Other source
    directories send nothing: they go with their last key. Each is yielded,
    and counted, as moved: one whose key stayed is still implied by it.

    Placement, ``maxdepth``, cancelling, and the errors are as `_tree_mv`'s.
    The arguments are as `_tree_mv` takes them. The operation yields
    ``(source, destination)`` for each key and directory moved, or an error,
    and its state is an `MvState`.
    """
    _check_maxdepth(maxdepth)
    given = mv_entry
    _, mv_entry, same_storage = _moves_of(src, dst, cp_entry, mv_entry, same_storage)
    return _copies(
        _FlatCopy,
        src,
        dst,
        mv_entry,
        move=True,
        path1=path1,
        path2=path2,
        same_storage=same_storage,
        maxdepth=maxdepth,
        path1_entry=path1_entry,
        ils_kwargs=ils_kwargs,
        max_running=max_running,
        batching=same_storage and given is None,
    )


class _FlatCopy(_Copy):
    """`_flat_cp`'s and `_flat_mv`'s map-reduce, which only plans, and `events`, which sends.

    The map-reduce emits each operation: ``("mkdir", dir)`` before what goes
    in a destination directory, ``("file", entry, target, dir)`` per key,
    ``("whole", entry, dir)`` per match going whole, and for a move
    ``("rmdir", entry, dir)`` per source directory, after all below it.
    `events` sends a round of them: the directories first, then the keys and
    the matches going whole, then a move's sources and directories.
    """

    def __init__(self, *args: Any, batching: bool, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.batching = batching
        # A move renaming no file copies its keys, then deletes the sources in
        # batches: an object store's move sends one deletion per batch.
        self.copies = self.move and batching and self.dst.profile.renames_files is False
        renames = self.move and not self.copies
        sizes = ["mv_batch_size" if renames else "cp_batch_size"] if batching else []
        if self.copies:
            sizes.append("rm_batch_size")
        for name in sizes:
            _check_batch_size(getattr(self.src, name), name)
        self.batch_size = getattr(self.src, sizes[0]) if sizes else 1
        # The traversal holds as many events as the largest batch sent.
        self.largest_batch = max([1, *(getattr(self.src, n) for n in sizes)])

    def task(self, engine: TreeTraversal, entry: Entry, **options: Any) -> PathTask:
        if entry.get("type") != "directory":
            # A file given: its entry tells it all, with no listing.
            return VisitDirectory(engine, entry, self, self.src, **options)
        use_prefix = self.src.profile.recursive_ls_with_prefix is True
        # Narrowed to what every match starts with, where the storage lists so.
        literals = [s.literal for s in options["patterns"]]
        prefix = _shared_start(literals) if use_prefix else None
        return TraverseSubtree(engine, entry, self, self.src, prefix=prefix, **options)

    async def need(self, directory: _Dir, *, needed: bool = False) -> None:
        """Emit a directory's making once, before what goes in it, where ``needed`` or required."""
        if directory.made is False and (needed or self.parents_required):
            directory.made = True  # Emitted: the round makes it before its keys.
            await self._emit_event(("mkdir", directory))

    async def copy_file(self, entry: Entry, target: StoragePath, parent: _Dir) -> bool:
        await self.need(parent)
        await self._emit_event(("file", entry, target, parent))
        return True

    async def copy_whole(self, entry: Entry, directory: _Dir) -> bool:
        assert directory.parent is not None
        if self.whole_parent(directory):
            await self.need(directory.parent, needed=True)
        await self._emit_event(("whole", entry, directory))
        return True

    async def make_empty(self, directory: _Dir) -> bool:
        await self.need(directory, needed=True)
        return True

    async def remove_dir(self, entry: Entry, directory: _Dir) -> bool:
        await self._emit_event(("rmdir", entry, directory))
        return True

    async def events(
        self, engine: TreeTraversal, tasks: Iterable[PathTask]
    ) -> AsyncGenerator[Any]:
        """The events of the operations the traversal emits, sent a round at a time."""
        rounds = engine.event_batches(tasks, engine.max_events)
        async with aclosing(rounds):
            async for events in rounds:
                if self.op.cancelling():
                    break  # Nothing new sent, and the listing ends at once.
                for event in await self.round(events):
                    yield event

    async def round(self, events: list[Any]) -> list[Any]:
        """Send a round's operations, stage by stage: their events, after the traversal's own, e.g. a listing's error."""
        out: list[Any] = [e for e in events if isinstance(e[0], dict)]
        directories = [e[1] for e in events if e[0] == "mkdir"]
        for directory, went in zip(
            directories,
            await asyncio.gather(*(self.makedirs(d) for d in directories)),
            strict=True,
        ):
            if went is not True:
                directory.made = None  # What goes in it is kept.
                if isinstance(went, Exception):
                    out.append(({"name": directory.source}, went))
        # Those whose directory failed to be made are kept: its error tells.
        files = [e[1:] for e in events if e[0] == "file" and e[3].made is not None]
        if self.batching:
            size = self.batch_size
            sent = [self.batch(files[i : i + size]) for i in range(0, len(files), size)]
        else:
            sent = [self.one(*f) for f in files]
        sent += [self.send_whole(e[1], e[2]) for e in events if e[0] == "whole"]
        done = [o for out_ in await asyncio.gather(*sent) for o in out_]
        if self.copies:
            done = await self.remove_sources(done)
        out += done
        out += await self.remove_dirs([e[1:] for e in events if e[0] == "rmdir"])
        return out

    async def one(self, entry: Entry, target: StoragePath, parent: _Dir) -> list[Any]:
        """A key sent alone by the transfer: its events."""
        went = await self.write(lambda: self.send(entry, target, parent))
        if isinstance(went, Exception):
            return [(entry, went)]
        if not went:
            return []
        _count(self.op, **{"files_moved" if self.move else "files_copied": 1})
        return [("done", entry["name"], target)]

    async def batch(self, files: list[tuple[Entry, StoragePath, _Dir]]) -> list[Any]:
        """Send keys by the source's ``cp_files`` or ``mv_files``: an error raised fails the batch whole."""
        transfers = [
            FileTransfer(entry, target, self.missing(target), parent.entry)
            for entry, target, parent in files
        ]
        renames = self.move and not self.copies

        async def send() -> dict[str, Exception | None]:
            operation = (
                self.src.mv_files(transfers)
                if renames
                else self.src.cp_files(transfers)
            )
            sent: dict[str, Exception | None] = {}
            async with operation as outcomes:
                async for outcome in outcomes:
                    if isinstance(outcome, Exception):
                        sent[operation.state.current or files[0][0]["name"]] = outcome
                    else:
                        sent[outcome[0]] = None
            return sent

        try:
            sent = await _write(send())
        except Exception as error:
            return [(files[0][0], error)]
        out: list[Any] = []
        for entry, target, parent in files:
            name = entry["name"]
            if name not in sent:
                continue  # Not sent, e.g. cancelled.
            failure = sent[name]
            if isinstance(failure, FileExistsError) and not self.move:
                out += await self.one(entry, target, parent)  # Replaced alone.
            elif failure is not None:
                out.append((entry, failure))
            elif self.copies:
                out.append(("copied", entry, target))  # Its source deleted next.
            else:
                _count(self.op, **{"files_moved" if self.move else "files_copied": 1})
                out.append(("done", name, target))
        return out

    async def send_whole(self, entry: Entry, directory: _Dir) -> list[Any]:
        """A match sent whole by the source's ``cp_tree`` or ``mv_tree``: its events."""
        parent = directory.parent
        assert parent is not None
        if self.whole_parent(directory) and parent.made is None:
            return []  # Its directory's error tells.
        tree = self.src.mv_tree if self.move else self.src.cp_tree
        went = await self.write(
            lambda: tree(entry, directory.target, parent=parent.entry)
        )
        if isinstance(went, Exception):
            return [(entry, went)]
        if not went:
            return []
        _count(self.op, **{"roots_renamed" if self.move else "roots_copied": 1})
        return [("done", entry["name"], directory.target)]

    async def remove_sources(self, events: list[Any]) -> list[Any]:
        """Delete the sources a move copied, by ``rm_files``, in batches of ``rm_batch_size``, even once cancelled: the events."""
        copied = [(e[1], e[2]) for e in events if e[0] == "copied"]
        out = [e for e in events if e[0] != "copied"]
        size = self.src.rm_batch_size
        for batch in await asyncio.gather(
            *(self.remove(copied[i : i + size]) for i in range(0, len(copied), size))
        ):
            out += batch
        return out

    async def remove(self, files: list[tuple[Entry, StoragePath]]) -> list[Any]:
        entries = [entry for entry, _ in files]

        async def delete() -> list[Any]:
            async with self.src.rm_files(entries) as operation:
                return [outcome async for outcome in operation]

        try:
            outcomes = await _write(delete())
        except Exception as error:
            return [(entries[0], error)]
        deleted = {o for o in outcomes if not isinstance(o, Exception)}
        undone = [e for e in entries if e["name"] not in deleted] or entries
        out: list[Any] = [(undone[0], o) for o in outcomes if isinstance(o, Exception)]
        for entry, target in files:
            if entry["name"] in deleted:
                _count(self.op, files_moved=1)
                out.append(("done", entry["name"], target))
        return out

    async def remove_dirs(self, events: list[Any]) -> list[Any]:
        """Delete the source directories a move emptied, at once: their events."""
        out: list[Any] = []
        went = await asyncio.gather(*(self.rmdir(entry) for entry, _ in events))
        for (entry, directory), gone in zip(events, went, strict=True):
            if isinstance(gone, Exception):
                out.append((entry, gone))
            elif gone:
                _count(self.op, directories_moved=1)
                out.append(("done", entry["name"], directory.target))
        return out
