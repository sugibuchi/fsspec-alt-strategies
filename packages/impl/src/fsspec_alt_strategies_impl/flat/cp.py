# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""A recursive copy and move from an object store, whose directories are the prefixes of its keys.

`_flat_cp` and `_flat_mv` are alternatives to fsspec's recursive ``copy`` and
``mv``. fsspec's lists the whole tree first, then copies each path. These
only schedule in `common.tree`'s traversal's map-reduce, by `_FlatCopy`: it
emits what each key needs. The operation reads the events in rounds, copies
a round's keys in batches, by ``cp_files`` or ``mv_files``, then cleans up
in batches. `tree.cp`'s are the ones for real directories.

This module depends on `walk` of `tree`, and `cp`, `glob`, `handler`,
`operation`, `paths`, `patterns`, `rm`, `strategy`, `transfer` and `tree` of
`common`.
"""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from glob import has_magic
from typing import TYPE_CHECKING, Any

from fsspec_alt_strategies.states import CpState, MvState

from ..common.cp import (
    _count,
    _into_itself,
    _IntoItself,
    _map_event,
    _parent,
    _request,
    _rm_request,
    _rmdir,
    _send,
    _start,
    _top,
    _unlisted,
)
from ..common.glob import PathAction, TraverseSubtree, VisitDirectory
from ..common.handler import FileTransfer, StoragePath
from ..common.operation import Operation
from ..common.paths import _check_maxdepth
from ..common.patterns import _shared_start
from ..common.rm import _check_found
from ..common.strategy import _check_batch_size
from ..common.transfer import _moves_of, _transfer_of
from ..common.tree import TreeTraversal, _write
from ..tree.walk import _MAX_RUNNING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Sequence

    from ..common.cp import _Placement, _Rules
    from ..common.handler import Entry, StorageHandler
    from ..common.transfer import _Transfer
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
    ``recursive_ls_with_prefix``. The traversal only schedules: the operation
    reads what it emitted in rounds, those emitted while the last was sent,
    up to the larger of 16 and the batch size. A round's destination
    directories go first, then its keys.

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
    and the errors raised and yielded are as `_tree_cp`'s. A key its batch
    refused yields its error, and one the destination refused to overwrite is
    replaced alone. A batch failing whole yields one error. Once cancelled,
    it sends nothing new, and the listing ends.

    The arguments are as `_tree_cp` takes them. The operation yields
    ``(source, destination)`` for each key copied, or an error, and its state
    is a `CpState`. The call raises ValueError if ``maxdepth`` is less than 1,
    and iterating it if the handler's ``cp_batch_size`` is.
    """
    _check_maxdepth(maxdepth)
    given = cp_entry
    cp_entry, same_storage = _transfer_of(src, dst, cp_entry, same_storage)
    return _flat_copies(
        src,
        dst,
        cp_entry,
        move=False,
        path1=path1,
        path2=path2,
        same_storage=same_storage,
        maxdepth=maxdepth,
        path1_entry=path1_entry,
        batching=same_storage and given is None,
        ils_kwargs=ils_kwargs,
        max_running=max_running,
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
    one, are deleted by ``rmdir`` after their round's keys. Other source
    directories send nothing: they go with their last key. Each is yielded,
    and counted, as moved: one whose key stayed is still implied by it.

    The arguments are as `_tree_mv` takes them. The operation yields
    ``(source, destination)`` for each key and directory moved, or an error,
    and its state is an `MvState`.
    """
    _check_maxdepth(maxdepth)
    given = mv_entry
    _, mv_entry, same_storage = _moves_of(src, dst, cp_entry, mv_entry, same_storage)
    return _flat_copies(
        src,
        dst,
        mv_entry,
        move=True,
        path1=path1,
        path2=path2,
        same_storage=same_storage,
        maxdepth=maxdepth,
        path1_entry=path1_entry,
        batching=same_storage and given is None,
        ils_kwargs=ils_kwargs,
        max_running=max_running,
    )


def _flat_copies(
    src: TreeFileOperationHandler,
    dst: StorageHandler,
    transfer: _Transfer,
    *,
    move: bool,
    path1: StoragePath | Sequence[StoragePath],
    path2: StoragePath,
    same_storage: bool,
    maxdepth: int | None,
    path1_entry: dict[str, Any] | None,
    batching: bool,
    ils_kwargs: dict[str, Any] | None,
    max_running: int,
) -> Operation[tuple[str, str], Any]:
    """The operation of `_flat_cp`, or of `_flat_mv`: ``transfer`` sends each key that goes alone."""
    state: CpState | MvState = MvState(directories_moved=0) if move else CpState()
    single = isinstance(path1, str) and not has_magic(path1)

    async def run(op: Operation[tuple[str, str], Any]) -> AsyncGenerator[Any]:
        started = await _start(
            src,
            dst,
            path1,
            path2,
            path1_entry,
            move=move,
            same_storage=same_storage,
            maxdepth=maxdepth,
        )
        if started is None:
            return  # Onto itself: left as it is.
        placement, rules, roots = started
        # A move renaming no file copies its keys, then deletes the sources in
        # batches: an object store's move sends one deletion per batch.
        copies = move and batching and dst.profile.renames_files is False
        sizes = ["mv_batch_size" if move and not copies else "cp_batch_size"]
        sizes += ["rm_batch_size"] if copies else []
        sizes = sizes if batching else []
        for size_name in sizes:
            _check_batch_size(getattr(src, size_name), size_name)
        engine = TreeTraversal(
            max_running=max_running,
            # Enough to fill a batch.
            max_events=max([16, *(getattr(src, n) for n in sizes)]),
            split=src.segments,
        )
        op._on_cancel = engine.cancel
        copy = _FlatCopy(
            engine._emit_event,
            op,
            src,
            dst,
            transfer,
            placement,
            rules,
            {root for root, _ in roots},
            move=move,
            same_storage=same_storage,
            maxdepth=maxdepth,
            whole=rules.whole and not (isinstance(path1, str) and path1.endswith("/")),
            batch_size=getattr(src, sizes[0]) if sizes else 0,
            copies=copies,
        )
        tasks = [
            _root_task(
                engine,
                placement.known.get(root) or {"name": root, "type": "directory"},
                copy,
                src,
                patterns=group,
                maxdepth=maxdepth,
                expand=True,
                missing_raises=single,
                ils_kwargs=ils_kwargs,
            )
            for root, group in roots
        ]
        rounds = engine.event_batches(tasks, engine.max_events)
        try:
            async with aclosing(rounds):
                async for events in rounds:
                    if op.cancelling():
                        break  # Nothing new sent, and the listing ends at once.
                    for event in await copy.round(events):
                        yield _map_event(op, src, event)
        except ExceptionGroup as group:
            if (refused := _into_itself(group)) is None:
                raise
            raise refused from None
        _check_found(op, copy.found, path1)

    return Operation(run, state)


def _root_task(
    engine: TreeTraversal,
    entry: Entry,
    copy: _FlatCopy,
    src: TreeFileOperationHandler,
    **options: Any,
) -> VisitDirectory | TraverseSubtree:
    """A tree's task: one ``ils_recursive``, narrowed to what every match starts with where the storage lists so.

    A file given, its entry known, tells it all, with no listing.
    """
    if entry["type"] != "directory":
        return VisitDirectory(engine, entry, copy, src, **options)
    use_prefix = src.profile.recursive_ls_with_prefix is True
    literals = [s.literal for s in options["patterns"]]
    prefix = _shared_start(literals) if use_prefix else None
    return TraverseSubtree(engine, entry, copy, src, prefix=prefix, **options)


class _Dir:
    """A destination directory: the ``map`` value of the source directory filling it.

    ``made`` is True once made, its making emitted, or known to exist, None
    once failing to be, and False before. ``way`` is whether its source is
    only on the way to the matches.
    """

    __slots__ = ("entry", "made", "source", "target", "way")

    def __init__(
        self, source: str, target: StoragePath, *, made: bool, way: bool
    ) -> None:
        self.source = source  # Named by its error.
        self.target = target
        self.made: bool | None = made
        self.entry: Entry | None = None
        self.way = way


class _FlatCopy(PathAction):
    """`_flat_cp`'s and `_flat_mv`'s map-reduce, which schedules, and `round`, which sends.

    ``map`` places each path as `tree.cp`'s does, and emits ``("file", entry,
    target, dir)`` per key, after ``("mkdir", dir)`` where the destination
    requires it, and ``("whole", entry, target, dir)`` per match going whole.
    ``reduce`` emits an empty directory's ``("mkdir", dir)``, and for a move
    ``("rmdir", entry, dir)`` after all below it. `round` sends a round of
    them: the directories, then the keys in batches and the matches going
    whole, then a move's sources and directories.
    """

    def __init__(
        self,
        emit_event: Any,
        op: Operation[Any, Any],
        src: TreeFileOperationHandler,
        dst: StorageHandler,
        transfer: _Transfer,
        placement: _Placement,
        rules: _Rules,
        roots: set[str],
        *,
        move: bool,
        same_storage: bool,
        maxdepth: int | None,
        whole: bool,
        batch_size: int,
        copies: bool,
    ) -> None:
        super().__init__(emit_event)
        self.op = op
        self.src = src
        self.dst = dst
        self.transfer = transfer
        self.placement = placement
        self.rules = rules
        # The trees' roots, made from the paths given, not listed.
        self.roots = roots
        self.move = move
        self.same_storage = same_storage
        self.maxdepth = maxdepth
        self.whole = whole
        # The keys go in batches of batch_size, else each alone; a move by
        # copies deletes its sources in batches of rm_batch_size.
        self.batch_size = batch_size
        self.copies = copies
        if rules.whole:
            _count(op, **{"roots_renamed" if move else "roots_copied": 0})
        # Whether any path matched was found: none raises, as with fsspec's copy.
        self.found = False
        # path2's destination directory, which a list's paths all go in.
        self.base: _Dir | None = None

    # The map-reduce: scheduling.

    def directory(self, source: str, target: StoragePath, *, way: bool = False) -> _Dir:
        """A destination directory, made if known to exist: path2's is one."""
        base = target == self.placement.base
        if base and self.base is not None:
            return self.base
        directory = _Dir(
            source, target, made=self.placement.exists(self.dst, target), way=way
        )
        directory.entry = self.placement.dirs.get(target)
        if base:
            self.base = directory
        return directory

    async def need(self, directory: _Dir, *, needed: bool = False) -> None:
        """Emit a directory's making once, before what goes in it, where ``needed`` or required."""
        if directory.made is False and (needed or self.rules.parents_required):
            directory.made = True  # The round makes it before its keys.
            await self._emit_event(("mkdir", directory))

    async def map(self, entry: Entry, match: bool, parent_value: Any) -> Any:
        name = self.src.trim(entry["name"])
        entry = {**entry, "name": name}
        if not match:
            # On the way to the matches: its matches go in its destination.
            way = self.placement.way(self.dst, self.src, name)
            return None if way is None else self.directory(name, way, way=True)
        below = isinstance(parent_value, _Dir) and not parent_value.way
        try:
            if below:
                parent = parent_value
                target = self.dst.join(parent.target, self.src.segments(name)[-1])
            else:
                placed = _top(
                    self.placement,
                    self.src,
                    self.dst,
                    name,
                    move=self.move,
                    same_storage=self.same_storage,
                )
                if placed is None:
                    return False  # A list's path in place: left as it is.
                target = placed
                parent = self.parent_of(name, target, parent_value)
        except _IntoItself:
            raise  # Refused whole, as fsspec's copy refuses it.
        except ValueError as error:
            await self._emit_event((entry, error))
            return False
        if entry["type"] != "directory":
            return await self.schedule_file(entry, target, parent)
        if self.whole and not below and await self.goes_whole(entry, target):
            self.found = True
            needs_parent = not self.rules.implicit or self.rules.parents_required
            if parent.target and needs_parent:
                await self.need(parent, needed=True)
            await self._emit_event(("whole", entry, target, parent))
            return True
        return self.directory(name, target)

    def parent_of(self, name: str, target: StoragePath, way: Any) -> _Dir:
        """The destination directory a match goes in: path2's, else its way's where it maps there."""
        parent = _parent(self.dst, target)
        if (
            isinstance(way, _Dir)
            and way.target == parent
            and parent != self.placement.base
        ):
            return way
        return self.directory(name, StoragePath(parent))

    async def schedule_file(
        self, entry: Entry, target: StoragePath, parent: _Dir
    ) -> bool:
        self.found = True
        _count(self.op, files_found=1)
        await self.need(parent)
        await self._emit_event(("file", entry, target, parent))
        return True

    async def goes_whole(self, entry: Entry, target: StoragePath) -> bool:
        """Whether a directory matched goes whole, its target missing: an error asking is emitted, and it is walked."""
        if self.placement.missing_at(target):
            return True
        if target in self.placement.dirs:
            return False
        try:
            async with self.src.operation_limit:
                await self.dst.info(self.dst.entry(target))
        except FileNotFoundError:
            return True
        except Exception as error:
            await self._emit_event((entry, error))
        return False

    def descends(self, entry: Entry, value: Any) -> bool:
        # A key, refused, or gone whole: not listed.
        return isinstance(value, _Dir)

    async def reduce(
        self, entry: Entry, match: bool, value: Any, values: AsyncGenerator[Any]
    ) -> Any:
        items = 0
        async for _ in values:
            items += 1
        if not match or not isinstance(value, _Dir):
            return None if not match else value  # On the way, or scheduled.
        name = self.src.trim(entry["name"])
        source = {**entry, "name": name}
        if not items and _unlisted(self.src, source, self.roots):
            raise FileNotFoundError(name)  # An object store's prefix with no key.
        self.found = True  # Listed: it is there.
        if not items:
            # An empty directory is made. With maxdepth, fsspec's copy makes
            # none, and a move leaves it where it is.
            if self.maxdepth is not None:
                return False
            await self.need(value, needed=True)
        if self.move:
            await self._emit_event(("rmdir", source, value))
        return True

    # The rounds: copying in batches, then cleaning up in batches.

    async def round(self, events: list[Any]) -> list[Any]:
        """Send a round's operations, stage by stage: their events, after the traversal's own, e.g. a listing's error."""
        out: list[Any] = [e for e in events if isinstance(e[0], dict)]
        out += await self.make_dirs([e[1] for e in events if e[0] == "mkdir"])
        # Those whose directory failed to be made are kept: its error tells.
        files = [e[1:] for e in events if e[0] == "file" and e[3].made is not None]
        size = self.batch_size
        sent = (
            [self.batch(files[i : i + size]) for i in range(0, len(files), size)]
            if size
            else [self.one(*f) for f in files]
        )
        sent += [self.send_whole(*e[1:]) for e in events if e[0] == "whole"]
        done = [o for outcome in await asyncio.gather(*sent) for o in outcome]
        if self.copies:
            done = await self.remove_sources(done)
        out += done
        out += await self.remove_dirs([e[1:] for e in events if e[0] == "rmdir"])
        return out

    async def make_dirs(self, directories: list[_Dir]) -> list[Any]:
        """Make the destination directories, at once: the errors."""

        async def make(directory: _Dir) -> list[Any]:
            target = directory.target
            entries: list[Entry | None] = []

            async def makedirs() -> None:
                entries.append(
                    await self.dst.makedirs(
                        target,
                        exist_ok=True,
                        missing=self.placement.missing_at(target),
                        parent=self.placement.dirs.get(_parent(self.dst, target)),
                    )
                )

            went = await _request(self.op, self.src, makedirs)
            if went is True:
                directory.entry = entries[0]
                return []
            directory.made = None  # What goes in it is kept.
            return [({"name": directory.source}, went)] if went else []

        return [o for out in await asyncio.gather(*map(make, directories)) for o in out]

    async def one(self, entry: Entry, target: StoragePath, parent: _Dir) -> list[Any]:
        """A key sent alone by the transfer: its events."""
        went = await _request(
            self.op,
            self.src,
            lambda: _send(
                self.transfer,
                self.dst,
                entry,
                target,
                move=self.move,
                missing=self.placement.missing_at(target),
                parent=parent.entry,
            ),
        )
        if isinstance(went, Exception):
            return [(entry, went)]
        if not went:
            return []
        _count(self.op, **{"files_moved" if self.move else "files_copied": 1})
        return [("done", entry["name"], target)]

    async def batch(self, files: list[tuple[Entry, StoragePath, _Dir]]) -> list[Any]:
        """Send keys by the source's ``cp_files`` or ``mv_files``: an error raised fails the batch whole."""
        transfers = [
            FileTransfer(entry, target, self.placement.missing_at(target), parent.entry)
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
            if entry["name"] in sent:  # Else not sent, e.g. cancelled.
                out += await self.sent(entry, target, parent, sent[entry["name"]])
        return out

    async def sent(
        self, entry: Entry, target: StoragePath, parent: _Dir, failure: Exception | None
    ) -> list[Any]:
        """A key's events, its batch sent: one a copy's destination refused to overwrite is replaced alone."""
        if isinstance(failure, FileExistsError) and not self.move:
            return await self.one(entry, target, parent)
        if failure is not None:
            return [(entry, failure)]
        if self.copies:
            return [("copied", entry, target)]  # Its source deleted next.
        _count(self.op, **{"files_moved" if self.move else "files_copied": 1})
        return [("done", entry["name"], target)]

    async def send_whole(
        self, entry: Entry, target: StoragePath, parent: _Dir
    ) -> list[Any]:
        """A match sent whole by the source's ``cp_tree`` or ``mv_tree``: its events."""
        if parent.made is None:
            return []  # Its directory's error tells.
        tree = self.src.mv_tree if self.move else self.src.cp_tree
        hint = parent.entry
        went = await _request(
            self.op, self.src, lambda: tree(entry, target, parent=hint)
        )
        if isinstance(went, Exception):
            return [(entry, went)]
        if not went:
            return []
        _count(self.op, **{"roots_renamed" if self.move else "roots_copied": 1})
        return [("done", entry["name"], target)]

    async def remove_sources(self, events: list[Any]) -> list[Any]:
        """Delete the sources a move copied, by ``rm_files``, in batches of ``rm_batch_size``, even once cancelled: the events."""
        copied = [(e[1], e[2]) for e in events if e[0] == "copied"]
        out = [e for e in events if e[0] != "copied"]
        size = self.src.rm_batch_size
        batches = [copied[i : i + size] for i in range(0, len(copied), size)]
        for removed in await asyncio.gather(*map(self.remove, batches)):
            out += removed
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
        """Delete the source directories a move emptied, at once, those with no object of their own counted with no request: their events."""

        async def remove(entry: Entry, directory: _Dir) -> list[Any]:
            if _rm_request(self.rules, entry, self.roots, self.maxdepth):
                went = await _request(
                    self.op, self.src, lambda: _rmdir(self.src, entry)
                )
                if isinstance(went, Exception):
                    return [(entry, went)]
                if not went:
                    return []
            _count(self.op, directories_moved=1)
            return [("done", entry["name"], directory.target)]

        return [
            o
            for out in await asyncio.gather(*(remove(*e) for e in events))
            for o in out
        ]
