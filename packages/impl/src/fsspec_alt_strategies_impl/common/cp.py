# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""What the recursive copies and moves share: where their paths go, and their action's placing.

`_place` reads where the paths given go, as fsspec's ``copy`` places them,
into a `_Placement`. `_Copy` is the `glob.PathAction` both `tree.cp`'s and
`flat.cp`'s strategies build on: it places each match as the traversal finds
it, and each path below one under its directory. `_copies` is the operation
of all four, its action's class telling how each path goes.

This module depends on `glob`, `handler`, `operation`, `rm`, `transfer` and
`tree`, and `glob` of `tree`.
"""

from __future__ import annotations

import contextlib
from contextlib import aclosing
from dataclasses import dataclass, field, replace
from glob import has_magic
from typing import TYPE_CHECKING, Any, cast

from fsspec_alt_strategies.states import CpState, MvState

from .glob import PathAction
from .handler import StoragePath
from .operation import Operation
from .patterns import _Search, _search_roots
from .rm import _check_found
from .tree import TreeTraversal, _write

if TYPE_CHECKING:
    import asyncio
    from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Sequence

    from ..tree.handler import TreeFileOperationHandler
    from .handler import Entry, StorageHandler
    from .transfer import _Transfer
    from .tree import PathTask

__all__: list[str] = []


class _IntoItself(ValueError):
    """A copy or a move of a path into itself, within one storage: refused whole, as fsspec's is."""


@dataclass
class _Placement:
    """Where the matches go: under ``base``, a list's by their names, else in place of ``prefix``.

    ``missing`` is whether ``path2`` was found missing, so that all below it
    is. ``dirs`` are the destination directories known to exist, with their
    entries where found, and ``known`` the entry of a single path given.
    """

    base: StoragePath
    prefix: str | None
    missing: bool = False
    dirs: dict[str, Entry | None] = field(default_factory=dict)
    known: dict[str, Entry] = field(default_factory=dict)

    def target(
        self, dst: StorageHandler, src: StorageHandler, name: str
    ) -> StoragePath:
        """Where a match goes, each name checked by the destination's ``join``: ValueError if refused."""
        if self.prefix is None:
            return dst.join(self.base, src.name(name))
        return dst.join(self.base, name[len(self.prefix) :].lstrip("/"))

    def under(self, name: str) -> bool:
        """Whether a source directory on the way to the matches maps to a destination one."""
        prefix = self.prefix
        return not prefix or name == prefix or name.startswith(prefix + "/")


async def _place(
    src: StorageHandler,
    dst: StorageHandler,
    path1: StoragePath | Sequence[StoragePath],
    path2: StoragePath,
    path1_entry: Entry | None,
    *,
    move: bool,
    same_storage: bool,
) -> _Placement | None:
    """Where the paths given go, as fsspec's ``copy`` places them: None for a single path onto itself, left as it is.

    A list's go into ``path2`` under their names, and a pattern's matches under
    its literal root. A single path goes into ``path2`` if it is a directory,
    or ends with "/", unless the path does: else onto it. ValueError if it
    goes into itself.
    """
    destination = dst.verified(path2)  # ValueError if refused.
    if not isinstance(path1, str):
        return _Placement(destination, None)
    root = src.trim(path1)
    if has_magic(path1):
        # The pattern's literal root, e.g. "data" for "data/*/x".
        return _Placement(destination, _Search(root, False, True, None).root)
    if same_storage and root == destination:
        return None
    placement = _Placement(destination, root)
    if path1_entry is not None:
        placement.known[root] = {**path1_entry, "name": root}
    into = path2.endswith("/") or await _found_directory(dst, placement)
    if into and not path1.endswith("/"):
        placement.base = dst.join(destination, src.name(root))
    if same_storage:
        placement.dirs.setdefault(_parent(dst, root), None)  # The root's parent exists.
        if not root or placement.base.startswith(root + "/"):
            verb = "move" if move else "copy"
            raise ValueError(f"Cannot {verb} {root!r} into itself: {placement.base!r}")
    return placement


async def _found_directory(dst: StorageHandler, placement: _Placement) -> bool:
    """Whether ``path2`` is a directory, by its ``info``: what it found is known."""
    destination = placement.base
    try:
        found = await dst.info(dst.entry(destination))
    except FileNotFoundError:
        placement.missing = True
        return False
    if found["type"] == "directory":
        placement.dirs[destination] = found
        return True
    placement.dirs[_parent(dst, destination)] = None
    return False


def _parent(dst: StorageHandler, path: str) -> str:
    """A destination path's parent: "" at the root."""
    try:
        return dst.parent(path)
    except ValueError:
        return ""


class _Dir:
    """A destination directory, as the copy fills it: the ``map`` value of its source directory.

    ``made`` is True once made or known to exist, None once failing to be,
    and False before: the tree copy holds the task making it meanwhile.
    ``entry`` is its entry, for what goes in it. ``whole`` is whether its
    source goes whole, by one request.
    """

    __slots__ = ("entry", "made", "parent", "source", "target", "whole")

    def __init__(
        self, source: str, target: StoragePath, parent: _Dir | None, *, made: bool
    ) -> None:
        self.source = source  # Named by its error.
        self.target = target
        self.parent = parent
        self.made: bool | asyncio.Task[bool] | None = made
        self.entry: Entry | None = None
        self.whole = False


class _Way(_Dir):
    """The ``map`` value of a source directory on the way to the matches: the destination directory its matches go in."""


_REFUSED: Any = object()
"""The ``map`` value of a path refused, its error emitted, or left in place: nothing below it is traversed."""


def _count(op: Operation[Any, Any], **counts: int) -> None:
    """Count in the state what was done, as it is: yielded or not, e.g. once closed."""
    state = op.state
    op.state = replace(
        state, **{k: (getattr(state, k) or 0) + v for k, v in counts.items()}
    )


class _Copy(PathAction):
    """What both copies share: each path placed, and what the operation yields of each event.

    `map` gives a directory its `_Dir`, on the way to the matches too where it
    maps to one, and a file its ``(target, directory)``. A path refused is
    `_REFUSED`, its error emitted. A subclass acts in `copy_file`,
    `copy_whole`, `make_empty` and `remove_dir`, each returning whether all
    went. The events are ``("done", source, destination)`` and ``(entry,
    error)``.
    """

    def __init__(
        self,
        emit_event: Any,
        op: Operation[Any, Any],
        src: TreeFileOperationHandler,
        dst: StorageHandler,
        transfer: _Transfer,
        placement: _Placement,
        roots: set[str],
        *,
        move: bool,
        same_storage: bool,
        maxdepth: int | None,
        whole: bool,
    ) -> None:
        super().__init__(emit_event)
        self.op = op
        self.src = src
        self.dst = dst
        self.transfer = transfer
        self.placement = placement
        # The trees' roots, made from the paths given, not listed: their
        # entries prove nothing exists. A root missing is the task's to tell.
        self.roots = roots
        self.move = move
        self.same_storage = same_storage
        self.maxdepth = maxdepth
        # Whether any path matched was found: none raises, as with fsspec's copy.
        self.found = False
        profile = dst.profile
        implicit = bool(profile.implicit_directories)
        # Unknown, directories are made first. Within one storage, a file goes
        # by the storage's own copy or move, whose parents the profile tells.
        declared = (
            profile.copy_parents_required if same_storage else profile.parents_required
        )
        self.parents_required = declared is not False and not implicit
        if (
            move
            and same_storage
            and not implicit
            and profile.renames_files is not False
        ):
            self.parents_required = True  # A rename makes no parent, as a write may.
        # A move between two storages makes its directories, as it deletes them.
        self.implicit = implicit and (same_storage or not move)
        # Only within one storage does the profile tell how a directory goes
        # whole. One gone whole would take what is deeper than maxdepth along.
        declared_whole = (
            profile.renames_directories if move else profile.copies_directories
        )
        declared_whole = same_storage and bool(declared_whole) and maxdepth is None
        if declared_whole:
            _count(op, **{"roots_renamed" if move else "roots_copied": 0})
        # A path ending with "/" goes as its contents, never whole.
        self.whole = whole and declared_whole
        self.base: _Dir | None = None

    def task(self, engine: TreeTraversal, entry: Entry, **options: Any) -> PathTask:
        """A tree's root task."""
        raise NotImplementedError

    def events(
        self, engine: TreeTraversal, tasks: Iterable[PathTask]
    ) -> AsyncGenerator[Any]:
        """Run the traversal: the events of what went."""
        raise NotImplementedError

    def map_event(self, event: Any) -> tuple[str, str] | Exception:
        """What the operation yields of an event, its state's current its source."""
        state = self.op.state
        if event[0] == "done":
            self.op.state = replace(state, current=event[1])
            return event[1], event[2]
        entry, error = event
        current = self.src.trim(entry["name"]) or state.current
        self.op.state = replace(state, current=current, errors=state.errors + 1)
        return cast("Exception", error)

    # Placing.

    def directory(self, source: str, target: StoragePath, parent: _Dir | None) -> _Dir:
        """A destination directory: made if known to exist. ``base``'s is one, a list's paths all going in it."""
        if target == self.placement.base and self.base is not None:
            return self.base
        directory = _Dir(source, target, parent, made=self.known(target))
        directory.entry = self.placement.dirs.get(target)
        if target == self.placement.base:
            self.base = directory
        return directory

    def known(self, target: str) -> bool:
        """Whether a destination directory is known to exist: the root, or one placing the paths found."""
        return not target or target == self.dst.root or target in self.placement.dirs

    def missing(self, target: str) -> bool:
        """Whether a destination is known missing: ``path2`` was found so, and it is below."""
        base = self.placement.base
        return self.placement.missing and (
            target == base or target.startswith(base + "/")
        )

    async def map(self, entry: Entry, match: bool, parent_value: Any) -> Any:
        name = self.src.trim(entry["name"])
        if not match:
            return self.way(name)
        if isinstance(parent_value, _Dir) and not isinstance(parent_value, _Way):
            # Below a match: under its directory.
            try:
                target = self.dst.join(parent_value.target, self.src.segments(name)[-1])
            except ValueError as error:
                await self._emit_event((entry, error))
                return _REFUSED
            if entry["type"] != "directory":
                return target, parent_value
            return self.directory(name, target, parent_value)
        try:
            placed = self.top(name)
        except _IntoItself:
            raise  # Refused whole, as fsspec's copy refuses it.
        except ValueError as error:
            await self._emit_event((entry, error))
            return _REFUSED
        if placed is None:
            return _REFUSED  # A list's path in place: left as it is.
        parent = self.parent_of(name, placed, parent_value)
        if entry["type"] != "directory":
            return placed, parent
        directory = self.directory(name, placed, parent)
        return await self.place_whole(name, directory) if self.whole else directory

    def way(self, name: str) -> _Way | None:
        """A directory on the way to the matches: the destination its matches go in, if any."""
        placement = self.placement
        if placement.prefix is None:
            target = placement.base  # A list's go into path2.
        elif placement.under(name):
            target = placement.target(self.dst, self.src, name)
        else:
            return None
        way = _Way(name, target, None, made=self.known(target))
        way.entry = placement.dirs.get(target)
        return way

    def top(self, name: str) -> StoragePath | None:
        """Where a match goes: None for a list's path onto itself, _IntoItself into itself."""
        target = self.placement.target(self.dst, self.src, name)
        if not self.same_storage:
            return target
        if self.placement.prefix is None and target == name:
            return None
        if not name or target == name or target.startswith(name + "/"):
            verb = "move" if self.move else "copy"
            raise _IntoItself(f"Cannot {verb} {name!r} into itself: {target!r}")
        return target

    def parent_of(self, name: str, target: StoragePath, way: Any) -> _Dir:
        """The destination directory a match goes in: ``base``'s, else its way's where it maps there."""
        parent = StoragePath(_parent(self.dst, target))
        if (
            parent != self.placement.base
            and isinstance(way, _Way)
            and way.target == parent
        ):
            return way
        return self.directory(name, parent, None)

    async def place_whole(self, name: str, directory: _Dir) -> Any:
        """A directory match's value, where matches may go whole: one does if its target is missing."""
        if name in self.roots and self.placement.prefix is None:
            # A path of a list, of unknown kind: only a directory goes whole.
            try:
                async with self.src.operation_limit:
                    entry = await self.src.info(self.src.entry(name))
            except FileNotFoundError:
                return _REFUSED  # Missing in a list: it matches nothing.
            if entry["type"] != "directory":
                return directory.target, directory.parent
        goes = await self.goes_whole(directory.target)
        if isinstance(goes, Exception):
            await self._emit_event(({"name": name}, goes))
            return _REFUSED
        directory.whole = goes
        return directory

    async def goes_whole(self, target: StoragePath) -> bool | Exception:
        """Whether a match can go whole, its target missing: an error asking is returned."""
        if self.missing(target):
            return True
        if target in self.placement.dirs:
            return False
        try:
            async with self.src.operation_limit:
                await self.dst.info(self.dst.entry(target))
        except FileNotFoundError:
            return True
        except Exception as e:
            return e
        return False

    async def visit_child(self, entry: Entry, parent_value: Any) -> bool:
        return parent_value is not _REFUSED

    def descends(self, entry: Entry, value: Any) -> bool:
        # Refused, a file, e.g. a list's path, or gone whole: not listed.
        return isinstance(value, _Dir) and not value.whole

    async def failed(self, entry: Entry) -> Any:
        return False  # Kept, with all in it.

    async def reduce(
        self, entry: Entry, match: bool, value: Any, values: AsyncGenerator[Any]
    ) -> Any:
        name = self.src.trim(entry["name"])
        if not match or value is _REFUSED:
            async for _ in values:
                pass
            # On the way, or refused with all in it.
            return None if not match else False
        source = {**entry, "name": name}
        if isinstance(value, tuple):  # A file, or a list's path going alone as one.
            self.found = True
            _count(self.op, files_found=1)
            return await self.copy_file(source, *value)
        if value.whole:
            self.found = True
            return await self.copy_whole(source, value)
        return await self.reduce_directory(source, entry, value, values)

    async def reduce_directory(
        self, source: Entry, entry: Entry, value: _Dir, values: AsyncGenerator[Any]
    ) -> bool:
        """A directory's value, after all in it: an empty one made, a move's source deleted once all in it went."""
        name = source["name"]
        gone, items = True, 0
        async for below in values:
            items += 1
            gone &= below is True
        if not items and self.unlisted(entry, name):
            raise FileNotFoundError(name)  # An object store's prefix with no key.
        self.found = True  # Listed: it is there.
        if not items:
            # An empty directory is made. With maxdepth, fsspec's copy makes
            # none, and a move leaves it where it is.
            if self.maxdepth is not None:
                return False
            gone &= await self.make_empty(value)
        if not gone or not self.move:
            return gone
        return await self.remove_dir(source, value)

    def unlisted(self, entry: Entry, name: str) -> bool:
        """Whether a directory is a path given, on an object store, with nothing to show it exists."""
        return (
            name in self.roots
            and not entry.get("marker")
            and self.src.profile.implicit_directories is True
        )

    def whole_parent(self, directory: _Dir) -> bool:
        """Whether a match going whole needs its parent made first: a storage with no directories of its own needs none."""
        return (
            directory.parent is not None
            and bool(directory.parent.target)
            and (not self.implicit or self.parents_required)
        )

    async def copy_file(self, entry: Entry, target: StoragePath, parent: _Dir) -> bool:
        raise NotImplementedError

    async def copy_whole(self, entry: Entry, directory: _Dir) -> bool:
        raise NotImplementedError

    async def make_empty(self, directory: _Dir) -> bool:
        raise NotImplementedError

    async def remove_dir(self, entry: Entry, directory: _Dir) -> bool:
        raise NotImplementedError

    # Requests, each under a permit: none starts once cancelled.

    async def write(self, request: Callable[[], Awaitable[Any]]) -> bool | Exception:
        """Run a request under a permit, to its end even when closed: whether it went, or its error."""

        async def limited() -> bool:
            async with self.src.operation_limit:
                if self.op.cancelling():
                    return False
                await request()
                return True

        try:
            return await _write(limited())
        except Exception as error:
            return error

    async def send(self, entry: Entry, target: StoragePath, parent: _Dir) -> None:
        """Copy or move a file by the transfer, told its hints: one a copy's destination refused to overwrite is replaced."""
        hint = parent.entry
        try:
            await self.transfer(
                entry, target, missing=self.missing(target), parent=hint
            )
        except FileExistsError as refused:
            if self.move:
                raise
            found = await self.dst.info(self.dst.entry(target))
            if found["type"] == "directory":
                raise refused from None
            await self.dst.rm_file({**found, "name": target})
            await self.transfer(entry, target, parent=hint)

    async def makedirs(self, directory: _Dir) -> bool | Exception:
        """Make a destination directory by ``makedirs``: whether it is made, or its error."""
        made: list[Entry | None] = []
        parent = directory.parent
        hint = (
            parent.entry
            if parent is not None
            else self.placement.dirs.get(_parent(self.dst, directory.target))
        )

        async def makedirs() -> None:
            made.append(
                await self.dst.makedirs(
                    directory.target,
                    exist_ok=True,
                    missing=self.missing(directory.target),
                    parent=hint,
                )
            )

        went = await self.write(makedirs)
        if went is True:
            directory.entry = made[0]
        return went

    async def rmdir(self, entry: Entry) -> bool | Exception:
        """Delete a source directory a move emptied, where it takes a request: one with no object of its own went with its last file.

        A root may have a marker its entry, made from the path given, cannot
        tell. Below it, a listing tells each marker.
        """
        name = entry["name"]
        if (
            self.implicit
            and not entry.get("marker")
            and not (self.maxdepth is None and name in self.roots)
        ):
            return True

        async def rmdir() -> None:
            with contextlib.suppress(FileNotFoundError):  # Gone counts as deleted.
                await self.src.rmdir(entry)

        return await self.write(rmdir)


def _copies(
    kind: type[_Copy],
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
    ils_kwargs: dict[str, Any] | None,
    max_running: int,
    **options: Any,
) -> Operation[tuple[str, str], Any]:
    """The operation of a copy, or of a move, by ``kind``'s map-reduce: ``transfer`` sends each file.

    `_place` reads where the paths given go. One traversal then matches them,
    its action placing each match as it is found. ``options`` go to ``kind``.
    """
    state: CpState | MvState = MvState(directories_moved=0) if move else CpState()
    single = isinstance(path1, str) and not has_magic(path1)

    async def run(op: Operation[tuple[str, str], Any]) -> AsyncGenerator[Any]:
        await src.open()
        await dst.open()  # A plain filesystem a router copies to: unknown.
        placement = await _place(
            src, dst, path1, path2, path1_entry, move=move, same_storage=same_storage
        )
        if placement is None:
            return  # Onto itself: left as it is.
        roots = _search_roots(src, path1, maxdepth=maxdepth)
        engine = TreeTraversal(max_running=max_running, split=src.segments)
        action = kind(
            engine._emit_event,
            op,
            src,
            dst,
            transfer,
            placement,
            {root for root, _ in roots},
            move=move,
            same_storage=same_storage,
            maxdepth=maxdepth,
            whole=not (isinstance(path1, str) and path1.endswith("/")),
            **options,
        )
        engine.max_events = max(16, getattr(action, "largest_batch", 1))
        op._on_cancel = engine.cancel
        tasks = [
            action.task(
                engine,
                placement.known.get(root) or {"name": root, "type": "directory"},
                patterns=group,
                maxdepth=maxdepth,
                expand=True,
                missing_raises=single,
                ils_kwargs=ils_kwargs,
            )
            for root, group in roots
        ]
        events = action.events(engine, tasks)
        try:
            async with aclosing(events):
                async for event in events:
                    yield action.map_event(event)
        except ExceptionGroup as group:
            # A match refused into itself, in a task below a root's.
            refused = group.subgroup(_IntoItself)
            if refused is None:
                raise
            first: BaseException = refused
            while isinstance(first, BaseExceptionGroup):
                first = first.exceptions[0]
            raise first from None
        _check_found(op, action.found, path1)

    return Operation(run, state)
