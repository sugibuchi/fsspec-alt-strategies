# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""A recursive copy and move that act while they walk the tree, from a storage whose directories are real.

`_tree_cp` and `_tree_mv` are alternatives to fsspec's recursive ``copy``
and ``mv``. fsspec's lists the whole tree first, then copies each path.
These act in `common.tree`'s traversal's map-reduce, by `_TreeCopy`: its
``map`` prepares each destination directory and copies each file, as the
listing finds them, and its ``reduce`` cleans up each source directory a move
emptied. The traversal's order is theirs, and its parallelism too.
`flat.cp`'s are the ones for object stores.

This module depends on `walk`, and `cp`, `glob`, `operation`, `paths`, `rm`,
`transfer` and `tree` of `common`.
"""

from __future__ import annotations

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
    _rm_request,
    _rmdir,
    _send,
    _start,
    _top,
    _unlisted,
)
from ..common.glob import PathOperation, VisitDirectory
from ..common.handler import StoragePath
from ..common.operation import Operation
from ..common.paths import _check_maxdepth
from ..common.rm import _check_found
from ..common.transfer import _moves_of, _transfer_of
from ..common.tree import TreeTraversal
from .walk import _MAX_RUNNING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Coroutine, Sequence

    from ..common.cp import _Placement, _Rules
    from ..common.handler import Entry, StorageHandler
    from ..common.transfer import _Transfer
    from .handler import TreeFileOperationHandler

__all__: list[str] = []


def _tree_cp(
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
    """Copy a directory and everything in it, from a storage whose directories are real.

    It places the paths as fsspec's ``copy`` with ``recursive=True`` does. If
    ``path2`` is an existing directory, or ends with "/", and ``path1`` does
    not end with "/", ``path1`` goes into it: ``path1/x`` becomes
    ``path2/<name of path1>/x``. Otherwise ``path1`` becomes ``path2``:
    ``path1/x`` becomes ``path2/x``. A file is copied the same way. Existing
    files are overwritten, as fsspec's ``copy`` does.

    A glob pattern copies each path it matches, and all in it, their paths
    below the pattern's literal root, e.g. ``data`` for ``data/*/x``, kept
    under ``path2``. fsspec's ``copy`` keeps them below the matches' common
    prefix, known only once all are found: so they differ where all the
    matches share more than the root. A list of paths and patterns copies
    each path it names or matches into ``path2``, under its name, with all in
    it, as ``cp -r`` places them: fsspec's ``copy`` flattens the
    directories' trees. Two of one name go to one place, the later replacing
    the earlier. A literal path missing in a list matches nothing, as
    fsspec's ``_expand_path`` leaves it out.

    The tree is listed a directory per ``ils``, several at once. Each file is
    copied by ``cp_entry`` as its directory's listing finds it: within one
    storage, by the source's ``cp_file``, never in batches. Its destination
    directory is made once, before the first file goes in it, where the
    destination requires it, and each empty one once listed.

    With ``maxdepth``, it copies the files fsspec's ``copy`` copies with it:
    those at most ``maxdepth`` levels below ``path1``, or below a pattern's
    matches one level less. As fsspec's, it then makes no empty directory.

    Within one storage, ``dst`` is ``src``, and ``same_storage`` is True: a
    path copied under itself is refused, and one onto itself is left as it
    is. Between two, ``cp_entry`` copies from one to the other, by default
    `transfer._across`, its data through the caller. With the destination
    profile's ``copies_directories=True``, within one storage, each directory
    matched is copied whole by one ``cp_tree`` where its target does not
    exist, never with ``maxdepth``, and yielded once.

    Unlike fsspec's ``copy``, it keeps going past a failure, and reports each,
    as the storage raised it: the state's ``current`` is then its path. A
    directory failing to be made leaves out what goes in it, reported by its
    error alone. Once cancelled, it starts no new listing or copy, and yields
    the outcomes of the copies already sent. Closed, it waits for those
    copies without yielding them. Iterating it raises FileNotFoundError if
    ``path1`` does not exist, or matches nothing, and ValueError if ``path2``
    is inside it within one storage.

    It wins over fsspec's ``copy`` on storages that list one directory per
    request: the copies start after the first listing. On an object store it
    is correct, but `flat.cp`'s `_flat_cp` wins there.

    Requests: one ``info`` of ``path2``, unless it ends with "/" or ``path1``
    is a pattern or a list. One ``ils`` per directory, those on the way to a
    pattern's matches too. One ``cp_entry`` per file, and one destination
    ``makedirs`` per directory, unless the profile's ``parents_required=False``
    between two storages, ``copy_parents_required=False`` within one, or
    ``implicit_directories=True`` saves those with something in them. One
    known to exist needs none. A destination refusing to overwrite costs an
    ``info``, an ``rm_file`` and a ``cp_entry`` more per file. Each request
    holds a permit of the source's ``operation_limit``.

    ``path1_entry``, the entry of ``path1`` as the caller found it, saves the
    listing of a single file. ``ils_kwargs`` go to each ``ils``.
    ``max_running`` bounds the directories in flight. The operation yields
    ``(source, destination)`` for each file copied, or an error, and its
    state is a `CpState`. The call raises ValueError if ``maxdepth`` is less
    than 1.
    """
    _check_maxdepth(maxdepth)
    cp_entry, same_storage = _transfer_of(src, dst, cp_entry, same_storage)
    return _tree_copies(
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
    )


def _tree_mv(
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
    """Move a directory and everything in it, from a storage whose directories are real.

    It places and lists the paths as `_tree_cp` does, as fsspec's ``mv``
    with ``recursive=True`` places them. Each file is moved by one
    ``mv_entry`` as its directory's listing finds it, and each source
    directory is deleted once all in it moved, so the deepest go first.
    Within one storage, each goes by the source's ``mv_file``. Between two,
    ``mv_entry`` defaults to ``cp_entry``, then the source's ``rm_file``.

    Unlike fsspec's ``mv``, it keeps going past a failure, and reports each. A
    file that failed to move stays, and so do the directories above it. With
    ``maxdepth``, a source directory is deleted once emptied, so those keeping
    a directory at the limit stay, and empty ones too: fsspec's deletes the
    whole source. With the profile's ``renames_directories=True``, within one
    storage, each directory matched is moved whole by one ``mv_tree`` where
    its target does not exist, as on Azure Data Lake Storage Gen2, HDFS or a
    local disk.

    Requests: as `_tree_cp`, one ``mv_entry`` per file, and one ``rmdir`` per
    source directory, unless ``implicit_directories=True`` within one storage
    says it goes with its last file. A rename's parent is made first, as
    ``mv_entry`` is called only where it exists.

    The arguments are as `_tree_cp` takes them, and ``mv_entry(entry,
    destination)`` moves a file: given, a move uses no ``cp_entry``. The
    operation yields ``(source, destination)`` for each file and directory
    moved, or an error, and its state is an `MvState`.
    """
    _check_maxdepth(maxdepth)
    _, mv_entry, same_storage = _moves_of(src, dst, cp_entry, mv_entry, same_storage)
    return _tree_copies(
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
    )


def _tree_copies(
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
) -> Operation[tuple[str, str], Any]:
    """The operation of `_tree_cp`, or of `_tree_mv`: ``transfer`` sends each file."""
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
        engine = TreeTraversal(max_running=max_running, split=src.segments)
        op._on_cancel = engine.cancel
        copy = _TreeCopy(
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
            # A path ending with "/" goes as its contents, never whole.
            whole=rules.whole and not (isinstance(path1, str) and path1.endswith("/")),
        )
        tasks = [
            VisitDirectory(
                engine,
                placement.known or {"name": root, "type": "directory"},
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
        events = engine.events(tasks)
        try:
            async with aclosing(events):
                async for event in events:
                    yield _map_event(op, src, event)
        except ExceptionGroup as group:
            if (refused := _into_itself(group)) is None:
                raise
            raise refused from None
        _check_found(op, copy.found, path1)

    return Operation(run, state)


class _Dir:
    """A destination directory: the ``map`` value of the source directory filling it.

    ``made`` is True once made or known to exist, None once failing to be,
    and False before. ``way`` is whether its source is only on the way to the
    matches.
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


class _TreeCopy(PathOperation):
    """`_tree_cp`'s and `_tree_mv`'s map-reduce, which acts.

    ``map`` places each path: a match by the `_Placement`, a path below one
    under its directory, and copies or moves a file, its value whether it
    went. ``visit_child`` makes a destination directory before its first
    file, where the destination requires it. ``reduce`` makes an empty
    directory, and for a move deletes
    the source directory once all in it went: its value is whether all went,
    False keeping each above it. Each outcome is emitted as the traversal's
    event as its request ends.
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
    ) -> None:
        super().__init__(emit_event, op, src)
        self.src = src  # The handler, its requests' limit's: typed as the source.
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
        if rules.whole:
            _count(op, **{"roots_renamed" if move else "roots_copied": 0})
        # Whether any path matched was found: none raises, as with fsspec's copy.
        self.found = False
        # path2's destination directory, which a list's paths all go in.
        self.base: _Dir | None = None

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

    async def made(self, directory: _Dir) -> bool:
        """Make a destination directory, unless it is made: whether it is there."""
        if directory.made is False:
            directory.made = True if await self.mkdir(directory) else None
        return directory.made is True

    async def mkdir(self, directory: _Dir) -> bool:
        """Make a destination directory by ``makedirs``: whether it is made, its error emitted."""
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

        try:
            went = await self.fs_operation(makedirs())
        except Exception as error:
            await self._emit_event(({"name": directory.source}, error))
            return False
        if went:
            directory.entry = entries[0]
        return went

    async def done(
        self,
        entry: Entry,
        target: str,
        request: Coroutine[Any, Any, Any] | None,
        **counts: int,
    ) -> bool:
        """Send a request by `fs_operation`, and emit its outcome, counted: whether it went. None goes with no request."""
        try:
            went = request is None or await self.fs_operation(request)
        except Exception as error:
            await self._emit_event((entry, error))
            return False
        if went:
            _count(self.op, **counts)
            await self._emit_event(("done", entry["name"], target))
        return went

    async def map(self, entry: Entry, match: bool, parent_value: Any) -> Any:
        name = self.src.trim(entry["name"])
        entry = {**entry, "name": name}
        if not match:
            # On the way to the matches: its matches go in its destination.
            return self.directory(
                name, self.placement.way(self.dst, self.src, name), way=True
            )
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
            return await self.copy(entry, target, parent)
        if self.whole and not below:
            return await self.copy_match(entry, target, parent)
        # Made before its first file, in visit_child, or once found empty.
        return self.directory(name, target)

    async def visit_child(self, entry: Entry, parent_value: Any) -> bool:
        """Make a destination directory before its first file goes in it, where the destination requires it: whether it is there.

        Its listing told it is a directory, and the items are visited in
        turn: it is made once. One holding only directories is made by
        theirs, ``makedirs`` making parents.
        """
        if (
            not isinstance(parent_value, _Dir)
            or not self.rules.parents_required
            or entry["type"] == "directory"
        ):
            return True
        return await self.made(parent_value)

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

    async def copy(self, entry: Entry, target: StoragePath, parent: _Dir) -> bool:
        """Copy or move a file into its destination directory, made first where required, and not yet: whether it went."""
        self.found = True
        _count(self.op, files_found=1)
        if self.rules.parents_required and not await self.made(parent):
            return False  # Its directory's error tells.
        send = _send(
            self.transfer,
            self.dst,
            entry,
            target,
            move=self.move,
            missing=self.placement.missing_at(target),
            parent=parent.entry,
        )
        done = "files_moved" if self.move else "files_copied"
        return await self.done(entry, target, send, **{done: 1})

    async def copy_match(self, entry: Entry, target: StoragePath, parent: _Dir) -> Any:
        """A directory matched, where matches may go whole: by one request if its target is missing, else walked."""
        name = entry["name"]
        if name in self.roots and self.placement.prefix is None:
            # A path of a list, of unknown kind: only a directory goes whole.
            try:
                async with self.src.operation_limit:
                    found = await self.src.info(self.src.entry(name))
            except FileNotFoundError:
                return False  # Missing in a list: it matches nothing.
            if found["type"] != "directory":
                return await self.copy({**found, "name": name}, target, parent)
        goes = await self.goes_whole(target)
        if isinstance(goes, Exception):
            await self._emit_event((entry, goes))
            return False
        directory = self.directory(name, target)
        if not goes:
            return directory
        self.found = True
        needs_parent = not self.rules.implicit or self.rules.parents_required
        if parent.target and needs_parent and not await self.made(parent):
            return False
        tree = self.src.mv_tree if self.move else self.src.cp_tree
        root = "roots_renamed" if self.move else "roots_copied"
        return await self.done(
            entry, target, tree(entry, target, parent=parent.entry), **{root: 1}
        )

    async def goes_whole(self, target: StoragePath) -> bool | Exception:
        """Whether a match can go whole, its target missing: an error asking is returned."""
        if self.placement.missing_at(target):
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

    def descends(self, entry: Entry, value: Any) -> bool:
        # A file, refused, or gone whole: not listed.
        return isinstance(value, _Dir)

    async def failed(self, entry: Entry) -> Any:
        return False  # Kept, with all in it.

    async def reduce(
        self, entry: Entry, match: bool, value: Any, values: AsyncGenerator[Any]
    ) -> Any:
        if not match or not isinstance(value, _Dir):
            async for _ in values:
                pass
            # On the way, or a file's, a whole's or a refused path's outcome.
            return None if not match else value
        gone, items = True, 0
        async for below in values:
            items += 1
            gone &= below is True
        name = self.src.trim(entry["name"])
        if not items and _unlisted(self.src, {**entry, "name": name}, self.roots):
            raise FileNotFoundError(name)  # An object store's prefix with no key.
        self.found = True  # Listed: it is there.
        if not items:
            # An empty directory is made. With maxdepth, fsspec's copy makes
            # none, and a move leaves it where it is.
            if self.maxdepth is not None:
                return False
            gone &= await self.made(value)
        if not gone or not self.move:
            return gone
        source = {**entry, "name": name}
        # One with no object of its own is counted, with no request.
        rmdir = (
            _rmdir(self.src, source)
            if _rm_request(self.rules, source, self.roots, self.maxdepth)
            else None
        )
        return await self.done(source, value.target, rmdir, directories_moved=1)
