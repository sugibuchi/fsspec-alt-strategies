# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""A recursive copy and move that walk the tree and act while they walk, from a storage whose directories are real.

`_tree_cp` and `_tree_mv` are alternatives to fsspec's recursive ``copy``
and ``mv``. fsspec's lists the whole tree first, then copies each path.
These act in `common.tree`'s traversal's map-reduce, by `_TreeCopy`: each
destination directory made as its first file needs it, each file copied or
moved as its directory's listing finds it, and for a move each source
directory deleted once all in it went. The traversal's order is theirs, and
its parallelism too. `flat.cp`'s are the ones for object stores.

This module depends on `walk`, and `cp`, `glob`, `paths` and `transfer` of
`common`.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

from ..common.cp import _copies, _Copy, _count, _Dir
from ..common.glob import VisitDirectory
from ..common.paths import _check_maxdepth
from ..common.transfer import _moves_of, _transfer_of
from .walk import _MAX_RUNNING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Iterable, Sequence

    from fsspec_alt_strategies.states import CpState, MvState

    from ..common.handler import Entry, StorageHandler, StoragePath
    from ..common.operation import Operation
    from ..common.transfer import _Transfer
    from ..common.tree import PathTask, TreeTraversal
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
    matches share more than the root, e.g. a single file matched, which
    fsspec's puts into ``path2``. A list of paths and patterns copies each
    path it names or matches into ``path2``, under its name, with all in it,
    as ``cp -r`` places them: fsspec's ``copy`` flattens the directories'
    trees. Two of one name go to one place, the later replacing the earlier,
    as with fsspec's. A literal path missing in a list matches nothing, as
    fsspec's ``_expand_path`` leaves it out. Patterns are matched as
    `_tree_glob` matches them, in the traversal that copies.

    The tree is listed a directory per ``ils``, several at once. Each file is
    copied by ``cp_entry`` as its directory's listing finds it, and each
    destination directory is made once, before its first file, where the
    destination requires it, and for each empty directory. Within one
    storage, each file goes by the source's ``cp_file``, never in batches.

    With ``maxdepth``, it copies the files fsspec's ``copy`` copies with it:
    those at most ``maxdepth`` levels below ``path1``, or below a pattern's
    matches one level less. As fsspec's, it then makes no empty directory.

    The destination is described by ``dst`` and its ``profile``, unknown if
    it has none. Within one storage, ``dst`` is ``src``, and ``same_storage``
    is True: a path copied under itself is refused, and one onto itself is
    left as it is. Between two, ``cp_entry`` copies from one to the other, by
    default `transfer._across`, its data through the caller.

    Unlike fsspec's ``copy``, it keeps going past a failure, and reports each,
    as the storage raised it: the state's ``current`` is then its path. A
    directory failing to be made leaves out what goes in it, reported by its
    error alone. A copy cancelled or failed leaves what was copied so far.

    It wins over fsspec's ``copy`` on storages that list one directory per
    request: the copies start after the first listing. Between two storages,
    it wins over fsspec's way too, a ``get`` to local files then a ``put``: the
    data needs no local disk. On an object store it is correct, but
    `flat.cp`'s `_flat_cp` wins there.

    Within one storage, with the profile's ``copies_directories=True``, each
    directory matched is copied whole by one ``cp_tree``, where its target
    does not exist, and never with ``maxdepth``. That wins by far on storages
    copying a folder at once, such as Dropbox. One copied whole is yielded
    once, as ``(match, target)``.

    Once cancelled, it starts no new listing or copy, and yields the outcomes
    of the copies already sent. Closed, it waits for those copies without
    yielding them. Iterating it raises FileNotFoundError if ``path1`` does not
    exist, or matches nothing, and ValueError if ``path2`` is inside it within
    one storage.

    Requests: one ``dst_info`` for ``path2``, unless it ends with "/" or
    ``path1`` is a pattern or a list. One ``ils`` per directory, those on the
    way to a pattern's matches too. One ``cp_entry`` per file, and one
    ``dst_makedirs`` per destination directory with files or empty. A
    destination refusing to overwrite costs a ``dst_info``, a ``dst_rm_file``
    and a ``cp_entry`` more per file it refused. With ``copies_directories``,
    each directory matched first costs a ``dst_info`` of its target, unless
    ``path2`` was found missing: one copied whole then costs a
    ``dst_makedirs`` of its parent, and its ``cp_tree``. Each request holds a
    permit of the source's ``operation_limit``.

    The destination's profile's ``parents_required=False`` between two
    storages, ``copy_parents_required=False`` within one, or
    ``implicit_directories=True``, saves the ``dst_makedirs`` of each
    directory with files, as their copies create it. A directory known to
    exist needs none: ``path2`` found, or its parent, and within one storage,
    ``path1``'s parent.

    ``path1_entry``, the entry of ``path1`` as the caller found it, saves the
    listing of a single file. The primitives named ``dst_`` are the
    destination's. ``cp_entry(entry, destination)`` copies a file: by
    default, the source's ``cp_file`` within one storage, and
    `transfer._across` between two. ``same_storage`` is whether ``dst`` is
    ``src``, unless given. ``ils_kwargs`` go to each of the source's ``ils``.
    ``max_running`` bounds the directories in flight.

    The operation yields ``(source, destination)`` for each file copied, or an
    error, and its state is a `CpState`. The call raises ValueError if
    ``maxdepth`` is less than 1.
    """
    _check_maxdepth(maxdepth)
    cp_entry, same_storage = _transfer_of(src, dst, cp_entry, same_storage)
    return _copies(
        _TreeCopy,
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
    ``maxdepth``, it moves the files `_tree_cp` copies with it: a source
    directory is deleted once emptied, so those keeping a directory at the
    limit stay, and empty ones too. fsspec's deletes the whole source.

    Within one storage, with the profile's ``renames_directories=True``, each
    directory matched is moved whole by one ``mv_tree``, as `_tree_cp` copies
    one by ``cp_tree``: only where its target does not exist, as a rename onto
    an existing path differs among storages. That wins by far on storages
    renaming a directory at once, such as Azure Data Lake Storage Gen2, HDFS
    or a local disk.

    Requests: as `_tree_cp`, one ``mv_entry`` per file instead of its
    ``cp_entry``, and one ``rmdir`` per source directory. A destination's
    parent is made before any rename, unless the profile says ``mv_entry``
    makes it: ``implicit_directories=True``, or ``parents_required=False``
    between two storages, or ``renames_files=False`` and
    ``copy_parents_required=False`` within one. ``implicit_directories=True``
    within one storage saves each source directory's ``rmdir`` too, as one
    goes with its last file.

    The arguments are as `_tree_cp` takes them, and ``mv_entry(entry,
    destination)`` moves a file: given, a move uses no ``cp_entry``. The
    operation yields ``(source, destination)`` for each file and directory
    moved, or an error, and its state is an `MvState`. Cancelling, closing,
    and the errors raised, are as `_tree_cp`'s.
    """
    _check_maxdepth(maxdepth)
    _, mv_entry, same_storage = _moves_of(src, dst, cp_entry, mv_entry, same_storage)
    return _copies(
        _TreeCopy,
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


class _TreeCopy(_Copy):
    """`_tree_cp`'s and `_tree_mv`'s map-reduce, which acts: each file in its reduce, each directory made as its first file needs it.

    A path's value is whether all of it went: a move deletes a source
    directory then, and False keeps it, and each above it. Each outcome is
    emitted as the traversal's event as its request ends.
    """

    def task(self, engine: TreeTraversal, entry: Entry, **options: Any) -> PathTask:
        return VisitDirectory(engine, entry, self, self.src, **options)

    def events(
        self, engine: TreeTraversal, tasks: Iterable[PathTask]
    ) -> AsyncGenerator[Any]:
        return engine.events(tasks)

    async def ready(self, directory: _Dir, *, needed: bool = False) -> bool:
        """Whether a destination directory is there: made once, by the first to need it, where ``needed`` or required."""
        if directory.made is False and (needed or self.parents_required):
            directory.made = asyncio.ensure_future(self.make(directory))
        made = directory.made
        if isinstance(made, asyncio.Future):
            return await asyncio.shield(made)
        return made is not None

    async def make(self, directory: _Dir) -> bool:
        """Make a destination directory: whether it is made, its error emitted."""
        went = await self.makedirs(directory)
        if isinstance(went, Exception):
            await self._emit_event(({"name": directory.source}, went))
        return went is True

    async def done(
        self, entry: Entry, target: StoragePath, went: bool | Exception, **counts: int
    ) -> bool:
        """Emit a request's outcome, counted: whether it went."""
        if isinstance(went, Exception):
            await self._emit_event((entry, went))
            return False
        if went:
            _count(self.op, **counts)
            await self._emit_event(("done", entry["name"], target))
        return went

    async def copy_file(self, entry: Entry, target: StoragePath, parent: _Dir) -> bool:
        if not await self.ready(parent):
            return False  # Its directory's error tells.
        went = await self.write(lambda: self.send(entry, target, parent))
        done = "files_moved" if self.move else "files_copied"
        return await self.done(entry, target, went, **{done: 1})

    async def copy_whole(self, entry: Entry, directory: _Dir) -> bool:
        parent = directory.parent
        assert parent is not None
        if self.whole_parent(directory) and not await self.ready(parent, needed=True):
            return False
        tree = self.src.mv_tree if self.move else self.src.cp_tree
        went = await self.write(
            lambda: tree(entry, directory.target, parent=parent.entry)
        )
        root = "roots_renamed" if self.move else "roots_copied"
        return await self.done(entry, directory.target, went, **{root: 1})

    async def make_empty(self, directory: _Dir) -> bool:
        return await self.ready(directory, needed=True)

    async def remove_dir(self, entry: Entry, directory: _Dir) -> bool:
        went = await self.rmdir(entry)
        return await self.done(entry, directory.target, went, directories_moved=1)
