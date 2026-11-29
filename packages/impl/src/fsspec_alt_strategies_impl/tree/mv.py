# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""Recursive moves that walk the tree and move while they walk: one for trees, one for keys.

`_tree_mv` and `_flat_mv` are alternatives to fsspec's recursive ``mv``.
fsspec's copies the whole tree, then deletes it, each stage listing the tree
first. Both move as the traversal lists, as `cp`'s `_tree_cp` and `_flat_cp`
copy:

- `_tree_mv` moves each file as its directory's listing finds it, and
  deletes each source directory once all in it went;
- `_flat_mv` sends the keys in batches, by renames or by copies then
  deletions, as the profile says.

Where the handler's ``mv_tree`` moves a directory in one request, as a
storage's rename does, the profile says so. Each then moves each match whole
with it where it can, and walks only what it cannot move so.

This module depends on `cp` and `walk`, and `paths` and `transfer` of `common`.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..common.paths import _check_maxdepth
from ..common.transfer import _moves_of
from .cp import _copies, _FlatCopy, _TreeCopy
from .walk import _MAX_RUNNING

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fsspec_alt_strategies.states import MvState

    from ..common.handler import StorageHandler, StoragePath
    from ..common.operation import Operation
    from ..common.transfer import _Transfer
    from .handler import TreeFileOperationHandler

__all__: list[str] = []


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

    It places the paths as `_tree_cp` places them, as fsspec's ``mv`` with
    ``recursive=True`` does. Existing files are overwritten, as fsspec's
    ``mv`` does. A list's paths go into ``path2`` under their names, with
    their trees: unlike fsspec's ``mv``, which flattens them. A path whose
    name another path takes first yields a FileExistsError, and stays.

    The tree is listed a directory per ``ils``, as `_tree_cp` lists it. Each
    file is moved by one ``mv_entry`` as its directory's listing finds it, and
    each source directory is deleted once all in it moved, so the deepest go
    first. A destination directory is made before the first file goes in it,
    as the destination needs it, and for each empty directory. Within one
    storage, each file goes by the source's ``mv_file``, never in batches:
    `_flat_mv` sends them so.

    The destination is described by ``dst`` and its ``profile``, unknown if
    it has none. Within one storage, ``dst`` is ``src``, and ``same_storage``
    is True. Between two, ``mv_entry`` copies a file to the other storage,
    then deletes it: by default ``cp_entry``, then the source's ``rm_file``.
    A path may then go to the same path, or under it, and nothing is moved
    whole.

    Unlike fsspec's ``mv``, it keeps going past a failure, and reports each. A
    file that failed to move stays where it was, and so do the directories
    above it. A storage refusing to overwrite yields a FileExistsError for
    each file already at its destination, as fsspec's ``mv`` raises one.

    It wins over fsspec's ``mv`` on storages that list one directory per
    request and rename nothing in one request: the moves then start after the
    first listing, not after the whole tree is listed twice. On an object
    store it is correct, but `_flat_mv` wins there.

    Within one storage, with the profile's ``renames_directories=True``,
    ``mv_tree`` moves a directory with all in it, in one request. Each
    directory matched is then moved whole by one ``mv_tree``, where it can
    be. That wins by far on storages renaming a directory at once, such as
    Azure Data Lake Storage Gen2, HDFS or a local disk. A match goes whole
    only to a destination that does not exist, as a rename onto an existing
    path differs among storages. Into an existing directory, its contents
    merge, and its files are moved one by one. So are those of ``path1``
    ending with "/", whose contents go onto ``path2``. A match moved whole is
    yielded once, as ``(match, target)``: what is in it is neither listed nor
    yielded.

    With the profile's ``case_sensitive=False``, within one storage, paths
    are compared folded. A single path moved onto itself in another case,
    e.g. "Dir" to "DIR", is renamed by one ``mv_tree``, as a match going to a
    missing destination: the destination found would be the path itself. It
    needs ``renames_directories=True``, for a file too: else, iterating raises
    ValueError, as no file by file move renames a directory.

    With ``maxdepth``, it moves the files `_tree_cp` copies with it, and
    nothing is moved whole. A source directory is deleted once emptied, so
    those keeping a directory at the limit stay, and empty ones stay too.
    fsspec's ``mv`` copies as its ``copy`` does with ``maxdepth``, but then
    deletes the whole source tree, deeper files too. This keeps them.

    Once cancelled, it starts no new listing or move, and yields the outcomes
    of the moves already sent. Closed, it waits for those moves without
    yielding them, as their outcome would otherwise be unknown. Iterating it
    raises FileNotFoundError if ``path1`` does not exist, or matches nothing,
    and ValueError if ``path2`` is inside it within one storage.

    Requests: as `_tree_cp`, with one ``mv_entry`` per file instead of its
    ``cp_entry``, and one ``rm_dir`` per source directory. With
    ``renames_directories``, each directory matched first costs a ``dst_info``
    of its target, unless ``path2`` was found missing. One moving whole then
    costs a ``dst_makedirs`` of its parent, and its ``mv_tree``: nothing more.
    Each request holds a permit of the source's ``operation_limit`` while it
    runs.

    A destination's parent is made before any rename, as ``mv_entry`` and
    ``mv_tree`` are called only where the parent exists. The destination's
    profile saves the ``dst_makedirs`` of each directory with files only where
    ``mv_entry`` writes or copies, creating the directory: between two
    storages, by ``parents_required=False``, or within one with
    ``renames_files=False``, by ``copy_parents_required=False``. Its
    ``implicit_directories=True`` saves those, and within one storage the
    ``rm_dir`` of each source directory too, as a directory goes with its last
    file. It alone saves the ``dst_makedirs`` before a directory is moved
    whole.

    The primitives are named above as the handlers' own: ``ils`` and
    ``mv_tree`` are the source's, ``rm_dir`` its ``rmdir``, and ``dst_info``
    and ``dst_makedirs`` the destination's ``info`` and ``makedirs``.

    ``src`` is the handler moved from, and ``dst`` the one moved to, ``src``
    again within one storage. ``path1`` is a directory, a file, a glob
    pattern, or a list of them, as the source's ``ils`` takes paths.
    ``mv_entry(entry, destination)`` moves a file by its source entry, as its
    listing gave it: by default, the source's ``mv_file`` within one storage.
    Between two, it defaults to ``cp_entry(entry, destination)``, then the
    source's ``rm_file``. ``cp_entry`` copies a file, as `_tree_cp` takes it:
    by default `transfer._across`. Given ``mv_entry``, a move uses no
    ``cp_entry``. ``same_storage`` is whether ``dst`` is ``src``, unless
    given. ``maxdepth`` of 1 moves only the files in ``path1``.
    ``path1_entry`` is as `_tree_cp` takes it. ``ils_kwargs`` go to each of
    the source's ``ils``.

    The operation yields ``(source, destination)`` for each file and directory
    moved, or an error, and its state is an `MvState`. The call raises
    ValueError if ``maxdepth`` is less than 1.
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
        batching=False,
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

    It lists as `_flat_cp` lists, one ``ils_recursive`` per root, and the
    operation sends the keys as they come. Within one storage, unless
    ``mv_entry`` is given, they go to the source's ``mv_files``, in batches
    of its ``mv_batch_size``: by default each by ``mv_file``. Where the
    profile declares ``renames_files=False``, as on S3, a move is a copy then
    a deletion: the keys go to ``cp_files`` in batches of ``cp_batch_size``,
    then those copied to ``rm_files`` in batches of ``rm_batch_size``, even
    once cancelled, so that none stays in both places. Else each goes by
    ``mv_entry``.

    A source directory with a marker, an entry with ``"marker"``, and each
    root emptied, which may have one, are deleted by ``rm_files`` once their
    round's keys went. One whose key stayed is still implied by it. Other
    source directories send nothing: they go with their last key. Each is
    yielded, and counted, as moved.

    It wins over fsspec's ``mv`` on object stores, and more on those deleting
    or copying many keys by one request: the moves start after the first
    page, not after the last. On a storage whose directories are real,
    `_tree_mv` wins.

    Placement, patterns, lists, ``maxdepth``, the destination's directories,
    cancelling, closing, and the errors raised and yielded are as
    `_tree_mv`'s. A key its batch refused yields its error, and stays. A
    batch failing whole yields one error.

    Requests: as `_flat_cp`, with the keys moved instead, and one
    ``rm_files`` per batch of markers and roots.

    The arguments are as `_tree_mv` takes them. The operation yields
    ``(source, destination)`` for each key and directory moved, or an error,
    and its state is an `MvState`. The call raises ValueError if ``maxdepth``
    is less than 1, and iterating it if a batch size it reads is.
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
        batching=same_storage and given is None,
        ils_kwargs=ils_kwargs,
        max_running=max_running,
    )
