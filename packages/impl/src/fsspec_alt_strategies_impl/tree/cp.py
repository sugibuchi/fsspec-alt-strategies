# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""Recursive copies and moves that walk the tree and copy while they walk: one for trees, one for keys.

`_tree_cp` and `_flat_cp` are alternatives to fsspec's recursive ``copy``,
and `mv`'s `_tree_mv` and `_flat_mv` to its ``mv``. fsspec's lists the whole
tree first, then copies each path. These copy as `common.tree`'s traversal
lists:

- `_tree_cp`, for a source whose directories are real, copies in the
  traversal's map-reduce: each destination directory as its files need it,
  each file as its directory's listing finds it, and for a move each source
  directory once all in it went. The traversal's order and parallelism are
  the copy's;
- `_flat_cp`, for an object store, only lists in the traversal: it emits the
  operations, which the operation sends in batches, e.g. by ``cp_files``. No
  order needs keeping but a directory's before what goes in it.

Both place the paths by `_Places`, as fsspec's ``copy`` does, and the
destination may be any storage: its profile tells what each needs.

This module depends on `glob`, `rm` and `walk`, and `glob`, `handler`,
`operation`, `paths`, `patterns`, `strategy`, `transfer` and `tree` of
`common`.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
from contextlib import aclosing
from dataclasses import replace
from glob import has_magic
from typing import TYPE_CHECKING, Any, cast

from fsspec_alt_strategies.profile import UNKNOWN
from fsspec_alt_strategies.states import CpState, MvState

from ..common.glob import PathAction, TraverseSubtree, VisitDirectory
from ..common.handler import FileTransfer, StoragePath
from ..common.operation import Operation
from ..common.paths import _check_maxdepth
from ..common.patterns import _Search
from ..common.rm import _check_found
from ..common.strategy import _check_batch_size
from ..common.transfer import _transfer_of
from ..common.tree import TreeTraversal, _write
from .glob import _search_roots, _shared_start
from .walk import _MAX_RUNNING

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable, Sequence

    from ..common.handler import Entry, StorageHandler
    from ..common.transfer import _Transfer
    from ..common.tree import PathTask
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

    A glob pattern copies each path it matches, and all in it. Their paths
    below the pattern's literal root, e.g. ``data`` for ``data/*/x``, are kept
    under ``path2``. fsspec's ``copy`` keeps them below the matches' common
    prefix, which is known only once all are found: so they differ where all
    the matches share more than the root, e.g. a single file matched, which
    fsspec's puts into ``path2``. The pattern is matched as `_tree_glob`
    matches it, in the traversal that copies: each match goes as soon as it
    is found.

    A list of paths and patterns copies each path it names or matches into
    ``path2``, under its name, with all in it, as ``cp -r`` places them.
    fsspec's ``copy`` flattens the directories' trees: each file in them goes
    straight into ``path2``. Two paths of the same name would go to the same
    place: the first, a literal path before a match, in path order, is
    copied, and each other yields a FileExistsError, as GNU's ``cp`` reports
    it. A literal path missing in a list matches nothing, as fsspec's
    ``_expand_path`` leaves it out.

    The tree is listed a directory per ``ils``, several at once, never by
    ``ils_recursive``: so the copies run as parallel as the listings. Each
    file is copied by ``cp_entry`` as its directory's listing finds it, and
    each destination directory is made before the first file goes in it, as
    the profile requires, and for each empty directory. Within one storage,
    each file goes by the source's ``cp_file``, never in batches: `_flat_cp`
    sends them so.

    With ``maxdepth``, it copies the files fsspec's ``copy`` copies with it:
    those at most ``maxdepth`` levels below ``path1``, or below a pattern's
    matches one level less. Directories deeper are not listed. As fsspec's, it
    then makes no empty directory.

    The destination is described by ``dst`` and its ``profile``, unknown if
    it has none. Within one storage, ``dst`` is ``src``, and ``same_storage``
    is True: a path copied under itself is refused, and one onto itself is
    left as it is. Between two, ``cp_entry`` copies from one to the other, by
    default `transfer._across`, its data through the caller.

    A storage may list two files of one name in a directory, as Google Drive
    holds them. The first goes, and each other yields a FileExistsError, as
    GNU's ``cp`` refuses two sources onto one destination. A move leaves it,
    and its directory, where they are.

    Unlike fsspec's ``copy``, it keeps going past a failure, and reports each,
    as the storage raised it: the state's ``current`` is then its path. A
    directory failing to be made leaves out what goes in it, reported by its
    error alone. A copy cancelled or failed leaves what was copied so far.

    It wins over fsspec's ``copy`` on storages that list one directory per
    request: the copies then start after the first listing, not after the
    whole tree is listed. Between two storages, it wins over fsspec's way
    too, a ``get`` to local files then a ``put``: the data needs no local
    disk. On an object store it is correct, but lists each directory apart,
    and sends each file apart: `_flat_cp` wins there.

    Within one storage, with the profile's ``copies_directories=True``, each
    directory matched is copied whole by one ``cp_tree`` where it can be:
    only to a destination that does not exist, and never with ``maxdepth``.
    That wins by far on storages copying a folder at once, such as Dropbox.
    A match copied whole is yielded once, as ``(match, target)``: what is in
    it is neither listed nor yielded.

    With the profile's ``case_sensitive=False``, within one storage, paths
    are compared folded.

    Once cancelled, it starts no new listing or copy, and yields the outcomes
    of the copies already sent. Closed, it waits for those copies without
    yielding them. Iterating it raises FileNotFoundError if ``path1`` does not
    exist, or matches nothing, and ValueError if ``path2`` is inside it within
    one storage.

    Requests: one ``dst_info`` for ``path2``, unless it ends with "/" or
    ``path1`` is a pattern or a list. One ``ils`` per directory, those on the
    way to a pattern's matches too. One ``cp_entry`` per file, and one
    ``dst_makedirs`` per destination directory with files or empty. A
    destination refusing to overwrite costs a ``dst_info``, a
    ``dst_rm_file`` and a ``cp_entry`` more per file it refused. With
    ``copies_directories``, each directory matched first costs a ``dst_info``
    of its target, unless ``path2`` was found missing. One copied whole then
    costs a ``dst_makedirs`` of its parent, and its ``cp_tree``: nothing
    more. Each request holds a permit of the source's ``operation_limit``.

    The destination's profile's ``parents_required=False`` between two
    storages, ``copy_parents_required=False`` within one, or
    ``implicit_directories=True``, saves the ``dst_makedirs`` of each
    directory with files, as their copies create it. Its
    ``parents_required=True`` makes every directory before what is in it,
    those holding only directories too, unless ``maxdepth`` is given. A
    directory known to exist needs none: ``path2`` found, or its parent, and
    within one storage, ``path1``'s parent.

    ``path1_entry``, the entry of ``path1`` as the caller found it, saves the
    listing of a single file: it is copied as the entry says.

    The primitives are named above as the handlers' own: ``ils`` and
    ``cp_tree`` are the source's, and ``dst_info``, ``dst_makedirs`` and
    ``dst_rm_file`` the destination's ``info``, ``makedirs`` and ``rm_file``.

    ``src`` is the handler copied from, and ``dst`` the one copied to, ``src``
    again within one storage. ``path1`` is a directory, a file, a glob
    pattern, or a list of them, as the source's ``ils`` takes paths.
    ``cp_entry(entry, destination)`` copies a file: by default, the source's
    ``cp_file`` within one storage, and `transfer._across` between two.
    ``same_storage`` is whether ``dst`` is ``src``, unless given.
    ``maxdepth`` of 1 copies only the files in ``path1``. ``ils_kwargs`` go
    to each of the source's ``ils``. ``max_running`` bounds the directories
    in flight.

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
        batching=False,
        ils_kwargs=ils_kwargs,
        max_running=max_running,
    )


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
    whatever the profile's ``recursive_ls``. The traversal only lists, and
    emits what each key needs: the operation sends it as it comes. Within one
    storage, unless ``cp_entry`` is given, the keys go to the source's
    ``cp_files``, in batches of its ``cp_batch_size``, as it is once open: by
    default each by ``cp_file``. Else each goes by ``cp_entry``.

    The operation reads the traversal's operations in rounds: those emitted
    while the last round was sent, up to the larger of 16 and the batch size.
    In a round, the destination directories go first, then the keys, its
    batches at once. A directory's marker is not copied: the destination
    makes its own directories, as its profile says.

    It wins over fsspec's ``copy`` on object stores, whose tree one request
    lists, and more on those copying many keys by one request: the copies
    start after the first page, not after the last. On a storage whose
    directories are real, it lists all below a root at once: `_tree_cp`
    lists them a directory at a time, in parallel.

    Placement, patterns, lists, ``maxdepth``, the destination's directories,
    cancelling, closing, and the errors raised and yielded are as
    `_tree_cp`'s. A key its batch refused yields its error, and one the
    destination refused to overwrite is replaced alone. A batch failing whole
    yields one error.

    Requests: as `_tree_cp`, but the listing, one ``ils_recursive`` per root,
    narrowed to what its matches start with where the profile declares
    ``recursive_ls_with_prefix``, and the keys, one ``cp_files`` per batch.

    The arguments are as `_tree_cp` takes them. The operation yields
    ``(source, destination)`` for each key copied, or an error, and its state
    is a `CpState`. The call raises ValueError if ``maxdepth`` is less than 1,
    and iterating it if the handler's ``cp_batch_size`` is, read once it is
    open.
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
        batching=same_storage and given is None,
        ils_kwargs=ils_kwargs,
        max_running=max_running,
    )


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
    batching: bool,
    ils_kwargs: dict[str, Any] | None,
    max_running: int,
) -> Operation[tuple[str, str], Any]:
    """The operation of a copy, or of a move, by ``kind``'s map-reduce: ``transfer`` sends each file.

    `_Places` reads the profile and where the paths given go. One traversal
    then matches them, its action placing each match as it is found.
    """
    state: CpState | MvState = MvState(directories_moved=0) if move else CpState()
    single = isinstance(path1, str) and not has_magic(path1)

    async def run(op: Operation[tuple[str, str], Any]) -> AsyncGenerator[Any]:
        places = _Places(
            src, dst, move=move, same_storage=same_storage, maxdepth=maxdepth
        )
        await places.open(batching)
        if not await places.place(path1, path2, path1_entry):
            return  # Onto itself: left as it is.
        engine = TreeTraversal(
            max_running=max_running,
            max_events=max(16, places.largest_batch),  # Enough to fill a batch.
            split=src.segments,
        )
        op._on_cancel = engine.cancel
        if places.whole:
            _count(op, **{"roots_renamed" if move else "roots_copied": 0})
        roots = _search_roots(src, path1, maxdepth=maxdepth)
        action = kind(
            engine._emit_event,
            op,
            places,
            {root for root, _ in roots},
            transfer,
            # A path ending with "/" goes as its contents, never whole.
            whole=places.whole and not (isinstance(path1, str) and path1.endswith("/")),
            missing_raises=single,
        )
        tasks = [
            action.task(
                engine,
                places.known.get(root) or {"name": root, "type": "directory"},
                patterns=group,
                maxdepth=maxdepth,
                expand=True,
                missing_raises=single,
                ils_kwargs=ils_kwargs,
            )
            for root, group in roots
        ]
        outcomes = action.outcomes(engine, tasks)
        try:
            async with aclosing(outcomes):
                async for event in outcomes:
                    yield action.outcome(event)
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


class _IntoItself(ValueError):
    """A copy or a move of a path into itself, within one storage: refused whole, as fsspec's is."""


# Where the paths go, and what is known of the destination.


class _Places:
    """Where a copy's or move's paths go, as fsspec's ``copy`` places them, and how the destination takes them.

    `open` reads the destination's profile. `place` reads where the paths
    given go: a single path into an existing directory, or onto its
    destination, a pattern's matches under its literal root, and a list's
    paths under their names. `top` then places each match, as the traversal
    finds it, and `below` each path below one, under its directory.

    What it knows of the destination is only what placing the paths found:
    ``path2``, missing or existing, and the directories known to exist.
    """

    def __init__(
        self,
        src: TreeFileOperationHandler,
        dst: StorageHandler,
        *,
        move: bool,
        same_storage: bool,
        maxdepth: int | None,
    ) -> None:
        self.src = src
        self.dst = dst
        self.move = move
        self.same_storage = same_storage
        self.maxdepth = maxdepth

        # Read from the destination's profile, by open.
        self.profile = UNKNOWN
        self.implicit_directories = False
        self.parents_required = True
        self.parents_first = False
        self.case_insensitive = False
        self.whole = False
        self.batching = False
        self.copies = False

        # A match goes under base: in place of prefix, or for a list under its
        # name, each target claimed once.
        self.base = StoragePath("")
        self.prefix = ""
        self.listed = False
        self.claimed: dict[StoragePath, str] = {}
        # The literal paths of a list whose name another took first.
        self.refused: dict[str, FileExistsError] = {}
        # A single path's entry, as the caller found it.
        self.known: dict[str, Entry] = {}
        # A move onto itself in another case: the root renamed whole.
        self.recased = False

        # The destination's paths found missing, and its directories known to
        # exist, with their entries where found.
        self.missing: set[str] = set()
        self.existing: set[str] = set()
        self.dirs: dict[str, Entry | None] = {}
        # The destination directory of base, once a path goes in it.
        self.base_dir: _Dir | None = None

    async def open(self, batching: bool) -> None:
        """Open both handlers, and read from the destination's profile how the paths go."""
        await self.src.open()
        await self.dst.open()  # A plain filesystem a router copies to: unknown.
        profile = self.profile = self.dst.profile
        within = self.same_storage
        implicit = bool(profile.implicit_directories)
        # Unknown, directories are made first. Within one storage, a file goes
        # by the storage's own copy or move, whose parents the profile tells.
        declared = profile.copy_parents_required if within else profile.parents_required
        self.parents_required = declared is not False and not implicit
        if self.move and within and not implicit and profile.renames_files is not False:
            self.parents_required = True  # A rename makes no parent, as a write may.
        # A move between two storages makes its directories, as it deletes them.
        self.implicit_directories = implicit and (within or not self.move)
        # One directory per request, its parent existing: each made before all
        # below it. Not with maxdepth, as fsspec's copy makes no empty one then.
        self.parents_first = (
            self.parents_required
            and profile.parents_required is True
            and self.maxdepth is None
        )
        self.case_insensitive = within and profile.case_sensitive is False
        # Only within one storage does the profile tell how a directory goes
        # whole. One gone whole would take what is deeper than maxdepth along.
        whole = profile.renames_directories if self.move else profile.copies_directories
        self.whole = within and bool(whole) and self.maxdepth is None
        self.batching = batching
        # A move renaming no file copies its files, then deletes the sources in
        # batches: an object store's move sends one deletion per batch.
        self.copies = self.move and batching and profile.renames_files is False
        for name in self.batch_sizes():
            _check_batch_size(getattr(self.src, name), name)

    def batch_sizes(self) -> list[str]:
        """The names of the source's batch sizes the copy reads."""
        if not self.batching:
            return []
        elif self.copies:
            return ["cp_batch_size", "rm_batch_size"]
        else:
            return ["mv_batch_size" if self.move else "cp_batch_size"]

    @property
    def largest_batch(self) -> int:
        """The largest batch sent: the traversal holds as many events."""
        return max([1, *(getattr(self.src, n) for n in self.batch_sizes())])

    async def place(
        self,
        path1: StoragePath | Sequence[StoragePath],
        path2: StoragePath,
        path1_entry: dict[str, Any] | None,
    ) -> bool:
        """Read where the paths given go: False for a single path onto itself, left as it is."""
        self.base = self.dst.verified(path2)  # ValueError if refused.
        if not isinstance(path1, str):
            self.listed = True
            # A literal path's target is known: claimed first, in path order.
            for given in sorted(p for p in path1 if not has_magic(p)):
                source = self.src.trim(given)
                try:
                    self.top(source)
                except FileExistsError as error:
                    self.refused[source] = error
            return True
        if has_magic(path1):
            # The pattern's literal root, e.g. "data" for "data/*/x".
            self.prefix = _Search(self.src.trim(path1), False, True, None).root
            return True
        return await self.place_single(path1, path2, path1_entry)

    async def place_single(
        self, path1: StoragePath, path2: StoragePath, entry: dict[str, Any] | None
    ) -> bool:
        """A single path goes into ``path2`` if a directory, or ending with "/", else onto it: False if onto itself."""
        root = self.prefix = self.src.trim(path1)
        destination = self.base
        if entry is not None:
            self.known[root] = {**entry, "name": root}
        if self.same_storage and self.fold(root) == self.fold(destination):
            # Onto itself: left as it is, unless a move to another case, which
            # only a rename of the root whole does.
            recased = self.move and root != destination
            if not recased or path1.endswith("/") or path2.endswith("/"):
                return False
            self.place_recased(root, destination)
            return True
        into = path2.endswith("/") or await self.found_directory(destination)
        if into and not path1.endswith("/"):
            self.base = self.dst.join(destination, self.src.name(root))
        if self.same_storage:
            self.dirs.setdefault(self.parent(root), None)  # The root's parent exists.
            folded, target = self.fold(root), self.fold(self.base)
            if not root or target.startswith(folded + "/"):
                verb = "move" if self.move else "copy"
                raise ValueError(f"Cannot {verb} {root!r} into itself: {self.base!r}")
        return True

    def place_recased(self, root: str, destination: StoragePath) -> None:
        """A move onto itself in another case: the root renamed whole, its destination found the root itself."""
        if not self.whole:
            raise ValueError(
                f"Cannot move {root!r} to {destination!r}, itself in another"
                " case: the storage renames nothing whole"
            )
        self.missing.add(destination)
        self.dirs.setdefault(self.src.parent(root), None)
        self.recased = True

    async def found_directory(self, destination: StoragePath) -> bool:
        """Whether ``path2`` is a directory, by its ``info``: what it found is known."""
        try:
            found = await self.dst.info(self.dst.entry(destination))
        except FileNotFoundError:
            self.missing.add(destination)
            return False
        self.existing.add(destination)
        if found["type"] == "directory":
            self.dirs[destination] = found
            return True
        self.dirs.setdefault(self.parent(destination), None)
        return False

    def top(self, source: str) -> StoragePath:
        """Where a match goes: ValueError if refused, _IntoItself into itself, FileExistsError if another took it first."""
        if source in self.refused:
            raise self.refused[source]
        if self.listed:
            target = self.dst.join(self.base, self.src.name(source))
            if (other := self.claimed.setdefault(target, source)) != source:
                doing = "Moving" if self.move else "Copying"
                error = FileExistsError(target)
                error.add_note(
                    f"{doing} {source!r} to {target!r} skipped: {other!r} goes there too."
                )
                raise error
        else:
            target = self.target(source)
        folded, into = self.fold(source), self.fold(target)
        # A list's path in place is left; a pattern's match is refused, as
        # fsspec's is unless it is the only one, which one pass cannot know.
        onto = into == folded and not self.listed
        if (
            self.same_storage
            and not self.recased
            and (not source or onto or into.startswith(folded + "/"))
        ):
            verb = "move" if self.move else "copy"
            raise _IntoItself(f"Cannot {verb} {source!r} into itself: {target!r}")
        return target

    def target(self, source: str) -> StoragePath:
        """Where a path under ``prefix`` goes under ``base``, each name checked by the destination's ``join``: ValueError if refused."""
        return self.dst.join(self.base, source[len(self.prefix) :].lstrip("/"))

    def way(self, source: str) -> StoragePath | None:
        """Where the matches in a directory on the way to them go: None where it maps to no destination directory."""
        if self.listed:
            return self.base
        if (
            source == self.prefix
            or source.startswith(self.prefix + "/")
            or not self.prefix
        ):
            return self.target(source)
        return None

    def onto_itself(self, source: str, target: str) -> bool:
        """Whether a list's path goes onto itself, within one storage: it is left as it is."""
        return (
            self.same_storage
            and not self.recased
            and self.fold(target) == self.fold(source)
        )

    def fold(self, path: str) -> str:
        """A path as the storage compares it."""
        return path.lower() if self.case_insensitive else path

    def parent(self, path: str) -> str:
        """A destination path's parent: "" at the root."""
        try:
            return self.dst.parent(path)
        except ValueError:
            return ""

    def known_missing(self, path: str) -> bool:
        """Whether a destination, or a directory above it, was found missing: so is all below it."""
        path = path.rstrip("/")
        while path:
            if path in self.missing:
                return True
            path = path.rpartition("/")[0]
        return False

    def directory(
        self, source: str, target: StoragePath | str, parent: _Dir | None = None
    ) -> _Dir:
        """A destination directory, as placing the paths knows it: made if it is known to exist.

        ``path2``'s is one, whatever goes in it: a list's paths all do.
        """
        if target == self.base and self.base_dir is not None:
            return self.base_dir
        exists = not target or target == self.dst.root or target in self.dirs
        directory = _Dir(
            source,
            StoragePath(target),
            parent,
            missing=(parent is not None and parent.missing)
            or self.known_missing(target),
            exists=exists,
            entry=self.dirs.get(target),
        )
        if target == self.base:
            self.base_dir = directory
        return directory


class _Dir:
    """A destination directory, as the copy fills it: whether it is made, and its entry for what goes in it.

    ``made`` is True once made or known to exist, None once failing to be,
    and False before. ``names`` are those of the files gone into it from one
    source directory: a second of one name, as Google Drive lists, would go
    where the first went.
    """

    __slots__ = (
        "emitted",
        "entry",
        "lock",
        "made",
        "missing",
        "names",
        "parent",
        "source",
        "target",
    )

    def __init__(
        self,
        source: str,
        target: StoragePath,
        parent: _Dir | None,
        *,
        missing: bool,
        exists: bool,
        entry: Entry | None = None,
    ) -> None:
        # The source path it is made for, which its error names.
        self.source = source
        self.target = target
        self.parent = parent
        self.missing = missing
        self.made: bool | None = exists
        self.entry = entry
        self.names: set[str] = set()
        self.lock: asyncio.Lock | None = None
        self.emitted = False

    @property
    def parent_entry(self) -> Entry | None:
        """The entry of the directory this one is made in, where known."""
        return None if self.parent is None else self.parent.entry


class _Match:
    """A path's ``map`` value, below a match or one itself: its source, its destination, and the directory it goes in.

    A directory's own destination directory is ``dir``. ``top`` is whether
    the path is a match, and ``whole`` whether it goes whole by one request.
    """

    __slots__ = ("dir", "name", "parent", "target", "top", "whole")

    def __init__(
        self,
        name: str,
        target: StoragePath,
        parent: _Dir,
        *,
        top: bool,
        dir: _Dir | None = None,
    ) -> None:
        self.name = name
        self.target = target
        self.parent = parent
        self.top = top
        self.dir = dir
        self.whole = False


class _Way:
    """The ``map`` value of a directory on the way to the matches: the destination directory its matches go in, if any."""

    __slots__ = ("dir",)

    def __init__(self, dir: _Dir | None) -> None:
        self.dir = dir


_REFUSED: Any = object()
"""The ``map`` value of a path refused, its error emitted, or left in place: nothing below it is traversed."""


def _done(source: str, target: str) -> tuple[str, str, str]:
    return ("done", source, target)


def _count(op: Operation[Any, Any], **counts: int) -> None:
    """Count in the state what was done, as it is: yielded or not, e.g. once closed."""
    state = op.state
    op.state = replace(
        state, **{k: (getattr(state, k) or 0) + v for k, v in counts.items()}
    )


# The map-reduce both copies share: placing each path.


class _Copy(PathAction):
    """What both copies share: placing each path, as `_Places` says, and the outcomes the operation yields.

    `map` gives a match a `_Match` placed by `_Places.top`, and a path below
    one a `_Match` under its directory's. A directory on the way to the
    matches gets a `_Way`, and a path refused `_REFUSED`, its error emitted.
    A subclass acts on them in `reduce`. The outcomes are ``("done", source,
    destination)`` and ``(entry, error)``.
    """

    # Whether a second file of one name in a directory is refused, as a
    # storage holding them lists: an object store's keys are unique.
    duplicate_names = True

    def __init__(
        self,
        emit_event: Any,
        op: Operation[Any, Any],
        places: _Places,
        roots: set[str],
        transfer: _Transfer,
        *,
        whole: bool,
        missing_raises: bool,
    ) -> None:
        super().__init__(emit_event)
        self.op = op
        self.places = places
        self.src = places.src
        self.dst = places.dst
        # The trees' roots, made from the paths given, not listed: their
        # entries prove nothing exists. A root missing is the task's to tell.
        self.roots = roots
        self.transfer = transfer
        self.whole = whole
        # A path of a list, of unknown kind, is not the one path given.
        self.missing_raises = missing_raises
        # Whether any path matched was found: none raises, as with fsspec's copy.
        self.found = False
        self.done = "files_moved" if places.move else "files_copied"

    def task(self, engine: TreeTraversal, entry: Entry, **options: Any) -> PathTask:
        """A tree's root task."""
        raise NotImplementedError

    def outcomes(
        self, engine: TreeTraversal, tasks: Iterable[PathTask]
    ) -> AsyncGenerator[Any]:
        """Run the traversal: the outcomes, and the events it passes on, e.g. a listing's error."""
        raise NotImplementedError

    def outcome(self, event: Any) -> tuple[str, str] | Exception:
        """What the operation yields of an outcome, its state's current its source."""
        state = self.op.state
        if event[0] == "done":
            self.op.state = replace(state, current=event[1])
            return event[1], event[2]
        entry, error = event
        current = self.src.trim(entry["name"]) or state.current
        self.op.state = replace(state, current=current, errors=state.errors + 1)
        return cast("Exception", error)

    async def error(self, entry: Entry, error: Exception) -> None:
        await self._emit_event((entry, error))

    async def map(self, entry: Entry, match: bool, parent_value: Any) -> Any:
        name = self.src.trim(entry["name"])
        if not match:
            # Only on the way to the matches.
            way = self.places.way(name)
            return _Way(None if way is None else self.places.directory(name, way))
        if parent_value is None or isinstance(parent_value, _Way):
            return await self.place(entry, name, parent_value)
        parent: _Match = parent_value
        assert parent.dir is not None
        try:
            target = self.dst.join(parent.target, self.src.segments(name)[-1])
        except ValueError as error:
            await self.error(entry, error)
            return _REFUSED
        if entry["type"] != "directory":
            if not await self.unique(name, target, parent.dir):
                return _REFUSED
            return _Match(name, target, parent.dir, top=False)
        found = _Match(name, target, parent.dir, top=False)
        found.dir = self.places.directory(name, target, parent.dir)
        await self.entered(found.dir)
        return found

    async def place(self, entry: Entry, name: str, way: _Way | None) -> Any:
        """A match's value, placed by `_Places.top`."""
        places = self.places
        try:
            target = places.top(name)
        except FileExistsError as error:
            await self.error({"name": name}, error)
            return _REFUSED
        except _IntoItself:
            raise  # Refused whole, as fsspec's copy refuses it.
        except ValueError as error:
            await self.error(entry, error)
            return _REFUSED
        if places.listed and places.onto_itself(name, target):
            return _REFUSED  # Left as it is.
        parent = way.dir if way is not None and way.dir is not None else None
        if parent is None or parent.target != places.parent(target):
            parent = places.directory(name, places.parent(target))
        if entry["type"] != "directory":
            if not await self.unique(name, target, parent):
                return _REFUSED
            return _Match(name, target, parent, top=True)
        found = _Match(name, target, parent, top=True)
        found.dir = places.directory(name, target, parent)
        if self.whole:
            return await self.place_whole(found)
        await self.entered(found.dir)
        return found

    async def place_whole(self, found: _Match) -> Any:
        """A directory match's value, where matches may go whole: one does if its target is missing."""
        name = found.name
        if name in self.roots and not self.missing_raises:
            # A path of a list, of unknown kind: only a directory goes whole.
            try:
                async with self.src.operation_limit:
                    entry = await self.src.info(self.src.entry(name))
            except FileNotFoundError:
                return _REFUSED  # Missing in a list: it matches nothing.
            if entry["type"] != "directory":
                return _Match(name, found.target, found.parent, top=True)
        goes = await self.goes_whole(found.target)
        if isinstance(goes, Exception):
            await self.error({"name": name}, goes)
            return _REFUSED
        found.whole = goes
        if not goes:
            assert found.dir is not None
            await self.entered(found.dir)
        return found

    async def unique(self, name: str, target: StoragePath, directory: _Dir) -> bool:
        """Whether a file's name is the first of it in its directory, else its error emitted, as GNU's ``cp`` refuses two sources onto one."""
        if not self.duplicate_names:
            return True
        if name in directory.names:
            error = FileExistsError(
                errno.EEXIST,
                "Another file of this name in its directory goes there",
                target,
            )
            await self.error({"name": name}, error)
            return False
        directory.names.add(name)
        return True

    async def goes_whole(self, target: StoragePath) -> bool | Exception:
        """Whether a match can go whole, its target missing: an error asking is returned."""
        if self.places.known_missing(target):
            return True
        if target in self.places.existing:
            return False
        try:
            async with self.src.operation_limit:
                await self.dst.info(self.dst.entry(target))
        except FileNotFoundError:
            return True
        except Exception as e:
            return e
        return False

    async def entered(self, directory: _Dir) -> None:
        """A destination directory about to be filled: made now where each is made before all below it."""

    async def visit_child(self, entry: Entry, parent_value: Any) -> bool:
        return parent_value is not _REFUSED

    def descends(self, entry: Entry, value: Any) -> bool:
        # Refused, or gone whole: not listed.
        return value is not _REFUSED and not (isinstance(value, _Match) and value.whole)

    async def failed(self, entry: Entry) -> Any:
        return False  # Kept, with all in it.

    async def reduce(
        self, entry: Entry, match: bool, value: Any, values: AsyncGenerator[Any]
    ) -> Any:
        if not isinstance(value, _Match):
            async for _ in values:
                pass
            # On the way, or refused with all in it.
            return None if isinstance(value, _Way) else False
        if entry["type"] != "directory":
            self.found = True
            _count(self.op, files_found=1)
            return await self.copy_file({**entry, "name": value.name}, value)
        if value.whole:
            self.found = True
            return await self.copy_whole({**entry, "name": value.name}, value)
        gone, items = True, 0
        async for below in values:
            items += 1
            gone &= below is True
        if not items and self.unlisted(entry, value.name):
            raise FileNotFoundError(value.name)  # An object store's prefix with no key.
        self.found = True  # Listed: it is there.
        if not items:
            # An empty directory is made. With maxdepth, fsspec's copy makes
            # none, and a move leaves it where it is.
            if self.places.maxdepth is not None:
                return False
            assert value.dir is not None
            gone &= await self.make_empty(value)
        if not gone or not self.places.move:
            return gone
        return await self.remove_dir(entry, value)

    def unlisted(self, entry: Entry, name: str) -> bool:
        """Whether a directory is a path given, on an object store, with nothing to show it exists."""
        return (
            name in self.roots
            and not entry.get("marker")
            and self.src.profile.implicit_directories is True
        )

    def rm_request(self, entry: Entry, name: str) -> bool:
        """Whether a source directory a move emptied takes a request: one with no object of its own went with its last file.

        A root may have a marker its entry, made from the path given, cannot
        tell. Below it, a listing tells each marker.
        """
        return (
            not self.places.implicit_directories
            or bool(entry.get("marker"))
            or (self.places.maxdepth is None and name in self.roots)
        )

    def whole_parent(self, match: _Match) -> bool:
        """Whether a match going whole needs its parent made first: a storage with no directories of its own needs none."""
        return bool(match.parent.target) and (
            not self.places.implicit_directories or self.places.parents_required
        )

    async def copy_file(self, entry: Entry, match: _Match) -> bool:
        raise NotImplementedError

    async def copy_whole(self, entry: Entry, match: _Match) -> bool:
        raise NotImplementedError

    async def make_empty(self, match: _Match) -> bool:
        raise NotImplementedError

    async def remove_dir(self, entry: Entry, match: _Match) -> bool:
        raise NotImplementedError

    async def send(self, entry: Entry, target: StoragePath, directory: _Dir) -> None:
        """Copy or move a file by the transfer, told what is known of its destination: one a copy's destination refused to overwrite is replaced."""
        parent = directory.entry
        missing = directory.missing or self.places.known_missing(target)
        try:
            await self.transfer(entry, target, missing=missing, parent=parent)
        except FileExistsError as refused:
            if self.places.move:
                raise
            found = await self.dst.info(self.dst.entry(target))
            if found["type"] == "directory":
                raise refused from None
            await self.dst.rm_file({**found, "name": target})
            await self.transfer(entry, target, parent=parent)

    async def write(self, request: Callable[[], Awaitable[Any]]) -> Exception | bool:
        """Run a request under a permit, to its end even when closed: whether it went, or its error. None starts once cancelled."""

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

    async def mkdir(self, directory: _Dir) -> bool | Exception:
        """Make a destination directory by ``makedirs``: whether it is made, or its error, once.

        One whose parent failed to be made is not: its parent's error tells.
        """
        if directory.made is not False:
            return directory.made is True
        parent = directory.parent
        if parent is not None and parent.made is None:
            directory.made = None
            return False
        made: list[Entry | None] = []

        async def makedirs() -> None:
            made.append(
                await self.dst.makedirs(
                    directory.target,
                    exist_ok=True,
                    missing=directory.missing,
                    parent=directory.parent_entry
                    or self.places.dirs.get(self.places.parent(directory.target)),
                )
            )

        went = await self.write(makedirs)
        if went is True:
            directory.made, directory.entry = True, made[0]
        elif isinstance(went, Exception):
            directory.made = None
        return went

    async def rmdir(self, entry: Entry, match: _Match) -> bool | Exception:
        """Delete a source directory a move emptied, by ``rmdir`` where it takes a request: whether it went, or its error."""
        if not self.rm_request(entry, match.name):
            return True

        async def rmdir() -> None:
            with contextlib.suppress(FileNotFoundError):  # Gone counts as deleted.
                await self.src.rmdir(entry)

        return await self.write(rmdir)


# The tree copy: each operation in the map-reduce.


class _TreeCopy(_Copy):
    """`_tree_cp`'s map-reduce, which copies: each file in its reduce, each directory made as its files need it.

    A file's value is whether it went. A directory's is whether all in it
    went: a move deletes the source directory then, and False keeps it, and
    each above it. Each outcome is emitted as the traversal's event as its
    request ends.
    """

    def task(self, engine: TreeTraversal, entry: Entry, **options: Any) -> PathTask:
        return VisitDirectory(engine, entry, self, self.src, **options)

    def outcomes(
        self, engine: TreeTraversal, tasks: Iterable[PathTask]
    ) -> AsyncGenerator[Any]:
        return engine.events(tasks)

    async def entered(self, directory: _Dir) -> None:
        if self.places.parents_first:
            await self.made(directory)

    async def made(self, directory: _Dir) -> bool:
        """Make a destination directory: whether it is made, its error emitted."""
        went = await self.mkdir(directory)
        if isinstance(went, Exception):
            await self.error({"name": directory.source}, went)
            return False
        return went

    async def ready(self, directory: _Dir, *, needed: bool = False) -> bool:
        """Make a directory before the first file goes in it, where it is ``needed`` or the destination needs it: whether it is there."""
        if directory.made is not False or not (needed or self.places.parents_required):
            return directory.made is not None
        if directory.lock is None:
            directory.lock = asyncio.Lock()
        async with directory.lock:
            return await self.made(directory)

    async def copy_file(self, entry: Entry, match: _Match) -> bool:
        if not await self.ready(match.parent):
            return False  # Its directory's error tells.
        went = await self.write(lambda: self.send(entry, match.target, match.parent))
        if isinstance(went, Exception):
            await self.error(entry, went)
        if went is not True:
            return False
        _count(self.op, **{self.done: 1})
        await self._emit_event(_done(match.name, match.target))
        return True

    async def copy_whole(self, entry: Entry, match: _Match) -> bool:
        if self.whole_parent(match) and not await self.ready(match.parent, needed=True):
            return False
        tree = self.src.mv_tree if self.places.move else self.src.cp_tree
        parent = match.parent.entry
        went = await self.write(lambda: tree(entry, match.target, parent=parent))
        if isinstance(went, Exception):
            await self.error(entry, went)
        if went is not True:
            return False
        _count(self.op, **{"roots_renamed" if self.places.move else "roots_copied": 1})
        await self._emit_event(_done(match.name, match.target))
        return True

    async def make_empty(self, match: _Match) -> bool:
        assert match.dir is not None
        return await self.made(match.dir)

    async def remove_dir(self, entry: Entry, match: _Match) -> bool:
        source = {**entry, "name": match.name}
        went = await self.rmdir(source, match)
        if isinstance(went, Exception):
            await self.error(source, went)
        if went is not True:
            return False
        _count(self.op, directories_moved=1)
        await self._emit_event(_done(match.name, match.target))
        return True


# The flat copy: the map-reduce only plans, and the operation sends in batches.


class _FlatCopy(_Copy):
    """`_flat_cp`'s map-reduce, which only plans, and `outcomes`, which sends.

    The map-reduce emits each operation as an event: ``("mkdir", dir)``
    before what goes in a destination directory, ``("file", entry, match)``
    per key, ``("whole", entry, match)`` per match going whole, and for a
    move ``("rmdir", entry, match)`` per source directory, after all below
    it. `outcomes` sends a round of them: the directories first, then the
    keys and the matches going whole, then the sources a move copied, then
    the source directories. A source directory with no object of its own is
    counted with no request, and one with a marker is deleted by ``rmdir``:
    one whose key stayed is still implied by it.
    """

    duplicate_names = False

    def task(self, engine: TreeTraversal, entry: Entry, **options: Any) -> PathTask:
        if entry.get("type") != "directory":
            # A file given: its entry tells it all, with no listing.
            return VisitDirectory(engine, entry, self, self.src, **options)
        use_prefix = self.src.profile.recursive_ls_with_prefix is True
        patterns = options["patterns"]
        # Narrowed to what every match starts with, where the storage lists so.
        prefix = _shared_start([s.literal for s in patterns]) if use_prefix else None
        return TraverseSubtree(engine, entry, self, self.src, prefix=prefix, **options)

    async def need(self, directory: _Dir, *, now: bool = False) -> None:
        """Emit a directory's making once, before what goes in it, where the destination needs it."""
        if directory.made is not False or directory.emitted:
            return
        if now or self.places.parents_required:
            if directory.parent is not None and self.places.parents_first:
                await self.need(directory.parent, now=True)
            directory.emitted = True
            await self._emit_event(("mkdir", directory))

    async def entered(self, directory: _Dir) -> None:
        if self.places.parents_first:
            await self.need(directory)

    async def copy_file(self, entry: Entry, match: _Match) -> bool:
        await self.need(match.parent)
        await self._emit_event(("file", entry, match))
        return True

    async def copy_whole(self, entry: Entry, match: _Match) -> bool:
        if self.whole_parent(match):
            await self.need(match.parent, now=True)
        await self._emit_event(("whole", entry, match))
        return True

    async def make_empty(self, match: _Match) -> bool:
        assert match.dir is not None
        await self.need(match.dir, now=True)
        return True

    async def remove_dir(self, entry: Entry, match: _Match) -> bool:
        await self._emit_event(("rmdir", {**entry, "name": match.name}, match))
        return True

    async def outcomes(
        self, engine: TreeTraversal, tasks: Iterable[PathTask]
    ) -> AsyncGenerator[Any]:
        """The outcomes of the operations the traversal emits, sent a round at a time.

        A round is what the traversal emitted while the last was sent, at
        most ``max_events``: so the traversal runs ahead by one round, no more.
        """
        rounds = engine.event_batches(tasks, engine.max_events)
        async with aclosing(rounds):
            async for events in rounds:
                for outcome in await self.round(events):
                    yield outcome

    async def round(self, events: list[Any]) -> list[Any]:
        """Send a round's operations, stage by stage: their outcomes, after the traversal's own, e.g. a listing's error."""
        out: list[Any] = [e for e in events if isinstance(e[0], dict)]
        directories = [e[1] for e in events if e[0] == "mkdir"]
        if self.places.parents_first:
            made = [await self.mkdir(d) for d in directories]  # Each after its parent.
        else:
            made = await asyncio.gather(*(self.mkdir(d) for d in directories))
        out += [
            ({"name": d.source}, went)
            for d, went in zip(directories, made, strict=True)
            if isinstance(went, Exception)
        ]
        out += await self.send_files([e for e in events if e[0] == "file"])
        wholes = [e for e in events if e[0] == "whole"]
        out += [
            o
            for w in await asyncio.gather(*(self.one_whole(*e[1:]) for e in wholes))
            for o in w
        ]
        out += await self.remove_dirs([e for e in events if e[0] == "rmdir"])
        return out

    async def send_files(self, events: list[Any]) -> list[Any]:
        """Copy or move the keys: in batches, by the source's ``cp_files`` or ``mv_files``, else each by the transfer."""
        # Those whose directory failed to be made are kept: its error tells.
        files = [(e[1], e[2]) for e in events if e[2].parent.made is not None]
        if not self.places.batching:
            outs = await asyncio.gather(*(self.one(*f) for f in files))
            return [o for out in outs for o in out]
        size = self.batch_size(
            "mv_batch_size" if self.moves_by_rename else "cp_batch_size"
        )
        outs = await asyncio.gather(
            *(self.batch(files[i : i + size]) for i in range(0, len(files), size))
        )
        sent = [o for out in outs for o in out]
        if not self.places.copies:
            return sent
        # A move renaming no file deletes the sources copied, even once cancelled.
        copied = [o for o in sent if o[0] == "copied"]
        rest = [o for o in sent if o[0] != "copied"]
        return rest + await self.remove_sources([(o[1], o[2]) for o in copied])

    @property
    def moves_by_rename(self) -> bool:
        return self.places.move and not self.places.copies

    def batch_size(self, name: str) -> int:
        return cast("int", getattr(self.src, name))

    async def one(self, entry: Entry, match: _Match) -> list[Any]:
        """A key sent by the transfer alone: its outcomes."""
        went = await self.write(lambda: self.send(entry, match.target, match.parent))
        if isinstance(went, Exception):
            return [(entry, went)]
        if went is not True:
            return []
        _count(self.op, **{self.done: 1})
        return [_done(match.name, match.target)]

    async def batch(self, files: list[tuple[Entry, _Match]]) -> list[Any]:
        """Send keys by the source's ``cp_files`` or ``mv_files``: an error raised fails the batch whole."""
        if self.op.cancelling():
            return []
        transfers = [
            FileTransfer(
                entry,
                match.target,
                match.parent.missing or self.places.known_missing(match.target),
                match.parent.entry,
            )
            for entry, match in files
        ]
        names = {entry["name"] for entry, _ in files}
        moving = self.moves_by_rename

        async def send() -> tuple[dict[str, Exception | None], list[Exception]]:
            operation = (
                self.src.mv_files(transfers) if moving else self.src.cp_files(transfers)
            )
            outcomes: dict[str, Exception | None] = {}
            apart: list[Exception] = []
            async with operation as sent:
                async for outcome in sent:
                    if not isinstance(outcome, Exception):
                        outcomes[outcome[0]] = None
                    elif (source := operation.state.current or "") in names:
                        outcomes[source] = outcome  # The state names its file.
                    else:
                        apart.append(outcome)
            return outcomes, apart

        try:
            outcomes, apart = await _write(send())
        except Exception as error:
            return [(files[0][0], error)]
        out: list[Any] = []
        for entry, match in files:
            if entry["name"] in outcomes:  # Else not sent, e.g. cancelled.
                out += await self.sent(entry, match, outcomes[entry["name"]])
        out += [(files[0][0], e) for e in apart]
        return out

    async def sent(
        self, entry: Entry, match: _Match, failure: Exception | None
    ) -> list[Any]:
        """A key's outcomes, its batch sent: one a copy's destination refused to overwrite is replaced alone."""
        if isinstance(failure, FileExistsError) and not self.places.move:
            return await self.one(entry, match)
        if failure is not None:
            return [(entry, failure)]
        if self.places.copies:
            return [("copied", entry, match)]  # Its source deleted next.
        _count(self.op, **{self.done: 1})
        return [_done(match.name, match.target)]

    async def remove_sources(self, files: list[tuple[Entry, _Match]]) -> list[Any]:
        """Delete the sources a move copied, by the source's ``rm_files``, in batches of its ``rm_batch_size``: their outcomes."""
        size = self.batch_size("rm_batch_size")
        outs = await asyncio.gather(
            *(self.remove(files[i : i + size]) for i in range(0, len(files), size))
        )
        return [o for out in outs for o in out]

    async def remove(self, files: list[tuple[Entry, _Match]]) -> list[Any]:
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
        for entry, match in files:
            if entry["name"] in deleted:
                _count(self.op, files_moved=1)
                out.append(_done(match.name, match.target))
        return out

    async def one_whole(self, entry: Entry, match: _Match) -> list[Any]:
        """A match sent whole by the source's ``cp_tree`` or ``mv_tree``: its outcomes."""
        if self.whole_parent(match) and match.parent.made is not True:
            return []  # Its directory's error tells.
        tree = self.src.mv_tree if self.places.move else self.src.cp_tree
        parent = match.parent.entry
        went = await self.write(lambda: tree(entry, match.target, parent=parent))
        if isinstance(went, Exception):
            return [(entry, went)]
        if went is not True:
            return []
        _count(self.op, **{"roots_renamed" if self.places.move else "roots_copied": 1})
        return [_done(match.name, match.target)]

    async def remove_dirs(self, events: list[Any]) -> list[Any]:
        """Delete the source directories a move emptied, at once, those with no object of their own counted with no request: their outcomes."""
        out: list[Any] = []
        went = await asyncio.gather(*(self.rmdir(e[1], e[2]) for e in events))
        for (_, entry, match), gone in zip(events, went, strict=True):
            if isinstance(gone, Exception):
                out.append((entry, gone))
            elif gone:
                _count(self.op, directories_moved=1)
                out.append(_done(match.name, match.target))
        return out
