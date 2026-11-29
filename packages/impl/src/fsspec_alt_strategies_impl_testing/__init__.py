# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""A simulated async filesystem, to test and benchmark strategies.

Strategies win or lose by the requests they make, and by how many run at a time.
`SimulatedFileSystem` keeps its files in memory. It counts each request a real
storage would get, and delays each by a fixed latency, plus its bytes over a
bandwidth if one is set.

Its two modes model the two kinds of storage that strategies are chosen for:

- *flat*, an object store such as S3. Directories are only prefixes of keys,
  so a directory without files does not exist, and deleting a directory
  deletes each file.
- *hierarchical*, a storage with a hierarchical namespace such as Azure Data
  Lake Storage Gen2. Directories are real, and a directory is deleted in one
  request.

Whether a whole subtree can be listed in one paginated request is set apart,
by ``recursive_listing``. Some hierarchical storages have it, others list one
directory per request.

It is a package of its own, apart from the strategies: copying them into
another package leaves it out. It depends on fsspec, on the interface for
`StorageProfile`, and on the strategies for the handler classes its views are,
and the files they open.
"""

from __future__ import annotations

import asyncio
import errno
import math
import sys
import time
from collections import Counter
from contextlib import aclosing
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

from fsspec.asyn import AsyncFileSystem, _run_coros_in_chunks, sync

from fsspec_alt_strategies.profile import UNKNOWN, StorageProfile
from fsspec_alt_strategies_impl.common.listing import implied_directories
from fsspec_alt_strategies_impl.common.rm_files import rm_by_request
from fsspec_alt_strategies_impl.files.adaptive import (
    AdaptiveReadableFile,
    AdaptiveWritableFile,
)
from fsspec_alt_strategies_impl.files.fsspec_async import AsyncFileAdapter
from fsspec_alt_strategies_impl.files.fsspec_transaction import (
    AdaptiveWritableTransaction,
    TransactionFile,
)
from fsspec_alt_strategies_impl.flat.rm import _flat_rm
from fsspec_alt_strategies_impl.tree.cp import _flat_cp
from fsspec_alt_strategies_impl.tree.handler import TreeFileOperationHandler
from fsspec_alt_strategies_impl.tree.mv import _flat_mv

if TYPE_CHECKING:
    from collections.abc import (
        AsyncGenerator,
        AsyncIterator,
        Awaitable,
        Callable,
        Iterator,
    )

    from fsspec_alt_strategies.states import CpState, MvState, RmState
    from fsspec_alt_strategies_impl.common.handler import StoragePath
    from fsspec_alt_strategies_impl.common.operation import Operation

__all__ = [
    "CallStats",
    "FlatView",
    "SimulatedFileSystem",
    "TreeView",
    "dir_ils",
    "ils_by_directory",
]


@dataclass
class CallStats:
    """The requests a `SimulatedFileSystem` received.

    Attributes
    ----------
    calls : collections.Counter
        The number of requests of each kind: "list", "info", "read", "write",
        "delete", "copy", "rename" and "mkdir". A listing counts a request per page.
    max_concurrency : int
        The most requests in flight at once.
    transferred : collections.Counter
        The bytes read or written by the requests of each kind: "read" and
        "write".
    """

    calls: Counter[str] = field(default_factory=Counter)
    max_concurrency: int = 0
    transferred: Counter[str] = field(default_factory=Counter)

    @property
    def total(self) -> int:
        """The number of requests of all kinds."""
        return self.calls.total()


@dataclass
class _File:
    data: bytes
    mtime: float


def _parent_of(path: str) -> str:
    return path.rpartition("/")[0]


class SimulatedFileSystem(AsyncFileSystem):
    """An in-memory async filesystem that counts and delays its requests.

    Each instance has files of its own. Paths have no leading "/", and the root
    directory is "". The methods that a real storage would answer with requests,
    such as `_ls`, `_info` and `_rm_file`, count each request in `stats`.
    Setting up files with `add_file` and `add_dir` makes no request.

    Parameters
    ----------
    hierarchical : bool
        True for a storage with real directories, False for an object store.
        Only a hierarchical one keeps empty directories, and deletes a
        directory with everything in it in one request.
    recursive_listing : bool
        Whether `_find` lists a subtree in one paginated request, as object
        stores do. Otherwise, it walks the subtree a directory at a time.
    latency : float
        The seconds each request takes. Requests sent together overlap.
    bandwidth : float, optional
        The bytes per second each request reads or writes, as one connection
        does. A request then takes ``latency`` plus its bytes over this. Requests
        sent together each get it in full. No limit by default.
    page_size : int
        The most entries a listing request returns. Listing more takes a
        request per page, one after another.
    parents_required : bool
        Whether writing a file into a missing directory raises FileNotFoundError,
        rather than creating its parents. Only on a hierarchical storage.
    copy_parents_required : bool, optional
        Whether a copy within the storage into a missing directory raises
        FileNotFoundError, rather than creating its parents. As
        ``parents_required`` if None. Only on a hierarchical storage.
    overwrite : bool
        Whether writing onto an existing file replaces it, rather than raising
        FileExistsError.
    **kwargs
        Passed to `fsspec.asyn.AsyncFileSystem`, e.g. ``asynchronous=True``.

    Attributes
    ----------
    stats : CallStats
        The requests received since the filesystem was made, or since
        `reset_stats`.
    entries : list of dict
        The source entries `_cp_file_entry` and `_mv_file_entry` were given,
        in order, so that a test checks what a strategy handed on.

    Examples
    --------
    >>> fs = SimulatedFileSystem(hierarchical=True, latency=0.02)
    >>> fs.add_file("data/2024/a.parquet", b"...")
    >>> fs.rm("data", recursive=True)
    >>> fs.stats.calls["delete"]
    1
    """

    protocol = "simulated"
    root_marker = ""
    # Each instance has files of its own: never share one between callers.
    cachable = False

    def __init__(
        self,
        *,
        hierarchical: bool = False,
        recursive_listing: bool = True,
        latency: float = 0.0,
        bandwidth: float | None = None,
        page_size: int = 1000,
        parents_required: bool = False,
        copy_parents_required: bool | None = None,
        overwrite: bool = True,
        **kwargs: Any,
    ) -> None:
        if page_size < 1:
            raise ValueError(f"page_size must be positive: {page_size}")
        if bandwidth is not None and bandwidth <= 0:
            raise ValueError(f"bandwidth must be positive: {bandwidth}")

        super().__init__(**kwargs)

        self.hierarchical = hierarchical
        self.recursive_listing = recursive_listing
        self.latency = latency
        self.bandwidth = bandwidth
        self.page_size = page_size
        self.parents_required = parents_required and hierarchical
        self.copy_parents_required = (
            parents_required if copy_parents_required is None else copy_parents_required
        ) and hierarchical
        self.overwrite = overwrite

        self.stats = CallStats()
        self.entries: list[dict[str, Any]] = []
        self._in_flight = 0
        self._file_data: dict[str, _File] = {}
        # Each directory's direct children. In flat mode, a directory is here only
        # while it holds a file, as object stores have no directories of their own.
        self._dirs: dict[str, set[str]] = {"": set()}

    @classmethod
    def _strip_protocol(cls, path: Any) -> Any:
        if isinstance(path, list):
            return [cls._strip_protocol(p) for p in path]
        else:
            return super()._strip_protocol(path).lstrip("/")

    # --- Setting up, without requests ---------------------------------------

    def add_file(
        self, path: str, data: bytes = b"", mtime: float | None = None
    ) -> None:
        """Add a file, with its parent directories, without a request.

        Parameters
        ----------
        path : str
            The file's path.
        data : bytes
            The file's contents.
        mtime : float, optional
            The file's modification time, as a POSIX timestamp. Defaults to now.
        """
        self._write(self._strip_protocol(path), data, mtime)

    def add_dir(self, path: str) -> None:
        """Add an empty directory, with its parent directories, without a request.

        Raises
        ------
        ValueError
            On a flat filesystem, which has no empty directories.
        """
        if not self.hierarchical:
            raise ValueError("A flat filesystem has no empty directories.")
        self._make_dirs(self._strip_protocol(path))

    def reset_stats(self) -> None:
        """Start counting requests again from zero."""
        self.stats = CallStats()

    # --- Requests -----------------------------------------------------------

    async def _request(self, kind: str, count: int = 1, size: int = 0) -> None:
        """Wait as a storage answering ``count`` requests one after another would.

        Each request reads or writes ``size`` bytes.
        """
        seconds = self.latency
        if self.bandwidth is not None:
            seconds += size / self.bandwidth

        for _ in range(count):
            self.stats.calls[kind] += 1
            self.stats.transferred[kind] += size
            self._in_flight += 1
            self.stats.max_concurrency = max(
                self.stats.max_concurrency, self._in_flight
            )
            try:
                # Even without latency, yield to the loop, so that requests sent
                # together overlap as they would on a real storage.
                await asyncio.sleep(seconds)
            finally:
                self._in_flight -= 1

    def _pages(self, entries: int) -> int:
        return max(1, math.ceil(entries / self.page_size))

    # Each method below sends its requests first, then reads or changes the
    # files without awaiting. So what it does is atomic, as a request is.

    async def _info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        path = self._strip_protocol(path)
        await self._request("info")
        if path in self._file_data or path in self._dirs:
            return self._entry(path)
        raise FileNotFoundError(path)

    async def _ls(
        self, path: str, detail: bool = True, **kwargs: Any
    ) -> list[dict[str, Any]] | list[str]:
        path = self._strip_protocol(path)
        children = self._dirs.get(path)
        await self._request("list", self._pages(len(children)) if children else 1)

        if path in self._file_data:
            entries = [self._entry(path)]
        elif path in self._dirs:
            entries = [self._entry(c) for c in sorted(self._dirs[path])]
        else:
            raise FileNotFoundError(path)

        return entries if detail else [e["name"] for e in entries]

    async def _find(
        self,
        path: str,
        maxdepth: int | None = None,
        withdirs: bool = False,
        **kwargs: Any,
    ) -> list[str] | dict[str, dict[str, Any]]:
        if not self.recursive_listing or maxdepth is not None:
            # fsspec's own walk, a directory per request.
            return await super()._find(
                path, maxdepth=maxdepth, withdirs=withdirs, **kwargs
            )

        path = self._strip_protocol(path)
        detail = kwargs.pop("detail", False)
        await self._request("list", self._pages(len(self._listing(path))))

        names = self._listing(path)
        if withdirs and path in self._dirs:
            # Object stores list only files, but their directories follow from the
            # files' keys. fsspec's find includes the directory itself.
            names = [*self._descendants(path), *([path] if path else [])]
        elif not withdirs:
            names = [n for n in names if n in self._file_data]
        names.sort()

        if detail:
            return {n: self._entry(n) for n in names}
        else:
            return names

    async def _ils_recursive(self, path: str) -> AsyncIterator[dict[str, Any]]:
        """List all below a directory, a page per request, as a recursive listing does.

        It is no fsspec method: a `TreeView` with ``recursive_listing`` lists
        with it for ``recursive=True``. Its entries come sorted by name.
        An object store lists only files, a hierarchical storage its directories
        too. A file lists itself, and a missing path raises FileNotFoundError.
        """
        path = self._strip_protocol(path)
        if path not in self._file_data and path not in self._dirs:
            await self._request("list")
            raise FileNotFoundError(path)

        names = sorted(self._listing(path))
        for start in range(0, max(len(names), 1), self.page_size):
            await self._request("list")
            for name in names[start : start + self.page_size]:
                yield self._entry(name)

    async def _list_prefix(self, prefix: str) -> AsyncIterator[dict[str, Any]]:
        """List the files whose paths start with ``prefix``, as object stores do.

        It is no fsspec method: a `FlatView` lists with it, for a recursive
        ``_ils``. ``prefix`` is a raw string, e.g. "data/2024-" lists
        "data/2024-01.csv". The files come in path order, a page per request:
        a page is asked for only once the one before it is all taken.
        """
        after: str | None = None

        while True:
            await self._request("list")
            # Asked for after the last path taken, as with S3's StartAfter, so
            # that files written meanwhile show as a real listing shows them.
            names = sorted(
                p
                for p in self._file_data
                if p.startswith(prefix) and (after is None or p > after)
            )
            page = names[: self.page_size]
            for name in page:
                yield self._entry(name)

            if len(names) <= self.page_size:
                return
            after = page[-1]

    async def _cat_file(
        self,
        path: str,
        start: int | None = None,
        end: int | None = None,
        **kwargs: Any,
    ) -> bytes:
        path = self._strip_protocol(path)
        found = self._file_data.get(path)
        size = len(found.data[start:end]) if found is not None else 0
        await self._request("read", size=size)
        return self._file(path).data[start:end]

    async def _pipe_file(self, path: str, value: bytes, **kwargs: Any) -> None:
        path = self._strip_protocol(path)
        await self._request("write", size=len(value))
        self._check_writable(path)
        self._write(path, value)

    async def _cp_file(self, path1: str, path2: str, **kwargs: Any) -> None:
        path1, path2 = self._strip_protocol(path1), self._strip_protocol(path2)
        # A copy on the server: one request, whatever the file's size.
        await self._request("copy")
        data = self._file(path1).data
        self._check_writable(path2, copy=True)
        self._write(path2, data)

    async def _cp_file_entry(
        self, entry: dict[str, Any], path2: str, **kwargs: Any
    ) -> None:
        """Copy a file by its entry, as the views' ``_cp_file_entry`` takes it, noting the entry."""
        self.entries.append(entry)
        await self._cp_file(entry["name"], path2, **kwargs)

    async def _mv_file_entry(
        self, entry: dict[str, Any], path2: str, **kwargs: Any
    ) -> None:
        """Move a file by its entry, noting the entry: a copy, then a deletion, as fsspec's ``_mv_file``."""
        self.entries.append(entry)
        await self._mv_file(entry["name"], path2)

    async def _rm_file(self, path: str, **kwargs: Any) -> None:
        path = self._strip_protocol(path)
        await self._request("delete")
        self._file(path)
        self._unlink(path)

    async def _rm_files(self, paths: list[str]) -> None:
        """Delete files in one request, as S3's DeleteObjects does.

        It is no fsspec method: a `FlatView` deletes with it. A path
        that is no file is left out, as object stores leave out a key that
        does not exist. It returns None: every key was deleted.
        """
        await self._request("delete")
        for path in map(self._strip_protocol, paths):
            if path in self._file_data:
                self._unlink(path)

    async def _rm(
        self,
        path: str | list[str],
        recursive: bool = False,
        maxdepth: int | None = None,
        batch_size: int | None = None,
        **kwargs: Any,
    ) -> None:
        batch_size = batch_size or self.batch_size

        if self.hierarchical:
            if maxdepth is not None:
                raise NotImplementedError(
                    "maxdepth: a directory is deleted in one request, all of it."
                )
            paths = await self._expand_path(path)
            coros = [self._rm_path(p, recursive) for p in paths]
        else:
            # As fsspec does: list everything, then delete each file. Directories
            # are only prefixes, so they go with their last file.
            paths = await self._expand_path(
                path, recursive=recursive, maxdepth=maxdepth
            )
            coros = [self._rm_file(p) for p in paths if p in self._file_data]

        await _run_coros_in_chunks(coros, batch_size=batch_size, nofiles=True)

    async def _rm_path(self, path: str, recursive: bool) -> None:
        if path in self._file_data:
            await self._rm_file(path)
        elif not recursive:
            await self._rmdir(path)
        else:
            await self._request("delete")
            self._dir(path)
            if not path:
                raise PermissionError("The root directory cannot be deleted.")
            self._drop(path)
            self._detach(path)

    async def _rmdir(self, path: str) -> None:
        path = self._strip_protocol(path)
        if not self.hierarchical:
            return  # No request: there is no directory to delete.

        await self._request("delete")
        if self._dir(path):
            raise OSError(errno.ENOTEMPTY, "Directory not empty", path)
        if not path:
            raise PermissionError("The root directory cannot be deleted.")

        del self._dirs[path]
        self._detach(path)

    async def _rename(self, path1: str, path2: str) -> None:
        """Move a file, or a directory with all in it, in one request.

        It is no fsspec method: it is a hierarchical storage's own, as Azure
        Data Lake Storage Gen2 renames a path. A test gives it to the tree move
        as its ``mv_file``, and as its ``mv_tree`` with a profile's
        ``renames_directories=True``. It refuses a ``path2`` that exists. An
        object store has no rename: it raises NotImplementedError.
        """
        await self._relocate(path1, path2, move=True)

    async def _copy_tree(self, path1: str, path2: str) -> None:
        """Copy a file, or a directory with all in it, in one request.

        It is no fsspec method: it is a storage's own, as Dropbox copies a
        folder. A test gives it to the tree copy as its ``cp_tree``, with a
        profile's ``copies_directories=True``. It refuses as `_rename` does.
        """
        await self._relocate(path1, path2, move=False)

    async def _relocate(self, path1: str, path2: str, *, move: bool) -> None:
        """Move or copy a path with all in it, in one request: `_rename`'s and `_copy_tree`'s."""
        path1, path2 = self._strip_protocol(path1), self._strip_protocol(path2)
        verb = "move" if move else "copy"
        if not self.hierarchical:
            raise NotImplementedError(
                f"An object store cannot {verb} anything at once."
            )

        await self._request("rename" if move else "copy")
        if path1 not in self._file_data and path1 not in self._dirs:
            raise FileNotFoundError(path1)
        if path2 in self._file_data or path2 in self._dirs:
            raise FileExistsError(path2)
        if not path1 or path2 == path1 or path2.startswith(path1 + "/"):
            raise OSError(errno.EINVAL, f"Cannot {verb} a directory into itself", path2)
        required = self.parents_required if move else self.copy_parents_required
        if required and _parent_of(path2) not in self._dirs:
            raise FileNotFoundError(_parent_of(path2))

        # Parents first, so that each directory is made before what is in it.
        paths = [path1, *self._descendants(path1)] if path1 in self._dirs else [path1]
        files = {p: self._file_data[p] for p in paths if p in self._file_data}
        directories = [p for p in paths if p in self._dirs]

        if move and path1 in self._dirs:
            self._drop(path1)
            self._detach(path1)
        elif move:
            self._unlink(path1)

        for directory in directories:
            self._make_dirs(path2 + directory[len(path1) :])
        for path, file in files.items():
            self._write(path2 + path[len(path1) :], file.data, file.mtime)

    async def _mkdir(
        self, path: str, create_parents: bool = True, **kwargs: Any
    ) -> None:
        path = self._strip_protocol(path)
        if not self.hierarchical:
            return  # No request: a directory appears with its first file.

        await self._request("mkdir")
        if path in self._dirs or path in self._file_data:
            raise FileExistsError(path)
        if not create_parents and _parent_of(path) not in self._dirs:
            raise FileNotFoundError(_parent_of(path))

        self._make_dirs(path)

    async def _makedirs(self, path: str, exist_ok: bool = False) -> None:
        path = self._strip_protocol(path)
        if not self.hierarchical:
            return  # No request: a directory appears with its first file.

        await self._request("mkdir")
        if path in self._dirs and not exist_ok:
            raise FileExistsError(path)
        self._make_dirs(path)

    # --- The files, without requests ----------------------------------------

    def _entry(self, path: str) -> dict[str, Any]:
        file = self._file_data.get(path)
        if file is None:
            return {"name": path, "size": 0, "type": "directory"}
        else:
            return {
                "name": path,
                "size": len(file.data),
                "type": "file",
                "mtime": file.mtime,
            }

    def _file(self, path: str) -> _File:
        if path in self._file_data:
            return self._file_data[path]
        if path in self._dirs:
            raise IsADirectoryError(path)
        raise FileNotFoundError(path)

    def _dir(self, path: str) -> set[str]:
        if path in self._dirs:
            return self._dirs[path]
        if path in self._file_data:
            raise NotADirectoryError(path)
        raise FileNotFoundError(path)

    def _descendants(self, path: str) -> Iterator[str]:
        for child in self._dirs[path]:
            yield child
            if child in self._dirs:
                yield from self._descendants(child)

    def _listing(self, path: str) -> list[str]:
        """What a recursive listing of ``path`` returns, before filtering."""
        if path in self._file_data:
            return [path]
        if path not in self._dirs:
            return []
        else:
            # A hierarchical storage lists its directories too; an object store only keys.
            return [
                p
                for p in self._descendants(path)
                if self.hierarchical or p in self._file_data
            ]

    def _check_writable(self, path: str, *, copy: bool = False) -> None:
        """Raise as a storage would, if its settings forbid writing ``path``, or copying to it."""
        required = self.copy_parents_required if copy else self.parents_required
        if required and _parent_of(path) not in self._dirs:
            raise FileNotFoundError(_parent_of(path))
        if not self.overwrite and path in self._file_data:
            raise FileExistsError(path)

    def _make_dirs(self, path: str) -> None:
        if path in self._dirs:
            return
        if path in self._file_data:
            raise NotADirectoryError(path)

        parent = _parent_of(path)
        self._make_dirs(parent)
        self._dirs[path] = set()
        self._dirs[parent].add(path)

    def _write(self, path: str, data: bytes, mtime: float | None = None) -> None:
        if path in self._dirs:
            raise IsADirectoryError(path)

        parent = _parent_of(path)
        self._make_dirs(parent)
        self._file_data[path] = _File(
            bytes(data), time.time() if mtime is None else mtime
        )
        self._dirs[parent].add(path)

    def _unlink(self, path: str) -> None:
        del self._file_data[path]
        self._detach(path)

    def _drop(self, path: str) -> None:
        """Forget a directory and everything in it, but not its entry in its parent."""
        for child in self._dirs.pop(path):
            if child in self._file_data:
                del self._file_data[child]
            else:
                self._drop(child)

    def _detach(self, path: str) -> None:
        parent = _parent_of(path)
        self._dirs[parent].discard(path)
        # Without directories of their own, a directory is gone with its last file.
        if not self.hierarchical and parent and not self._dirs[parent]:
            del self._dirs[parent]
            self._detach(parent)


async def ils_by_directory(
    handler: TreeFileOperationHandler, entry: dict[str, Any], **ils_kwargs: Any
) -> AsyncGenerator[dict[str, Any]]:
    """List all below a directory depth first, by one ``ils`` per directory, in turn.

    It yields what ``ils_recursive`` yields: each entry below ``entry``, at
    any depth, depth first in preorder. A directory's entries come in the
    order its ``ils`` gives them, each subdirectory's followed by all below
    it. A file lists itself, as ``ils`` lists it. A directory listed twice,
    e.g. as a prefix and as its marker, is yielded twice, but listed once.

    It is for the tests' views: an ``ils_recursive`` made of their ``ils``.

    Parameters
    ----------
    handler : TreeFileOperationHandler
        The handler whose ``ils`` lists each directory.
    entry : dict
        The directory's entry, as a listing gave it or ``handler.entry``
        made it.
    **ils_kwargs
        Given to each ``ils``.

    Yields
    ------
    dict
        The entries below ``entry``, depth first.

    Raises
    ------
    Exception
        The error of a directory that fails to list, as the storage raised
        it, which ends the listing.
    """
    directory = entry["name"].rstrip("/")
    listed: set[str] = set()
    async for found in handler.ils(entry, **ils_kwargs):
        name = found["name"].rstrip("/")
        if name == directory:
            # A file lists itself. A directory may list its own marker: it is
            # no entry below it.
            if found["type"] != "directory":
                yield found
            continue
        yield found
        if found["type"] == "directory" and name not in listed:
            listed.add(name)
            subtree = ils_by_directory(handler, {**found, "name": name}, **ils_kwargs)
            async with aclosing(subtree):  # Closed with this one.
                async for below in subtree:
                    yield below


def dir_ils(fs: Any) -> Callable[[str], AsyncIterator[dict[str, Any]]]:
    """A tree strategy's ``ils`` of one directory, by ``fs._ls``, or by ``fs`` itself.

    A `SimulatedFileSystem`'s own ``_list_prefix`` lists by prefix, as the flat
    strategies take it. This one lists one directory, as the tree strategies take
    it, in name order. ``fs._ls`` is looked up at each call, so that a test may
    replace it.
    """

    async def ils(path: str, **kwargs: Any) -> AsyncIterator[dict[str, Any]]:
        ls = getattr(fs, "_ls", fs)
        listing = await ls(path, detail=True, **kwargs)
        for entry in sorted(listing, key=lambda e: e["name"]):
            yield entry

    return ils


def _by_name(
    transfer: Callable[[str, str], Awaitable[None]],
) -> Callable[[dict[str, Any], str], Awaitable[None]]:
    """A ``_cp_file_entry`` or ``_mv_file_entry`` calling ``transfer`` with the entry's name.

    A test replaces a copy or a move with one taking paths, e.g. a
    `SimulatedFileSystem`'s ``_rename``.
    """

    async def by_entry(
        entry: dict[str, Any],
        path2: str,
        *,
        missing: bool = False,
        parent: dict[str, Any] | None = None,
    ) -> None:
        await transfer(entry["name"], path2)

    return by_entry


class _Reader(AdaptiveReadableFile):
    """A file of a `SimulatedFileSystem`, read by byte ranges, a request each."""

    def __init__(self, fs: Any, path: str, size: int, **kwargs: Any) -> None:
        super().__init__(path, asyncio.get_running_loop(), size, **kwargs)
        self.fs = fs

    async def _fetch_range(self, start: int, end: int) -> bytes:
        return await self.fs._cat_file(self.path, start=start, end=end)


class _Writer(AdaptiveWritableFile):
    """A file of a `SimulatedFileSystem`, written whole as it closes, by one request.

    So a write is seen only once complete, and one left by an exception writes
    nothing, as on object stores: the storage's ``atomic_writes``.
    """

    min_multipart_size = sys.maxsize

    def __init__(self, fs: Any, path: str, **kwargs: Any) -> None:
        super().__init__(path, asyncio.get_running_loop(), **kwargs)
        self.fs = fs

    async def _upload_all(self, data: bytes) -> None:
        await self.fs._pipe_file(self.path, data)

    async def _start_multipart_upload(self) -> None:
        raise NotImplementedError  # Never: files go whole.

    async def _upload_part(
        self, data: bytes, start: int, end: int, index: int, last: bool
    ) -> Any:
        raise NotImplementedError

    async def _complete_multipart_upload(self, parts: list[Any]) -> None:
        raise NotImplementedError

    async def _abort_multipart_upload(self) -> None:
        raise NotImplementedError


class _Files:
    """A view's files: those of its `SimulatedFileSystem`, under its ``io_limit``."""

    fs: Any
    io_limit: asyncio.Semaphore

    def open_file(
        self,
        entry: dict[str, Any],
        mode: str = "rb",
        *,
        loop: asyncio.AbstractEventLoop | None,
        autocommit: bool = True,
        **kwargs: Any,
    ) -> Any:
        # Adaptive files, their requests on the filesystem's loop; in a
        # transaction, a writer joins it by holding back its last request.
        file = sync(loop, self._adaptive_file, entry["name"], mode)
        if autocommit or mode == "rb":
            return file
        else:
            return TransactionFile(AdaptiveWritableTransaction(file))

    async def open_async_file(
        self, entry: dict[str, Any], mode: str = "rb", **kwargs: Any
    ) -> Any:
        return AsyncFileAdapter(await self._adaptive_file(entry["name"], mode))

    async def _adaptive_file(self, path: str, mode: str) -> Any:
        if mode == "rb":
            size = (await self.fs._info(path))["size"]
            return _Reader(self.fs, path, size, concurrency_limit=self.io_limit)
        if mode == "xb" and await self.fs._exists(path):
            raise FileExistsError(path)
        return _Writer(self.fs, path, mode=mode, concurrency_limit=self.io_limit)


class TreeView(_Files, TreeFileOperationHandler):
    """A simulated storage as a tree handler, its primitives replaceable.

    The tree strategies take a handler, and call its ``ils``, ``info``,
    ``rm_file``, ``rmdir``, ``cp_file``, ``mv_file``, ``makedirs``,
    ``rm_tree``, ``mv_tree`` and ``cp_tree``. Each calls the filesystem's own
    method with the entry's name, unless a test gives one, e.g. one that
    fails. A `SimulatedFileSystem` has no listing of one directory: this view
    lists one with `dir_ils`, or with ``ils`` if given. A ``cp_file`` or
    ``mv_file`` given takes paths, the entry's name. ``rm_tree``, ``mv_tree``
    and ``cp_tree`` raise NotImplementedError unless given, as a
    `SimulatedFileSystem` has none.

    It has no recursive listing of its own: its ``ils_recursive`` raises
    NotImplementedError. With ``recursive_listing``, it lists by the
    filesystem's own recursive listing, a page per request, in name order,
    its directories made up by `implied_directories`, and with ``prefix`` by
    the filesystem's listing by prefix. The strategies use it where the
    profile given declares ``recursive_ls``.

    It runs the tree strategies, as a `TreeFileOperationHandler`, so that a
    filesystem may be made on it too. It deletes files by the library's
    ``rm_files``, each by ``rm_file``, in batches of ``rm_batch_size``, 1
    unless given, or by ``rm_files`` if given, which takes their names.

    It verifies no path: the simulated storage takes any. Its
    ``operation_limit`` is 32 requests at a time unless given, and its profile
    unknown. Its files are read by ranges, and written whole as they close.
    """

    def __init__(
        self,
        fs: Any,
        *,
        recursive_listing: bool = False,
        ils: Any = None,
        info: Any = None,
        rm_file: Any = None,
        rm_dir: Any = None,
        rm_tree: Any = None,
        mv_tree: Any = None,
        cp_tree: Any = None,
        cp_file: Any = None,
        mv_file: Any = None,
        makedirs: Any = None,
        storage_profile: StorageProfile | None = None,
        operation_limit: asyncio.Semaphore | None = None,
        rm_batch_size: int = 1,
        rm_files: Any = None,
    ) -> None:
        super().__init__(operation_concurrency=operation_limit or 32, io_concurrency=8)
        self.fs = fs
        self.recursive_listing = recursive_listing
        self.rm_batch_size = rm_batch_size
        self._rm_files = rm_files
        self._dir_ils = dir_ils(fs) if ils is None else ils
        self._info = fs._info if info is None else info
        self._rm_file = fs._rm_file if rm_file is None else rm_file
        self._rmdir = fs._rmdir if rm_dir is None else rm_dir
        self._rm_tree = rm_tree
        self._mv_tree = mv_tree
        self._cp_tree = cp_tree
        self._cp_file_entry = (
            fs._cp_file_entry if cp_file is None else _by_name(cp_file)
        )
        self._mv_file_entry = (
            fs._mv_file_entry if mv_file is None else _by_name(mv_file)
        )
        self._makedirs = fs._makedirs if makedirs is None else makedirs
        self.profile = storage_profile or UNKNOWN

    def verify_path(self, path: str) -> None:
        """Nothing: the simulated storage takes any path."""

    def ils(
        self, entry: dict[str, Any], **kwargs: Any
    ) -> AsyncIterator[dict[str, Any]]:
        return self._dir_ils(entry["name"], **kwargs)

    def ils_recursive(
        self, entry: dict[str, Any], prefix: bool = False
    ) -> AsyncIterator[dict[str, Any]]:
        if not self.recursive_listing:
            return super().ils_recursive(entry, prefix)
        elif prefix:
            name = entry["name"]
            top = name.rpartition("/")[0]
            return implied_directories(self.fs._list_prefix(name), top)
        else:
            name = entry["name"]
            return implied_directories(self.fs._ils_recursive(name), name)

    async def info(self, entry: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        return await self._info(entry["name"], **kwargs)

    async def rm_file(self, entry: dict[str, Any]) -> None:
        await self._rm_file(entry["name"])

    def rm_files(self, entries: list[dict[str, Any]]) -> Operation[str, RmState]:
        # The library's, each by rm_file, unless a test gives a request taking names.
        if self._rm_files is None:
            return super().rm_files(entries)
        request = self._rm_files
        return rm_by_request(self, entries, lambda es: request([e["name"] for e in es]))

    async def rmdir(self, entry: dict[str, Any]) -> None:
        await self._rmdir(entry["name"])

    async def makedirs(
        self,
        path: StoragePath,
        exist_ok: bool = False,
        *,
        missing: bool = False,
        parent: dict[str, Any] | None = None,
    ) -> None:
        await self._makedirs(path, exist_ok=exist_ok)

    async def cp_file(
        self,
        entry: dict[str, Any],
        path2: StoragePath,
        *,
        missing: bool = False,
        parent: dict[str, Any] | None = None,
    ) -> None:
        await self._cp_file_entry(entry, path2)

    async def mv_file(
        self,
        entry: dict[str, Any],
        path2: StoragePath,
        *,
        missing: bool = False,
        parent: dict[str, Any] | None = None,
    ) -> None:
        await self._mv_file_entry(entry, path2)

    async def rm_tree(self, entry: dict[str, Any]) -> None:
        if self._rm_tree is None:
            await super().rm_tree(entry)
        else:
            await self._rm_tree(entry["name"])

    async def mv_tree(
        self,
        entry: dict[str, Any],
        path2: StoragePath,
        *,
        parent: dict[str, Any] | None = None,
    ) -> None:
        if self._mv_tree is None:
            await super().mv_tree(entry, path2)
        else:
            await self._mv_tree(entry["name"], path2)

    async def cp_tree(
        self,
        entry: dict[str, Any],
        path2: StoragePath,
        *,
        parent: dict[str, Any] | None = None,
    ) -> None:
        if self._cp_tree is None:
            await super().cp_tree(entry, path2)
        else:
            await self._cp_tree(entry["name"], path2)


class FlatView(_Files, TreeFileOperationHandler):
    """A simulated storage as a handler listing keys, as object stores do, its primitives replaceable.

    The strategies call its ``ils``, ``ils_recursive``, ``info``,
    ``rm_files``, ``cp_file``, ``mv_file``, ``makedirs``, ``rmdir`` and
    ``rm_file``. Each calls the filesystem's own method with the entries'
    names, unless a test gives one, e.g. one that fails. ``list_prefix``, a
    listing of every key starting with a raw prefix, e.g. "data/2024-",
    answers ``ils_recursive``, its directories made up by
    `implied_directories`: the filesystem's own unless given. A ``cp_file``
    or ``mv_file`` given takes paths, the entry's name. ``fs`` may be None
    when all that a test calls is given.

    It verifies no path. Its ``operation_limit`` is 32 requests at a time
    unless given, and its ``rm_batch_size`` 1000. Its profile is unknown
    unless given, but for ``recursive_ls`` and ``recursive_ls_with_prefix``,
    always declared, and ``implicit_directories``, declared as the
    filesystem keeps them where left unknown and nothing else forbids it.
    ``rm_dir``, its ``rmdir``, takes the directory's name, e.g. to delete a
    marker. Its files are those of `TreeView`. It runs the tree strategies,
    as a `TreeFileOperationHandler`.
    """

    def __init__(
        self,
        fs: Any,
        *,
        list_prefix: Any = None,
        info: Any = None,
        rm_files: Any = None,
        cp_file: Any = None,
        mv_file: Any = None,
        makedirs: Any = None,
        rm_file: Any = None,
        rm_dir: Any = None,
        storage_profile: StorageProfile | None = None,
        operation_limit: asyncio.Semaphore | None = None,
        rm_batch_size: int = 1000,
    ) -> None:
        super().__init__(operation_concurrency=operation_limit or 32, io_concurrency=8)

        def own(name: str, given: Any) -> Any:
            return getattr(fs, name, None) if given is None else given

        self.fs = fs
        self._list_prefix = own("_list_prefix", list_prefix)
        self._info = own("_info", info)
        self._rm_files = own("_rm_files", rm_files)
        self._cp_file_entry = (
            own("_cp_file_entry", None) if cp_file is None else _by_name(cp_file)
        )
        self._mv_file_entry = (
            own("_mv_file_entry", None) if mv_file is None else _by_name(mv_file)
        )
        self._makedirs = own("_makedirs", makedirs)
        self._rm_file = own("_rm_file", rm_file)
        self._rmdir = own("_rmdir", rm_dir)
        # It lists keys, as object stores do: its profile says so, whatever it is
        # given, and that its directories are implicit, unless it says otherwise.
        profile = storage_profile or UNKNOWN
        implicit = profile.implicit_directories
        if implicit is None and not (
            profile.parents_required or profile.copy_parents_required
        ):
            implicit = not getattr(fs, "hierarchical", False)
        self.profile = replace(
            profile,
            implicit_directories=implicit,
            recursive_ls=True,
            recursive_ls_with_prefix=True,
        )
        self.rm_batch_size = rm_batch_size

    def verify_path(self, path: str) -> None:
        """Nothing: the simulated storage takes any path."""

    def ils(
        self, entry: dict[str, Any], **kwargs: Any
    ) -> AsyncIterator[dict[str, Any]]:
        return dir_ils(self.fs)(entry["name"], **kwargs)

    def ils_recursive(
        self, entry: dict[str, Any], prefix: bool = False
    ) -> AsyncIterator[dict[str, Any]]:
        name = entry["name"]
        if prefix:
            top = name.rpartition("/")[0]
            return implied_directories(self._list_prefix(name), top)
        else:
            return implied_directories(self._keys(name), name)

    async def _keys(self, name: str) -> AsyncIterator[dict[str, Any]]:
        """The keys below a directory, by ``list_prefix``: a file lists itself, a missing one raises."""
        listed = False
        async for key in self._list_prefix(f"{name}/" if name else ""):
            listed = True
            yield key
        if not listed and name:
            found = await self._info(name)  # Missing, it raises FileNotFoundError.
            if found["type"] != "directory":
                yield found

    async def info(self, entry: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        return await self._info(entry["name"], **kwargs)

    async def rm_file(self, entry: dict[str, Any]) -> None:
        await self._rm_file(entry["name"])

    async def rmdir(self, entry: dict[str, Any]) -> None:
        await self._rmdir(entry["name"])

    async def makedirs(
        self,
        path: StoragePath,
        exist_ok: bool = False,
        *,
        missing: bool = False,
        parent: dict[str, Any] | None = None,
    ) -> None:
        await self._makedirs(path, exist_ok=exist_ok)

    async def cp_file(
        self,
        entry: dict[str, Any],
        path2: StoragePath,
        *,
        missing: bool = False,
        parent: dict[str, Any] | None = None,
    ) -> None:
        await self._cp_file_entry(entry, path2)

    async def mv_file(
        self,
        entry: dict[str, Any],
        path2: StoragePath,
        *,
        missing: bool = False,
        parent: dict[str, Any] | None = None,
    ) -> None:
        await self._mv_file_entry(entry, path2)

    def rm(
        self,
        path: Any,
        *,
        maxdepth: int | None = None,
        ils_kwargs: dict[str, Any] | None = None,
    ) -> Operation[str, RmState]:
        """`_flat_rm` of this view: an object store's directories go with their last key."""
        return _flat_rm(self, path, maxdepth=maxdepth, ils_kwargs=ils_kwargs)

    def cp(
        self, dst: Any, path1: Any, path2: Any, **options: Any
    ) -> Operation[tuple[str, str], CpState]:
        """`_flat_cp` from this view: its keys in batches."""
        return _flat_cp(self, dst, path1, path2, **options)

    def mv(
        self, dst: Any, path1: Any, path2: Any, **options: Any
    ) -> Operation[tuple[str, str], MvState]:
        """`_flat_mv` from this view: its keys in batches."""
        return _flat_mv(self, dst, path1, path2, **options)

    def rm_files(self, entries: list[dict[str, Any]]) -> Operation[str, RmState]:
        # The filesystem's batch deletion, unless given, by one request per batch.
        # A marker is the key of its directory's name and "/", as on S3.
        request = self._rm_files
        return rm_by_request(
            self,
            entries,
            lambda es: request(
                [f"{e['name']}/" if e.get("marker") else e["name"] for e in es]
            ),
        )
