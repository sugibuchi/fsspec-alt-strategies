# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""gcsfs's ``GCSFileSystem``, wrapped as a handler listing keys, by prefix and deleting in full batches.

`GcsfsHandler` uses what gcsfs has beside fsspec's API:

- its ``ils_recursive`` with ``prefix`` gives gcsfs's ``_find`` the prefix, which lists only
  the objects starting with it: for the glob "data/2024-*", those of
  "data/2024-", not all of "data/". gcsfs still gathers every page before
  answering, so the listing is held whole, not streamed.
- its ``rm_files`` deletes a batch by gcsfs's own ``_rm_files``, one batch
  request of up to 100 objects, GCS's most. gcsfs's ``_rm``, which the generic
  handler calls, sends batches of 20 since gcsfs 2026's ``ExtendedGcsFileSystem``,
  and on a bucket with a hierarchical namespace first asks each key's info.

Its copies are the generic one's, as gcsfs's ``objects.rewrite`` asks nothing
first.

On a bucket with a hierarchical namespace, folders are objects of their own,
which a recursive ``rm`` or ``mv`` deletes by gcsfs's ``rmdir``, as its
profile leaves ``implicit_directories`` unknown. As a handler has one
profile, a router holding a handler per bucket may declare each kind.

It imports nothing of gcsfs: it calls the wrapped filesystem's own methods.
Those are private, as of gcsfs 2026.x: where ``_find`` takes no ``prefix``, or
``_rm_files`` is missing, it lists or deletes as the generic handler does.

This module depends on `flat`, and the package's `flat.listing`.
"""

from __future__ import annotations

import inspect
from typing import TYPE_CHECKING, Any

from fsspec_alt_strategies.profile import StorageProfile

from ..flat.listing import implied_directories
from .flat import FsspecFlatHandler

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping

    from ..common.handler import Entry

__all__ = ["GCSFS_PROFILE", "GcsfsHandler"]

GCSFS_PROFILE = StorageProfile(
    parents_required=False,
    copy_parents_required=False,
    implicit_directories=None,
    renames_files=False,
    renames_directories=False,
    deletes_directories=False,
    copies_directories=False,
    case_sensitive=True,
    recursive_ls=True,
    recursive_ls_with_prefix=True,
)
"""GCS through gcsfs, for buckets without a hierarchical namespace.

One with it has folders of their own, deleted by ``rmdir``, as
``implicit_directories`` is left unknown. Its mv is fsspec's copy, then a
delete.
"""

_BATCH = 100
"""The most calls one GCS batch request takes."""


class GcsfsHandler(FsspecFlatHandler):
    """A gcsfs filesystem as a handler listing keys, listing by prefix and deleting in full batches.

    It declares what is known of GCS: `GCSFS_PROFILE`, 32 requests and 8 data
    calls at a time, and batches of 100 deletions, the most objects one batch
    request deletes. It takes what `FsspecFlatHandler` takes, to change one:
    ``rm_batch_size`` is best a multiple of 100. It suits buckets without a
    hierarchical namespace.

    Examples
    --------
    >>> flat = FileSystemWrapper(GcsfsHandler(gcsfs.GCSFileSystem()))
    """

    profile = GCSFS_PROFILE
    operation_concurrency = 32
    io_concurrency = 8
    rm_batch_size = _BATCH

    def ils_recursive(
        self, entry: Entry, prefix: bool = False, **kwargs: Any
    ) -> AsyncIterator[Entry]:
        name = entry["name"]
        top, _, start = name.rpartition("/")
        if (
            prefix
            and top
            and not kwargs
            and self.asynchronous
            and _takes_prefix(self.fs._find)
        ):
            return implied_directories(self._objects(top, start), top)
        else:
            # A directory, the buckets, or a caller's options, which gcsfs's find
            # takes: as the generic handler lists them.
            return super().ils_recursive(entry, prefix, **kwargs)

    async def _objects(self, top: str, start: str) -> AsyncIterator[Entry]:
        """Every object starting with ``top/start``, in name order, listed by that prefix."""
        try:
            found = await self.fs._find(top, detail=True, prefix=start)
        except FileNotFoundError:
            return  # A missing bucket lists nothing, as a missing prefix does.
        for entry in sorted(found.values(), key=lambda e: e["name"]):
            yield entry

    async def _rm_batch(self, entries: list[Entry]) -> Mapping[str, Exception] | None:
        # gcsfs batches deletions only on Google's own endpoint: elsewhere, e.g. on
        # an emulator, its _rm deletes one object per request.
        rm_files = getattr(self.fs, "_rm_files", None)
        if rm_files is None or not getattr(self.fs, "on_google", False):
            return await super()._rm_batch(entries)

        paths = [e["name"] for e in entries]
        refused: dict[str, Exception] = {}
        for start in range(0, len(paths), _BATCH):
            batch = paths[start : start + _BATCH]
            refused.update(await self._refused(batch, await rm_files(batch)))
        return refused

    async def _refused(
        self, batch: list[str], outcomes: list[Any]
    ) -> dict[str, Exception]:
        """The keys of a batch not deleted, each with an error, from gcsfs's outcomes.

        gcsfs answers each object deleted by its path, and each other by an
        OSError naming no key, a missing object's 404 among them. So a key not
        deleted is asked for only when an error other than a 404 came back:
        still there, it was refused.
        """
        deleted = {o for o in outcomes if isinstance(o, str)}
        errors = [o for o in outcomes if isinstance(o, Exception) and not _absent(o)]
        if not errors:
            return {}  # Each key not deleted was missing: no error.

        refused: dict[str, Exception] = {}
        for key in batch:
            if key in deleted:
                continue
            try:
                await self.fs._info(key)
            except FileNotFoundError:
                continue
            # gcsfs ties no error to its key: each key refused gets the batch's first.
            refused[key] = OSError(f"{key} was not deleted: {errors[0]}")
        return refused


def _absent(error: Exception) -> bool:
    """Whether gcsfs's error of a batch deletion is a missing object's, which is no error."""
    text = str(error)
    return "No such object" in text or '"code": 404' in text or ": 404" in text


def _takes_prefix(find: Any) -> bool:
    """Whether a ``_find`` lists by a prefix, as gcsfs's does: fsspec's passes it on to ``_ls``."""
    try:
        return "prefix" in inspect.signature(find).parameters
    except (TypeError, ValueError):
        return False
