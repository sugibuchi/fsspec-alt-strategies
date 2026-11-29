# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""What the recursive copies and moves share: where their paths go, what the profile says, and their requests.

`_start` opens both handlers and reads where the paths given go, as fsspec's
``copy`` places them, into a `_Placement`, and the destination's profile into
`_Rules`. The rest are each copy's tools: `_top` places a match, `_send`
sends a file, `_request` runs a request, and `_map_event` maps an event to
what the operation yields. Each strategy writes its own map-reduce.

This module depends on `handler`, `operation`, `patterns` and `tree`.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field, replace
from glob import has_magic
from typing import TYPE_CHECKING, Any, cast

from .patterns import _search_roots
from .tree import _write

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from .handler import Entry, StorageHandler, StoragePath
    from .operation import Operation
    from .patterns import _Search
    from .transfer import _Transfer

__all__: list[str] = []


class _IntoItself(ValueError):
    """A copy or a move of a path into itself, within one storage: refused whole, as fsspec's is."""


@dataclass
class _Placement:
    """Where the matches go: under ``base``, a list's by their names, else in place of ``prefix``.

    ``prefix`` is the root of the tree a single path or pattern is in, as
    `patterns._search_roots` found it: the path itself, or the pattern's
    literal root. ``missing`` is whether ``path2`` was found missing, so that
    all below it is. ``dirs`` are the destination directories known to exist,
    with their entries where found, and ``known`` the entry of a single path
    given, as the caller found it.
    """

    base: StoragePath
    prefix: str | None
    missing: bool = False
    dirs: dict[str, Entry | None] = field(default_factory=dict)
    known: Entry | None = None

    def target(
        self, dst: StorageHandler, src: StorageHandler, name: str
    ) -> StoragePath:
        """Where a match goes, each name checked by the destination's ``join``: ValueError if refused."""
        if self.prefix is None:
            return dst.join(self.base, src.name(name))
        return dst.join(self.base, name[len(self.prefix) :].lstrip("/"))

    def way(self, dst: StorageHandler, src: StorageHandler, name: str) -> StoragePath:
        """Where the matches in a directory on the way to them go: a list's into path2.

        A pattern's tree is traversed from ``prefix``: what is on the way is
        below it.
        """
        return self.base if self.prefix is None else self.target(dst, src, name)

    def missing_at(self, target: str) -> bool:
        """Whether a destination is known missing: ``path2`` was found so, and it is below."""
        base = self.base
        return self.missing and (target == base or target.startswith(base + "/"))

    def exists(self, dst: StorageHandler, target: str) -> bool:
        """Whether a destination directory is known to exist: the root, or one placing the paths found."""
        return not target or target == dst.root or target in self.dirs


@dataclass(frozen=True)
class _Rules:
    """What the destination's profile says of a copy or move.

    ``parents_required``: a directory is made before what goes in it.
    ``implicit``: the source's directories go with their last file, a move
    deleting only those with a marker. ``whole``: a directory matched may go
    whole, by one request.
    """

    parents_required: bool
    implicit: bool
    whole: bool


async def _start(
    src: StorageHandler,
    dst: StorageHandler,
    path1: StoragePath | Sequence[StoragePath],
    path2: StoragePath,
    path1_entry: Entry | None,
    *,
    move: bool,
    same_storage: bool,
    maxdepth: int | None,
) -> tuple[_Placement, _Rules, list[tuple[str, list[_Search]]]] | None:
    """Open both handlers, and read where the paths go, the rules, and the trees to traverse: None for a single path onto itself, left as it is."""
    await src.open()
    await dst.open()  # A plain filesystem a router copies to: unknown.
    roots = _search_roots(src, path1, maxdepth=maxdepth)
    # A single path or pattern is in one tree: its root is where its matches
    # are placed from. A list's go under their names.
    root = roots[0][0] if isinstance(path1, str) else None
    placement = await _place(
        src, dst, path1, path2, path1_entry, root, move, same_storage
    )
    if placement is None:
        return None
    profile = dst.profile
    implicit = bool(profile.implicit_directories)
    # Unknown, directories are made first. Within one storage, a file goes by
    # the storage's own copy or move, whose parents the profile tells.
    declared = (
        profile.copy_parents_required if same_storage else profile.parents_required
    )
    parents_required = declared is not False and not implicit
    if move and same_storage and not implicit and profile.renames_files is not False:
        parents_required = True  # A rename makes no parent, as a write may.
    # Only within one storage does the profile tell how a directory goes whole.
    # One gone whole would take what is deeper than maxdepth along, and a path
    # ending with "/" goes as its contents.
    whole = profile.renames_directories if move else profile.copies_directories
    rules = _Rules(
        parents_required=parents_required,
        # A move between two storages makes its directories, as it deletes them.
        implicit=implicit and (same_storage or not move),
        whole=same_storage and bool(whole) and maxdepth is None,
    )
    return placement, rules, roots


async def _place(
    src: StorageHandler,
    dst: StorageHandler,
    path1: StoragePath | Sequence[StoragePath],
    path2: StoragePath,
    path1_entry: Entry | None,
    root: str | None,
    move: bool,
    same_storage: bool,
) -> _Placement | None:
    """Where the paths given go, as fsspec's ``copy`` places them: None for a single path onto itself.

    ``root`` is the tree's a single path or pattern is in, None for a list. A
    list's go into ``path2`` under their names, and a pattern's matches under
    its root, e.g. "data" for "data/*/x". A single path goes into ``path2``
    if it is a directory, or ends with "/", unless the path does: else onto
    it. ValueError if it goes into itself.
    """
    destination = dst.verified(path2)  # ValueError if refused.
    if root is None or not isinstance(path1, str) or has_magic(path1):
        return _Placement(destination, root)
    if same_storage and root == destination:
        return None
    placement = _Placement(destination, root)
    if path1_entry is not None:
        placement.known = {**path1_entry, "name": root}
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


def _top(
    placement: _Placement,
    src: StorageHandler,
    dst: StorageHandler,
    name: str,
    *,
    move: bool,
    same_storage: bool,
) -> StoragePath | None:
    """Where a match goes: None for a list's path onto itself, left; _IntoItself into itself; ValueError if refused."""
    target = placement.target(dst, src, name)
    if not same_storage:
        return target
    if placement.prefix is None and target == name:
        return None
    if not name or target == name or target.startswith(name + "/"):
        verb = "move" if move else "copy"
        raise _IntoItself(f"Cannot {verb} {name!r} into itself: {target!r}")
    return target


def _into_itself(group: BaseExceptionGroup[Any]) -> BaseException | None:
    """A match refused into itself, in a task below a root's: the first, raised alone."""
    refused = group.subgroup(_IntoItself)
    first: BaseException | None = refused
    while isinstance(first, BaseExceptionGroup):
        first = first.exceptions[0]
    return first


async def _request(
    op: Operation[Any, Any], src: StorageHandler, request: Callable[[], Awaitable[Any]]
) -> bool | Exception:
    """Run a request under a permit of the source's limit, to its end even when closed: whether it went, or its error. None starts once cancelled."""

    async def limited() -> bool:
        async with src.operation_limit:
            if op.cancelling():
                return False
            await request()
            return True

    try:
        return await _write(limited())
    except Exception as error:
        return error


async def _send(
    transfer: _Transfer,
    dst: StorageHandler,
    entry: Entry,
    target: StoragePath,
    *,
    move: bool,
    missing: bool,
    parent: Entry | None,
) -> None:
    """Copy or move a file by the transfer, told its hints: one a copy's destination refused to overwrite is replaced."""
    try:
        await transfer(entry, target, missing=missing, parent=parent)
    except FileExistsError as refused:
        if move:
            raise
        found = await dst.info(dst.entry(target))
        if found["type"] == "directory":
            raise refused from None
        await dst.rm_file({**found, "name": target})
        await transfer(entry, target, parent=parent)


async def _rmdir(src: StorageHandler, entry: Entry) -> None:
    """Delete a source directory a move emptied: one gone counts as deleted."""
    with contextlib.suppress(FileNotFoundError):
        await src.rmdir(entry)


def _rm_request(
    rules: _Rules, entry: Entry, roots: set[str], maxdepth: int | None
) -> bool:
    """Whether a source directory a move emptied takes a request: one with no object of its own went with its last file.

    A root may have a marker its entry, made from the path given, cannot
    tell. Below it, a listing tells each marker.
    """
    return (
        not rules.implicit
        or bool(entry.get("marker"))
        or (maxdepth is None and entry["name"] in roots)
    )


def _count(op: Operation[Any, Any], **counts: int) -> None:
    """Count in the state what was done, as it is: yielded or not, e.g. once closed."""
    state = op.state
    op.state = replace(
        state, **{k: (getattr(state, k) or 0) + v for k, v in counts.items()}
    )


def _map_event(op: Operation[Any, Any], src: StorageHandler, event: Any) -> Any:
    """What the operation yields of an event, ``("done", source, destination)`` or ``(entry, error)``, its state's current its source."""
    state = op.state
    if event[0] == "done":
        op.state = replace(state, current=event[1])
        return event[1], event[2]
    entry, error = event
    current = src.trim(entry["name"]) or state.current
    op.state = replace(state, current=current, errors=state.errors + 1)
    return cast("Exception", error)


def _unlisted(src: StorageHandler, entry: Entry, roots: set[str]) -> bool:
    """Whether a directory is a path given, on an object store, with nothing to show it exists."""
    return (
        entry["name"] in roots
        and not entry.get("marker")
        and src.profile.implicit_directories is True
    )
