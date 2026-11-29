"""Tests of the tree strategies on a listing naming one file twice, as Google Drive lists two files of one name."""

from __future__ import annotations

from typing import Any

from fsspec_alt_strategies_impl.common.operation import _collect_with_errors
from fsspec_alt_strategies_impl.tree.rm import _tree_rm
from fsspec_alt_strategies_impl_testing import SimulatedFileSystem, TreeView, dir_ils


def _fs() -> SimulatedFileSystem:
    fs = SimulatedFileSystem(hierarchical=True, asynchronous=True)
    for path in ("t/a/x", "t/a/y", "t/b/z"):
        fs.add_file(path, path.encode())
    return fs


def _twice(fs: SimulatedFileSystem) -> Any:
    """A listing giving t/a/x twice, each with an id of its own, as two items of one name."""
    listed = dir_ils(fs)

    async def ils(path: str, **kwargs: Any) -> Any:
        async for entry in listed(path, **kwargs):
            yield {**entry, "id": 1}
            if entry["name"] == "t/a/x":
                yield {**entry, "id": 2}

    return ils


async def test_rm_deletes_both_and_then_their_directory() -> None:
    fs = _fs()
    view = TreeView(fs, ils=_twice(fs))
    deleted, errors = await _collect_with_errors(_tree_rm(view, "t"))
    # Each entry is deleted, and counted: the directory is finished, then deleted.
    assert errors == []
    assert deleted.count("t/a/x") == 2
    assert deleted[-1] == "t"
    assert not await fs._exists("t")
