"""Tests of `common.cp`'s `_place`: where a copy's matches go, as the traversal finds them."""

from __future__ import annotations

from typing import Any

from fsspec_alt_strategies_impl.common.cp import _Placement, _start
from fsspec_alt_strategies_impl_testing import SimulatedFileSystem, TreeView


async def _missing(path: str) -> dict[str, Any]:
    raise FileNotFoundError(path)


def _storage() -> TreeView:
    """A storage whose destination is missing."""
    fs = SimulatedFileSystem(hierarchical=True, asynchronous=True)
    return TreeView(fs, info=_missing)


async def _placed(path1: Any, path2: str) -> tuple[TreeView, _Placement]:
    storage = _storage()
    started = await _start(
        storage,
        storage,
        path1,
        path2,
        None,
        move=False,
        same_storage=True,
        maxdepth=None,
    )
    assert started is not None
    return storage, started[0]


async def test_a_patterns_matches_go_below_its_literal_root() -> None:
    storage, placement = await _placed("data/*/x", "dest")
    assert placement.prefix == "data"
    assert placement.target(storage, storage, "data/2023/x") == "dest/2023/x"


async def test_matches_without_a_literal_root_go_under_the_destination() -> None:
    storage, placement = await _placed("*1", "dest")
    assert placement.target(storage, storage, "x1") == "dest/x1"
    assert placement.target(storage, storage, "y1") == "dest/y1"


async def test_a_lists_paths_go_under_their_names() -> None:
    storage, placement = await _placed(["a/x", "b/*"], "dest")
    assert placement.prefix is None
    assert placement.target(storage, storage, "a/x") == "dest/x"
    assert placement.target(storage, storage, "b/y") == "dest/y"


async def test_a_single_path_onto_a_missing_destination() -> None:
    storage, placement = await _placed("data", "dest")
    # Found missing: all below it is.
    assert (placement.base, placement.missing) == ("dest", True)
    assert placement.target(storage, storage, "data/a/x") == "dest/a/x"


async def test_a_single_path_onto_itself_is_left() -> None:
    storage = _storage()
    started = await _start(
        storage,
        storage,
        "data",
        "data",
        None,
        move=False,
        same_storage=True,
        maxdepth=None,
    )
    assert started is None
