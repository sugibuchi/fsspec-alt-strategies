# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""Paths, as the strategies take them.

`fixed_prefix` is for a handler's ``verify_path``, which sees glob patterns
too: it gives the part of a pattern before its first wildcard.

This module depends on nothing else in the package.
"""

from __future__ import annotations

import re

__all__ = ["fixed_prefix"]

_WILDCARD = re.compile(r"[*?[]")
"""A character of a glob pattern, as fsspec's ``has_magic`` finds them."""


def fixed_prefix(path: str) -> str:
    """The part of a path before its first segment holding a wildcard: the path itself without one.

    A handler's ``verify_path`` sees a glob pattern as its caller gave it,
    e.g. ``abfs://data/2026-*/x.csv``. One whose names refuse ``*``, ``?`` or
    ``[`` verifies the pattern's fixed prefix instead, e.g. ``abfs://data``,
    the directory the glob starts from: the names it matches below are the
    storage's own, listed. A URL's protocol, and what it names beyond the
    path, stay in the prefix, so that the handler still checks them.

    Parameters
    ----------
    path : str
        A path or URL, maybe a glob pattern.

    Returns
    -------
    str
        The prefix, without a trailing "/" unless it is a root, e.g. "/" or
        ``abfs://``. A pattern whose first segment holds a wildcard gives
        that root, or "" for a relative path.

    Examples
    --------
    >>> fixed_prefix("abfs://data/2026-*/x.csv")
    'abfs://data'
    >>> fixed_prefix("abfs://data-*/x.csv")
    'abfs://'
    >>> fixed_prefix("/home/me/*.txt")
    '/home/me'
    >>> fixed_prefix("data/x.csv")
    'data/x.csv'
    """
    wildcard = _WILDCARD.search(path)
    if wildcard is None:
        return path
    head = path[: wildcard.start()]
    prefix = head[: head.rfind("/") + 1]  # Up to the last "/" before it, or "".
    trimmed = prefix.rstrip("/")
    if trimmed.endswith(":") or not trimmed:
        # A root, which keeps its "/": a URL's, e.g. "file:///", or "/".
        return prefix
    else:
        return trimmed
