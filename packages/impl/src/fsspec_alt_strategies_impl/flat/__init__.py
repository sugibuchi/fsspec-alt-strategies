# SPDX-FileCopyrightText: 2026 Tsuyoshi SUGIBUCHI
# SPDX-License-Identifier: Apache-2.0
"""Strategies for object stores, whose directories are the prefixes of their keys.

They list a tree by one ``ils_recursive`` per root, and send what they found in
batches, e.g. ``fsspec_alt_strategies_impl.flat.rm``. A handler chooses one by
overriding its strategy method, as `wrapper.flat.FsspecFlatHandler` does. This
package imports none of them.
"""
