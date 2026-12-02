#
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

"""
Content iterator providers for streaming object data.

This package provides iterators for fetching object content either sequentially
or in parallel using concurrent range-reads.
"""

from aistore.sdk.obj.content_iterator.base import BaseContentIterProvider, StreamBounds
from aistore.sdk.obj.content_iterator.buffer import ParallelBuffer
from aistore.sdk.obj.content_iterator.sequential import ContentIterProvider
from aistore.sdk.obj.content_iterator.parallel import ParallelContentIterProvider

__all__ = [
    "BaseContentIterProvider",
    "ContentIterProvider",
    "ParallelBuffer",
    "ParallelContentIterProvider",
    "StreamBounds",
]
