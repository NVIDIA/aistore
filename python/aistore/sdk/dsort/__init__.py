#
# SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
"""Deprecated dSort SDK, retained for compatibility with AIStore before 5.3.

All classes, methods, models, and constants in this package are deprecated and
will be removed in a future SDK release. AIStore 5.3 and later do not support dSort.
"""

from aistore.sdk.dsort.core import Dsort
from aistore.sdk.dsort.framework import DsortFramework, DsortShardsGroup, DsortAlgorithm
from aistore.sdk.dsort.ekm import ExternalKeyMap
