#
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#


class MultipartDecodeError(Exception):
    """Raised when multipart decoding fails."""


class BatchTruncatedError(RuntimeError):
    """Raised when archive iteration ends with fewer entries than requested."""
