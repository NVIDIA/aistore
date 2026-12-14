#
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
"""SPIFFE Workload API identity."""

from dataclasses import dataclass
from typing import Optional

try:
    from spiffe import WorkloadApiClient
    from spiffe.errors import ArgumentError, PySpiffeError
except ModuleNotFoundError as err:
    if err.name != "spiffe":
        raise
    raise ImportError(
        "SPIFFE identity requires the optional dependency: pip install 'aistore[spiffe]'"
    ) from None

from aistore.sdk.errors import TokenExchangeError, TokenExchangeRetryableError


@dataclass(frozen=True)
class SpiffeIdentity:
    """Fetch a JWT-SVID for an audience from the SPIFFE Workload API.

    Requires the ``aistore[spiffe]`` extra.

    Args:
        socket_path: Workload API socket URI. None uses SPIFFE_ENDPOINT_SOCKET.
        timeout: Seconds to wait for the Workload API.
    """

    socket_path: Optional[str] = None
    timeout: float = 10.0

    def __call__(self, audience: str) -> str:
        failure = ""
        error_type = TokenExchangeRetryableError
        try:
            with WorkloadApiClient(
                socket_path=self.socket_path, default_timeout=self.timeout
            ) as workload:
                return workload.fetch_jwt_svid(audience={audience}).token
        except PySpiffeError as err:
            # Library messages can contain identity material.
            failure = type(err).__name__
            if isinstance(err, ArgumentError):
                error_type = TokenExchangeError
        raise error_type(f"Workload API identity lookup failed ({failure})")
