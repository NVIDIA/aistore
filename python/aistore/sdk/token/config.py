#
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
"""Token exchange configuration."""

from dataclasses import dataclass
from typing import Callable, Optional
from aistore.sdk.utils import is_plain_https_url


@dataclass(frozen=True)
class TokenExchangeConfig:
    """Configure HTTPS token exchange.

    Args:
        token_url: HTTPS endpoint without credentials, query, or fragment.
        identity: Picklable callable that maps an audience to a subject JWT.
            Raise TokenExchangeError or TokenExchangeRetryableError for expected
            identity failures; unexpected exceptions propagate unchanged.
        audience: Audience requested from the identity provider.
        ca_cert: Optional CA bundle for token-service HTTPS requests.
        timeout: Positive, finite timeout in seconds for each network operation.
    """

    token_url: str
    identity: Callable[[str], str]
    audience: str
    ca_cert: Optional[str] = None
    timeout: float = 10.0

    def __post_init__(self):
        if not is_plain_https_url(self.token_url):
            raise ValueError(
                "token_url must be an HTTPS URL without whitespace, credentials, query, or fragment"
            )
        if not callable(self.identity):
            raise ValueError("identity must be callable")
        if not self.audience or any(c.isspace() for c in self.audience):
            raise ValueError("audience must be nonempty and contain no whitespace")
        if not 0 < self.timeout < float("inf"):
            raise ValueError("timeout must be positive and finite")
