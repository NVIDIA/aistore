#
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
"""Access tokens refreshed on demand by the caller that needs them."""

from dataclasses import dataclass, field
from time import monotonic, time
from typing import Optional

from aistore.sdk.errors import TokenExchangeError, TokenExchangeRetryableError
from aistore.sdk.token.config import TokenExchangeConfig
from aistore.sdk.token.exchange import exchange
from aistore.sdk.utils import get_logger

logger = get_logger(__name__)

# A token younger than this is not replaced after a 401: a new one would not help.
MIN_TOKEN_AGE = 5.0
REFRESH_FRACTION = 0.85
SAFETY_MARGIN = 10.0
TRANSIENT_BACKOFF = 1.0
REJECTED_BACKOFF = 5.0


@dataclass(frozen=True)
class AccessToken:
    """A bearer token with deadlines on the monotonic clock."""

    token: str = field(repr=False)
    issued_at: float
    refresh_at: float
    expires_at: float


class TokenProvider:
    """Serve an access token, exchanging identity for a new one when needed.

    Does not support concurrent use across threads. Use a separate provider per
    thread. The caller owns lifecycle checks.

    Args:
        config: Token exchange configuration.
    """

    def __init__(self, config: TokenExchangeConfig):
        self._config = config
        self._token: Optional[AccessToken] = None
        self._retry_at = 0.0

    def __getstate__(self) -> dict:
        return {"config": self._config}

    def __setstate__(self, state: dict):
        self._config = state["config"]
        self._token = None
        self._retry_at = 0.0

    @property
    def current_token(self) -> Optional[str]:
        """The cached token if it has not expired. Never touches the network."""
        token = self._token
        if token is not None and monotonic() < token.expires_at:
            return token.token
        return None

    def get(self) -> str:
        """Return a valid access token, exchanging for one if needed.

        Raises:
            TokenExchangeError: No valid token could be obtained.
        """
        token = self._token
        now = monotonic()
        if token is not None and now < token.refresh_at:
            return token.token
        if token is not None and now < self._retry_at:
            return token.token
        try:
            value, exp = exchange(self._config)
            received = monotonic()
            lifetime = exp - time()
            margin = min(SAFETY_MARGIN, lifetime * 0.1)
            expires_at = received + lifetime - margin
            if lifetime <= 0:
                raise TokenExchangeError(
                    "token exchange returned an expired token (check clock skew)"
                )
        except TokenExchangeError as err:
            # Keep no exception or traceback after the attempt.
            failure_type = (
                TokenExchangeRetryableError
                if isinstance(err, TokenExchangeRetryableError)
                else TokenExchangeError
            )
            failure_message = str(err)
        else:
            self._token = AccessToken(
                value, received, received + lifetime * REFRESH_FRACTION, expires_at
            )
            self._retry_at = 0.0
            return value
        finished = monotonic()
        if token is not None and finished < token.expires_at:
            delay = (
                TRANSIENT_BACKOFF
                if issubclass(failure_type, TokenExchangeRetryableError)
                else REJECTED_BACKOFF
            )
            self._retry_at = min(
                finished + max(delay, finished - now), token.expires_at
            )
            logger.warning("Token refresh failed: %s", failure_message)
            return token.token
        self._retry_at = 0.0
        raise failure_type(failure_message)

    def invalidate(self, sent: str) -> bool:
        """Discard the token a server rejected.

        Args:
            sent: The token that was sent with the rejected request.

        Returns:
            True if retrying the request with a fresh ``get()`` may succeed.
        """
        token = self._token
        if token is None or token.token != sent:
            return True
        if monotonic() - token.issued_at < MIN_TOKEN_AGE:
            return False
        self._token = None
        self._retry_at = 0.0
        return True
