#
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
"""A single RFC 8693 token exchange."""

import base64

from pydantic import BaseModel, ConfigDict, Field, ValidationError
import requests

from aistore.sdk.const import HEADER_ACCEPT, JSON_CONTENT_TYPE
from aistore.sdk.errors import TokenExchangeError, TokenExchangeRetryableError
from aistore.sdk.token.config import TokenExchangeConfig

_GRANT_TYPE = "grant_type"
_SUBJECT_TOKEN = "subject_token"
_SUBJECT_TOKEN_TYPE = "subject_token_type"
_REQUESTED_TOKEN_TYPE = "requested_token_type"

_TOKEN_EXCHANGE_GRANT = "urn:ietf:params:oauth:grant-type:token-exchange"
_JWT_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:jwt"
_ACCESS_TOKEN_TYPE = "urn:ietf:params:oauth:token-type:access_token"


class _Model(BaseModel):
    model_config = ConfigDict(
        strict=True, hide_input_in_errors=True, extra="ignore", frozen=True
    )


class _Reply(_Model):
    access_token: str = Field(pattern=r"^[\x21-\x7e]+$", repr=False)
    token_type: str = Field(pattern=r"(?i)^bearer$")


class _Claims(_Model):
    exp: float = Field(allow_inf_nan=False)


class _ErrorReply(_Model):
    error: str = Field(pattern=r"^[A-Za-z0-9_]{1,64}$")


def _no_auth(request):
    # An explicit auth handler stops Requests from reading netrc credentials.
    return request


def exchange(config: TokenExchangeConfig) -> tuple[str, float]:
    """Exchange the configured identity for a bearer JWT and its expiry.

    Raises:
        TokenExchangeRetryableError: A transient identity or exchange failure.
        TokenExchangeError: The identity lookup or exchange failed.
    """
    body = _post(
        config,
        {
            _GRANT_TYPE: _TOKEN_EXCHANGE_GRANT,
            _SUBJECT_TOKEN: _subject_token(config),
            _SUBJECT_TOKEN_TYPE: _JWT_TOKEN_TYPE,
            _REQUESTED_TOKEN_TYPE: _ACCESS_TOKEN_TYPE,
        },
    )
    try:
        reply = _Reply.model_validate_json(body)
        _, payload, _ = reply.access_token.split(".")
        claims = _Claims.model_validate_json(
            base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4))
        )
    except ValueError:
        result = None
    else:
        result = reply.access_token, claims.exp
    if result is None:
        raise TokenExchangeError("token exchange returned an invalid response")
    return result


def _subject_token(config: TokenExchangeConfig) -> str:
    subject = config.identity(config.audience)
    if not isinstance(subject, str) or not subject:
        raise TokenExchangeError("identity lookup returned no token")
    return subject


def _request_error(err: Exception) -> TokenExchangeError:
    retryable = not isinstance(err, requests.exceptions.SSLError) and isinstance(
        err,
        (
            requests.Timeout,
            requests.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ContentDecodingError,
        ),
    )
    error_type = TokenExchangeRetryableError if retryable else TokenExchangeError
    return error_type(f"token exchange request failed ({type(err).__name__})")


def _post(config: TokenExchangeConfig, form: dict) -> bytes:
    failure = None
    try:
        response = requests.post(
            config.token_url,
            data=form,
            headers={HEADER_ACCEPT: JSON_CONTENT_TYPE},
            auth=_no_auth,
            verify=config.ca_cert or True,
            allow_redirects=False,
            timeout=config.timeout,
        )
        status, content = response.status_code, response.content
    except OSError as err:
        failure = _request_error(err)
    if failure is not None:
        raise failure
    if status == 200:
        return content
    try:
        code = _ErrorReply.model_validate_json(content).error
    except ValidationError:
        code = None
    detail = f" ({code})" if code else ""
    error_type = (
        TokenExchangeRetryableError
        if status == 429 or status >= 500
        else TokenExchangeError
    )
    raise error_type(f"token exchange returned HTTP {status}{detail}")
