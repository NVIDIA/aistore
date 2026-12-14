#
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
# pylint: disable=missing-function-docstring,missing-class-docstring
import base64
import json
import subprocess
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import requests
from spiffe.errors import ArgumentError, PySpiffeError

from aistore.sdk.errors import TokenExchangeError, TokenExchangeRetryableError
from aistore.sdk.token import exchange as exchange_module
from aistore.sdk.token.config import TokenExchangeConfig
from aistore.sdk.token.exchange import exchange
from aistore.sdk.token.spiffe import SpiffeIdentity
from aistore.sdk.token import spiffe as spiffe_module

SUBJECT = "subject.jwt.secret"
WALL = 1_000_000.0


def _identity(audience):
    return SUBJECT if audience == "aud" else "wrong"


def _config(**overrides):
    args = {
        "token_url": "https://tokens.example/exchange",
        "identity": _identity,
        "audience": "aud",
    }
    args.update(overrides)
    return TokenExchangeConfig(**args)


def _reply(status=200, **fields):
    body = {
        "access_token": ACCESS,
        "token_type": "Bearer",
        "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        "expires_in": 100,
    }
    body.update(fields)
    body = {key: value for key, value in body.items() if value is not None}
    return SimpleNamespace(status_code=status, content=json.dumps(body).encode())


def _jwt(exp):
    def part(value):
        return base64.urlsafe_b64encode(json.dumps(value).encode()).rstrip(b"=")

    return b".".join([part({"alg": "none"}), part({"exp": exp}), b"sig"]).decode()


ACCESS = _jwt(WALL + 100)


class TestExchange(unittest.TestCase):
    def setUp(self):
        post = patch.object(exchange_module.requests, "post")
        self.post = post.start()
        self.addCleanup(post.stop)

    def _assert_failure(self, failure, error_type=TokenExchangeError, message=None):
        self.post.reset_mock()
        self.post.side_effect = [failure, _reply()]
        with self.assertRaises(TokenExchangeError) as ctx:
            exchange(_config())
        self.assertIs(type(ctx.exception), error_type)
        if message is not None:
            self.assertEqual(message, str(ctx.exception))
        self.assertIsNone(ctx.exception.__cause__)
        self.assertIsNone(ctx.exception.__context__)
        for secret in (SUBJECT, ACCESS, "secret"):
            self.assertNotIn(secret, str(ctx.exception))
            self.assertNotIn(secret, repr(ctx.exception))
        self.post.assert_called_once()

    def test_request_and_expiry(self):
        self.post.return_value = _reply()
        token = exchange(_config(ca_cert="/ca.pem", timeout=3))
        self.assertEqual((ACCESS, WALL + 100), token)
        args, kwargs = self.post.call_args
        self.assertEqual(("https://tokens.example/exchange",), args)
        self.assertEqual(
            {
                "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                "subject_token": SUBJECT,
                "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
            },
            kwargs["data"],
        )
        self.assertEqual("/ca.pem", kwargs["verify"])
        self.assertEqual(3, kwargs["timeout"])
        self.assertFalse(kwargs["allow_redirects"])
        self.assertNotIn("Authorization", kwargs["headers"])
        request = object()
        self.assertIs(request, kwargs["auth"](request))

    def test_jwt_exp_is_the_only_lifetime_source(self):
        for fields in (
            {"expires_in": 0},
            {"expires_in": "invalid", "issued_token_type": "urn:other"},
            {"expires_in": None, "issued_token_type": None},
        ):
            self.post.return_value = _reply(**fields)
            self.assertEqual((ACCESS, WALL + 100), exchange(_config()))

    def test_invalid_jwt_exp_is_rejected(self):
        for token in (
            "opaque-token",
            _jwt("soon"),
            _jwt(10**400),
            _jwt(float("inf")),
            _jwt(float("nan")),
            _jwt(True),
            "a.b.c",
            "a." + base64.urlsafe_b64encode(b"{}").decode() + ".c",
            "a." + base64.urlsafe_b64encode(b"[" * 1000).decode() + ".c",
        ):
            with self.subTest(token=token[:20]):
                self._assert_failure(_reply(access_token=token))

    def test_transient_failures_raise_without_retry(self):
        for failure in (
            _reply(503),
            _reply(429),
            requests.ConnectTimeout("secret"),
            requests.ConnectionError("secret"),
        ):
            with self.subTest(failure=failure):
                self._assert_failure(failure, TokenExchangeRetryableError)

    def test_client_errors_are_not_retried(self):
        self._assert_failure(
            SimpleNamespace(
                status_code=400,
                content=b'{"error":"invalid_grant","error_description":"secret"}',
            ),
            message="token exchange returned HTTP 400 (invalid_grant)",
        )

    def test_unusable_error_bodies_are_omitted(self):
        for content in (
            b"not json",
            b"[]",
            b'{"error":"has space"}',
            b'{"error":7}',
            b"[" * 1000,
        ):
            with self.subTest(content=content[:40]):
                self._assert_failure(
                    SimpleNamespace(status_code=401, content=content),
                    message="token exchange returned HTTP 401",
                )

    def test_transport_failures_are_sanitized(self):
        cases = [
            (requests.exceptions.SSLError("secret"), False),
            (OSError("Could not find CA bundle /secret/ca.pem"), False),
            (requests.TooManyRedirects("secret"), False),
            (requests.ConnectionError("secret"), True),
            (requests.ReadTimeout("secret"), True),
            (requests.exceptions.ChunkedEncodingError("secret"), True),
            (requests.exceptions.ContentDecodingError("secret"), True),
        ]
        for failure, retryable in cases:
            with self.subTest(failure=type(failure).__name__):
                self._assert_failure(
                    failure,
                    TokenExchangeRetryableError if retryable else TokenExchangeError,
                    f"token exchange request failed ({type(failure).__name__})",
                )

    def test_invalid_replies_are_rejected(self):
        for fields in (
            {"access_token": None},
            {"access_token": ""},
            {"access_token": "has space"},
            {"access_token": 7},
            {"token_type": "mac"},
            {"token_type": None},
        ):
            with self.subTest(fields=fields):
                self._assert_failure(_reply(**fields))
        for body in (b"{", b"[" * 1000):
            self._assert_failure(SimpleNamespace(status_code=200, content=body))

    def test_identity_errors_pass_through_without_a_request(self):
        for failure in (
            ValueError("invalid identity configuration"),
            TokenExchangeRetryableError("no svid"),
        ):
            with self.subTest(error_type=type(failure)):
                with self.assertRaises(type(failure)) as ctx:
                    exchange(_config(identity=MagicMock(side_effect=failure)))
                self.assertIs(failure, ctx.exception)
                self.post.assert_not_called()

    def test_empty_identity_is_rejected(self):
        for value in ("", None, 7):
            with self.assertRaises(TokenExchangeError):
                exchange(_config(identity=lambda _, v=value: v))


class TestConfig(unittest.TestCase):
    def test_valid(self):
        config = _config(
            token_url="https://tokens.example:8443/x", timeout=2, ca_cert="/ca.pem"
        )
        self.assertEqual(2, config.timeout)
        with self.assertRaises(AttributeError):
            config.timeout = 3

    def test_invalid(self):
        for overrides in (
            {"token_url": "http://tokens.example/x"},
            {"token_url": "https:///x"},
            {"token_url": "https://host:abc/x"},
            {"token_url": "https://host:99999/x"},
            {"token_url": "https://u:p@tokens.example/x"},
            {"token_url": "https://tokens.example/x?a=b"},
            {"token_url": "https://tokens.example/x#f"},
            {"token_url": "https://tokens.example/a b"},
            {"identity": "not callable"},
            {"audience": ""},
            {"audience": "a b"},
            {"timeout": 0},
            {"timeout": float("inf")},
            {"timeout": float("nan")},
        ):
            with self.assertRaises(ValueError, msg=overrides):
                _config(**overrides)


class TestSpiffeIdentity(unittest.TestCase):
    def test_missing_extra_has_install_guidance(self):
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys; sys.modules['spiffe'] = None; "
                "from aistore.sdk import Client; "
                "from aistore.sdk.token.config import TokenExchangeConfig; "
                "from aistore.sdk.token.spiffe import SpiffeIdentity",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertNotEqual(0, result.returncode)
        self.assertIn("pip install 'aistore[spiffe]'", result.stderr)

    def setUp(self):
        client = patch.object(spiffe_module, "WorkloadApiClient")
        self.client = client.start()
        self.addCleanup(client.stop)
        self.workload = self.client.return_value.__enter__.return_value

    def test_fetches_jwt_svid_for_audience(self):
        self.workload.fetch_jwt_svid.return_value = SimpleNamespace(token=SUBJECT)
        token = SpiffeIdentity("unix:///spire.sock", 4)("aud")
        self.assertEqual(SUBJECT, token)
        self.client.assert_called_once_with(
            socket_path="unix:///spire.sock", default_timeout=4
        )
        self.workload.fetch_jwt_svid.assert_called_once_with(audience={"aud"})

    def test_library_errors_are_sanitized(self):
        for error, expected in (
            (ArgumentError, TokenExchangeError),
            (PySpiffeError, TokenExchangeRetryableError),
        ):
            for source in (self.client, self.workload.fetch_jwt_svid):
                with self.subTest(error=error, source=source):
                    source.side_effect = error(SUBJECT)
                    with self.assertRaises(TokenExchangeError) as ctx:
                        SpiffeIdentity()("aud")
                    source.side_effect = None
                    self.assertIn(error.__name__, str(ctx.exception))
                    self.assertNotIn(SUBJECT, str(ctx.exception))
                    self.assertIs(type(ctx.exception), expected)
                    self.assertIsNone(ctx.exception.__cause__)
                    self.assertIsNone(ctx.exception.__context__)
