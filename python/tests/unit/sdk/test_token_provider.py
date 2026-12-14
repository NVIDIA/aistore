#
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
# pylint: disable=missing-function-docstring,missing-class-docstring,protected-access,too-many-public-methods
from dataclasses import dataclass
import pickle
import unittest
from unittest.mock import patch

from aistore.sdk.errors import TokenExchangeError, TokenExchangeRetryableError
from aistore.sdk.token import provider as provider_module
from aistore.sdk.token.config import TokenExchangeConfig
from aistore.sdk.token.provider import (
    AccessToken,
    MIN_TOKEN_AGE,
    REJECTED_BACKOFF,
    TRANSIENT_BACKOFF,
    TokenProvider,
)

ISSUED, REFRESH, EXPIRES = 1000.0, 1085.0, 1090.0
WALL = 1_000_000.0


@dataclass(frozen=True)
class _Identity:
    subject: str = "subject"

    def __call__(self, audience):
        return f"{self.subject}:{audience}"


def _token(value, issued=ISSUED, refresh=REFRESH, expires=EXPIRES):
    return AccessToken(value, issued, refresh, expires)


class TestTokenProvider(unittest.TestCase):
    def setUp(self):
        self.now = ISSUED
        self.calls = 0
        self.results = []
        self.config = TokenExchangeConfig(
            "https://tokens.example/x", _Identity(), "aud", timeout=1
        )
        patches = [
            patch.object(provider_module, "monotonic", lambda: self.now),
            patch.object(provider_module, "exchange", self._exchange),
            patch.object(provider_module, "time", lambda: WALL),
        ]
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        self.provider = TokenProvider(self.config)

    def _exchange(self, config):
        self.assertIs(self.config, config)
        self.calls += 1
        result = self.results.pop(0)
        if callable(result):
            result = result()
        if isinstance(result, Exception):
            raise result
        if isinstance(result, AccessToken):
            return result.token, WALL + 100
        return result

    def _seed(self, token=None):
        self.provider._token = token or _token("old")

    def test_get_exchanges_only_when_needed(self):
        for state, now, expected_calls in (
            (None, ISSUED, 1),
            (_token("old"), REFRESH - 1, 0),
            (_token("old"), REFRESH, 1),
            (_token("old"), EXPIRES, 1),
        ):
            with self.subTest(state=state, now=now):
                self.provider = TokenProvider(self.config)
                self.provider._token = state
                self.now, self.calls = now, 0
                self.results = [_token("new")]
                current = state.token if state and now < state.expires_at else None
                self.assertEqual(current, self.provider.current_token)
                expected = "new" if expected_calls else "old"
                for _ in range(3):
                    self.assertEqual(expected, self.provider.get())
                self.assertEqual(expected, self.provider.current_token)
                self.assertEqual(expected_calls, self.calls)

    def test_failed_refresh_serves_valid_token_and_backs_off(self):
        for error_type, duration, delay in (
            (TokenExchangeRetryableError, 0, TRANSIENT_BACKOFF),
            (TokenExchangeError, 0, REJECTED_BACKOFF),
            (TokenExchangeRetryableError, 3, 3),
        ):
            with self.subTest(error_type=error_type, duration=duration):
                self._seed(_token("old", expires=EXPIRES + 20))
                self.now, self.calls = REFRESH, 0

                def failure(duration=duration, error_type=error_type):
                    self.now += duration
                    return error_type("down")

                self.results = [failure, _token("new")]
                with self.assertLogs(provider_module.logger, "WARNING"):
                    self.assertEqual("old", self.provider.get())
                self.now += delay - 0.1
                self.assertEqual("old", self.provider.get())
                self.assertEqual(1, self.calls)
                self.now += 0.1
                self.assertEqual("new", self.provider.get())
                self.assertEqual(2, self.calls)

    def test_refresh_backoff_is_capped_at_expiry(self):
        self._seed()
        self.now = EXPIRES - 1
        self.results = [TokenExchangeError("denied")]
        with self.assertLogs(provider_module.logger, "WARNING"):
            self.assertEqual("old", self.provider.get())
        self.now = EXPIRES
        self.results = [_token("new")]
        self.assertEqual("new", self.provider.get())
        self.assertEqual(2, self.calls)

    def test_token_expiring_during_failed_refresh_is_not_returned(self):
        self._seed()
        self.now = REFRESH

        def slow_failure():
            self.now = EXPIRES
            return TokenExchangeRetryableError("down")

        self.results = [slow_failure]
        with self.assertRaises(TokenExchangeRetryableError):
            self.provider.get()
        self.assertIsNone(self.provider.current_token)

    def test_failures_without_valid_token_are_not_cached(self):
        for error_type in (TokenExchangeError, TokenExchangeRetryableError):
            for expired in (False, True):
                with self.subTest(error_type=error_type, expired=expired):
                    self.provider = TokenProvider(self.config)
                    if expired:
                        self._seed(
                            _token("expired", refresh=self.now - 1, expires=self.now)
                        )
                    self.results = [
                        error_type("down"),
                        error_type("down"),
                        _token("new"),
                    ]
                    before = self.calls
                    for _ in range(2):
                        with self.assertRaises(error_type):
                            self.provider.get()
                        self.assertEqual(0.0, self.provider._retry_at)
                    self.assertEqual("new", self.provider.get())
                    self.assertEqual(before + 3, self.calls)

    def test_deadlines_use_receipt_time_and_proportional_margin(self):
        for duration, lifetime, deadlines in (
            (6, 4, (1006.0, 1009.4, 1009.6)),
            (0, 20, (1000.0, 1017.0, 1018.0)),
        ):
            with self.subTest(duration=duration, lifetime=lifetime):
                self.provider = TokenProvider(self.config)
                self.now = ISSUED

                def reply(duration=duration, lifetime=lifetime):
                    self.now += duration
                    return "new", WALL + lifetime

                self.results = [reply]
                self.assertEqual("new", self.provider.get())
                token = self.provider._token
                self.assertEqual(
                    deadlines, (token.issued_at, token.refresh_at, token.expires_at)
                )
                self.assertFalse(self.provider.invalidate("new"))

    def test_expired_reply_is_rejected_without_caching_failure(self):
        self.results = [("expired", WALL), _token("new")]
        with self.assertRaisesRegex(TokenExchangeError, "expired"):
            self.provider.get()
        self.assertEqual("new", self.provider.get())

    def test_invalidate_respects_token_age_and_value(self):
        for value, age, retry, current in (
            ("old", MIN_TOKEN_AGE, True, None),
            ("newer", 60, True, "newer"),
            ("old", MIN_TOKEN_AGE - 0.1, False, "old"),
        ):
            with self.subTest(value=value, age=age):
                self._seed(_token(value))
                self.now = ISSUED + age
                self.assertEqual(retry, self.provider.invalidate("old"))
                self.assertEqual(current, self.provider.current_token)
                if current is None:
                    self.results = [_token("new")]
                    self.assertEqual("new", self.provider.get())

    def test_invalidate_clears_active_backoff(self):
        self._seed()
        self.now = REFRESH
        self.results = [TokenExchangeRetryableError("down"), _token("new")]
        with self.assertLogs(provider_module.logger, "WARNING"):
            self.assertEqual("old", self.provider.get())
        self.assertGreater(self.provider._retry_at, self.now)
        self.assertTrue(self.provider.invalidate("old"))
        self.assertEqual(0.0, self.provider._retry_at)
        self.assertEqual("new", self.provider.get())
        self.assertEqual(2, self.calls)

    def test_pickle_keeps_configuration_and_drops_the_token(self):
        self._seed()
        data = pickle.dumps(self.provider)
        with patch.object(TokenProvider, "__init__", side_effect=AssertionError):
            copy = pickle.loads(data)
        self.assertEqual(self.config, copy._config)
        self.assertIsNone(copy.current_token)
        self.assertEqual(0.0, copy._retry_at)
        self.assertNotIn(b"old", data)


if __name__ == "__main__":
    unittest.main()
