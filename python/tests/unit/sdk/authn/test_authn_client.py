#
# SPDX-FileCopyrightText: Copyright (c) 2024-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

import unittest
from unittest.mock import patch, Mock

from urllib3 import Retry

from aistore.sdk.authn import AuthNClient
from aistore.sdk.authn.types import TokenMsg, LoginMsg

from tests.utils import cases


# pylint: disable=unused-variable, duplicate-code
class TestAuthNClient(unittest.TestCase):
    def setUp(self) -> None:
        self.endpoint = "http://authn-endpoint"
        self.client = AuthNClient(self.endpoint)

    @patch("aistore.sdk.authn.authn_client.SessionManager")
    @patch("aistore.sdk.authn.authn_client.RequestClient")
    @patch("aistore.sdk.authn.authn_client.AuthNResponseHandler")
    def test_init_defaults(self, mock_rh, mock_request_client, mock_sm):
        AuthNClient(self.endpoint)
        mock_request_client.assert_called_with(
            endpoint=self.endpoint,
            session_manager=mock_sm.return_value,
            timeout=None,
            token=None,
            response_handler=mock_rh.return_value,
        )

    @cases(
        (True, None, None, None, "dummy.token"),
        (False, "ca_cert_location", None, None, None),
        (False, None, 30.0, Retry(total=20), None),
        (False, None, (10, 30.0), Retry(total=20), "dummy.token"),
    )
    @patch("aistore.sdk.authn.authn_client.SessionManager")
    @patch("aistore.sdk.authn.authn_client.RequestClient")
    @patch("aistore.sdk.authn.authn_client.AuthNResponseHandler")
    def test_init(self, test_case, mock_rh, mock_request_client, mock_sm):
        skip_verify, ca_cert, timeout, retry, token = test_case
        # print all vars
        print(
            f"skip_verify: {skip_verify}, ca_cert: {ca_cert}, timeout: {timeout}, retry: {retry}, token: {token}"
        )
        AuthNClient(
            self.endpoint,
            skip_verify=skip_verify,
            ca_cert=ca_cert,
            timeout=timeout,
            retry=retry,
            token=token,
        )
        mock_sm.assert_called_with(
            retry=retry,
            skip_verify=skip_verify,
            ca_cert=ca_cert,
        )
        mock_request_client.assert_called_with(
            endpoint=self.endpoint,
            session_manager=mock_sm.return_value,
            timeout=timeout,
            token=token,
            response_handler=mock_rh.return_value,
        )

    @patch("aistore.sdk.request_client.RequestClient.request_deserialize")
    def test_login_success(self, mock_request_deserialize):
        mock_token_msg = Mock(token="mock_token")
        mock_request_deserialize.return_value = mock_token_msg

        username = "testuser"
        password = "testpassword"
        token = self.client.login(username, password)

        self.assertEqual(token, "mock_token")
        mock_request_deserialize.assert_called_once_with(
            "post",
            path=f"users/{username}",
            json=LoginMsg(password=password).as_dict(),
            res_model=TokenMsg,
        )

    @patch("aistore.sdk.request_client.RequestClient.request_deserialize")
    def test_login_empty_password(self, mock_request_deserialize):
        username = "testuser"
        password = " "

        with self.assertRaises(ValueError) as context:
            self.client.login(username, password)

        self.assertEqual(
            str(context.exception), "Password cannot be empty or spaces only"
        )
        mock_request_deserialize.assert_not_called()

    @patch("aistore.sdk.request_client.RequestClient.request_deserialize")
    def test_login_failed_authentication(self, mock_request_deserialize):
        mock_request_deserialize.side_effect = Exception("Authentication failed")

        username = "testuser"
        password = "wrongpassword"

        with self.assertRaises(Exception) as context:
            self.client.login(username, password)

        self.assertEqual(str(context.exception), "Authentication failed")
        mock_request_deserialize.assert_called_once_with(
            "post",
            path=f"users/{username}",
            json=LoginMsg(password=password).as_dict(),
            res_model=TokenMsg,
        )
