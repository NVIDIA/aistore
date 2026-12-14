#
# SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
import requests


def _pickle_exception(exc):
    """Restore saved arguments and attributes without rerunning the constructor."""
    return (BaseException.__new__, (type(exc), *exc.args), exc.__dict__)


class ClientClosedError(RuntimeError):
    """Raised when an operation requires a client that has been closed."""


class TokenExchangeError(RuntimeError):
    """Raised when an identity lookup or token exchange fails."""


class TokenExchangeRetryableError(TokenExchangeError):
    """Raised when an identity lookup or token exchange may succeed on retry."""


class APIRequestError(Exception):
    """
    Base class for errors from HTTP servers, e.g. AIS or AuthN.

    Pickling requires the attached request and its body to be pickleable.
    """

    def __init__(
        self,
        status_code: int,
        message: str,
        req_url: str,
        req: requests.PreparedRequest,
    ):
        self.status_code = status_code
        self.message = message
        self.req_url = req_url
        self.req = req
        super().__init__(f"STATUS:{status_code}, MESSAGE:{message}, REQ_URL:{req_url}")

    def __reduce__(self):
        return _pickle_exception(self)


class AISError(APIRequestError):
    """
    Raised when an error is encountered from a query to the AIS cluster
    """


class AISRetryableError(AISError):
    """
    Exception raised for AIStore related errors that may resolve by retrying.
    """


# pylint: disable=unused-variable
class InvalidBckProvider(Exception):
    """
    Raised when the bucket provider is invalid for the requested operation
    """

    def __init__(self, provider):
        super().__init__(f"Invalid bucket provider: '{provider}'")

    def __reduce__(self):
        return _pickle_exception(self)


# pylint: disable=unused-variable
class ErrRemoteBckNotFound(AISError):
    """
    Raised when a remote bucket its required and missing for the requested operation
    """


# pylint: disable=unused-variable
class ErrBckNotFound(AISError):
    """
    Raised when a bucket is expected and not found
    """


# pylint: disable=unused-variable
class ErrObjNotFound(AISRetryableError):
    """
    Raised when an object is expected and not found
    """


# pylint: disable=unused-variable
class ErrBckAlreadyExists(AISError):
    """
    Raised when a bucket is created but already exists in AIS
    """


# pylint: disable=unused-variable
class ErrETLAlreadyExists(AISError):
    """
    Raised when an ETL is created but already exists in AIS
    """


class ErrGETConflict(AISRetryableError):
    """
    Raised when AIS cannot obtain a write lock because another process is currently writing this object to local storage
    """


# pylint: disable=unused-variable
class ErrETLNotFound(AISError):
    """
    Raised when an ETL is expected but not found
    """


# pylint: disable=unused-variable
class Timeout(Exception):
    """
    Raised when an operation takes too long to complete
    """

    def __init__(self, action, message=""):
        super().__init__(f"Timed out while waiting for {action}. {message}")

    def __reduce__(self):
        return _pickle_exception(self)


# pylint: disable=unused-variable
class InvalidObjectRangeIndex(Exception):
    """
    Raised when incorrect range parameters are passed when creating an ObjectRange
    """

    def __init__(self, message):
        super().__init__(f"Invalid argument provided for object range index: {message}")

    def __reduce__(self):
        return _pickle_exception(self)


class JobInfoNotFound(Exception):
    """
    Raised when information on a job's status could not be found on the AIS cluster
    """

    def __init__(self, message):
        super().__init__(f"Job information not found on the cluster: {message}")

    def __reduce__(self):
        return _pickle_exception(self)


class UnexpectedHTTPStatusCode(Exception):
    """
    Raised when the status code from a response is not what's expected.
    """

    def __init__(self, expected_status_codes, received_status_code):
        expected_codes = ", ".join(str(code) for code in expected_status_codes)
        super().__init__(
            (
                f"Unexpected status code received. "
                f"Expected one of the following: {expected_codes}, "
                f"but received: {received_status_code}"
            )
        )

    def __reduce__(self):
        return _pickle_exception(self)


class InvalidURLException(Exception):
    """
    Raised when the URL is invalid or any part of it is missing.
    """

    def __init__(self, url):
        super().__init__(
            f"Invalid URL: '{url}'. Ensure it follows the format 'provider://bucket/object'."
        )

    def __reduce__(self):
        return _pickle_exception(self)


class NoTargetError(Exception):
    """
    Raised when attempting to select a target for an object, but none were found in cluster map
    """

    def __init__(self, total_nodes: int):
        super().__init__(
            f"No available targets in the cluster map. Total nodes: {total_nodes}"
        )

    def __reduce__(self):
        return _pickle_exception(self)


class InvalidPipelineError(ValueError):
    """
    Raised when an ETL pipeline header is malformed or invalid.
    """


class ETLDirectPutTransientError(Exception):
    """
    Raised when a direct-put from an ETL pod fails with a transient network error
    that is safe to retry (connection lost before a response was received).

    AIS-side retry contract: when the ETL bails *without* trying locally —
    i.e., the source body is one-shot (the streaming no-FQN PUT path) —
    `bail_without_local_retry` is set to `True` and the webserver responds
    with HTTP 503 and the `Ais-Etl-Retry-Reason: direct-put-transient`
    header. AIS treats that pair as a soft error and retries the whole PUT
    against the replayable LOM-backed source. When `bail_without_local_retry`
    is `False` (the ETL exhausted its own retry budget), the webserver
    continues to respond with HTTP 502 — adding more retries on top would
    just be amplification.
    """

    def __init__(
        self, url: str, cause: Exception, bail_without_local_retry: bool = False
    ):
        self.url = url
        self.cause = cause
        self.bail_without_local_retry = bail_without_local_retry
        super().__init__(
            f"direct_put to {url!r} failed with transient error: {type(cause).__name__}({cause})"
        )

    def __reduce__(self):
        return _pickle_exception(self)
