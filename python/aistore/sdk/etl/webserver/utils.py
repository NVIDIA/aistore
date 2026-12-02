#
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

import base64
from typing import Type, Tuple
from urllib.parse import quote, urlparse, urlunparse, parse_qsl, urlencode

import cloudpickle
import requests
from aistore.sdk.etl.webserver.base_etl_server import ETLServer
from aistore.sdk.const import UTF_ENCODING, QPARAM_ETL_ARGS
from aistore.sdk.errors import InvalidPipelineError


class _ResponseRawReader:
    """Wrap a requests.Response so close() releases the connection to the pool.

    resp.raw.close() closes the socket but skips resp.close()'s release_conn()
    call, which returns the socket to the keep-alive pool. Under early-close
    (mid-stream errors, client disconnects), that leaks connections.
    All reads are delegated to resp.raw; everything else falls through to resp.raw.
    """

    def __init__(self, response: requests.Response):
        self._response = response
        self._raw = response.raw

    def read(self, *args, **kwargs):
        """Read bytes from the underlying raw response stream."""
        return self._raw.read(*args, **kwargs)

    def close(self):
        """Close the response so requests releases the connection to the pool."""
        self._response.close()

    def __getattr__(self, name):
        return getattr(self._raw, name)


def serialize_class(cls: Type[ETLServer], encoding: str = UTF_ENCODING) -> str:
    """
    Pickle and base64-encode a user-provided ETLServer subclass for transmission.

    Args:
        cls: A subclass of ETLServer to serialize.
        encoding: The string encoding for the Base64 payload.

    Returns:
        A Base64 string containing the pickled class.

    Raises:
        TypeError: If `cls` is not a subclass of ETLServer.
    """
    if not isinstance(cls, type) or not issubclass(cls, ETLServer):
        raise TypeError(f"{cls!r} is not a subclass of ETLServer")
    pickled = cloudpickle.dumps(cls)
    return base64.b64encode(pickled).decode(encoding)


def compose_etl_direct_put_url(
    direct_put_url: str, host_target: str, obj_path: str, etl_args: str = ""
) -> str:
    """
    Compose the final direct PUT URL by combining components from multiple URLs.

    Scenarios:
    1) Pipeline stage: direct_put_url has no path → append object path.
    2) Offline transform: direct_put_url has a path → prepend host_target path
       (e.g. "/v1/etl/_object/<etl-name>/<etl-secret>/") to validate request.

    Args:
        direct_put_url (str): Destination node's direct PUT URL, possibly with path/query.
        host_target (str): Base AIS target URL used for scheme and base path.
        obj_path (str): Decoded path of the object to PUT.
        etl_args (str): Per-request transform arguments to forward to the next
            pipeline stage (the receiving ETL server reads them from the incoming
            query). Empty string forwards nothing.
    Returns:
        str: Complete direct PUT URL targeting the correct AIS node.
    """
    direct = urlparse(direct_put_url)
    host = urlparse(host_target)

    if direct.path:
        # Case 2: offline transform → prepend host target's path
        final_path = host.path + direct.path
    else:
        # Case 1: pipeline stage → append object path
        final_path = quote(obj_path, safe="/@")

    # Keep xid/stats query params from the destination, then replace any existing
    # etl_args so downstream stages receive the same per-request args without
    # producing duplicates (mirrors Go's q.Set semantics).
    query = direct.query
    if etl_args:
        query_pairs = [
            (k, v)
            for k, v in parse_qsl(direct.query, keep_blank_values=True)
            if k != QPARAM_ETL_ARGS
        ]
        query_pairs.append((QPARAM_ETL_ARGS, etl_args))
        query = urlencode(query_pairs)

    return urlunparse(
        host._replace(
            netloc=direct.netloc,
            path=final_path,
            query=query,
        )
    )


def parse_etl_pipeline(pipeline_header: str) -> Tuple[str, str]:
    """
    Parse ETL pipeline from header value with validation.

    Args:
        pipeline_header: Comma-separated pipeline URLs

    Returns:
        Tuple of (first_url, remaining_pipeline_header)
        where remaining_pipeline_header is comma-joined remaining URLs
        or empty string if no remaining stages

    Raises:
        InvalidPipelineError: If pipeline header is malformed
    """
    if not pipeline_header or not pipeline_header.strip():
        return "", ""

    # Validate basic format - check for empty entries
    pipeline_header = pipeline_header.strip()
    entries = [entry.strip() for entry in pipeline_header.split(",")]

    for entry in entries:
        if not entry:
            raise InvalidPipelineError("Pipeline header contains empty entry")

    # Find the first comma efficiently (after validation)
    comma_index = pipeline_header.find(",")

    if comma_index == -1:
        # No comma found, only one URL (already validated)
        return pipeline_header.strip(), ""

    # Extract first URL and remaining pipeline
    first_url = pipeline_header[:comma_index].strip()
    remaining_pipeline = pipeline_header[comma_index + 1 :].strip()

    return first_url, remaining_pipeline
