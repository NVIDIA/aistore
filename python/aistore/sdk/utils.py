#
# SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

import logging
import re
from pathlib import Path
from typing import Iterator, Optional, Tuple, Type, TypeVar, Union, Dict, List
from urllib.parse import urlparse, urlsplit, ParseResult, parse_qsl, unquote_to_bytes

import braceexpand
import humanize
import requests
import xxhash

from msgspec import msgpack
from pydantic import BaseModel, TypeAdapter
from requests import PreparedRequest
from urllib3.exceptions import MaxRetryError, ReadTimeoutError

from aistore.sdk.const import (
    CUSTOM_MD_VERSION,
    HEADER_CONTENT_TYPE,
    HEADER_LAST_MODIFIED,
    MSGPACK_CONTENT_TYPE,
    DEFAULT_LOG_FORMAT,
    XX_HASH_SEED,
    QPARAM_PROVIDER,
    URL_PATH_OBJECTS,
    BCK_PROVIDER_SEPARATOR,
)
from aistore.sdk.provider import Provider, provider_aliases

T = TypeVar("T")
MASK = 0xFFFFFFFFFFFFFFFF  # 64-bit mask
# fmt: off
GOLDEN_RATIO = 0x9e3779b97f4a7c15
CONST1 = 0xbf58476d1ce4e5b9
CONST2 = 0x94d049bb133111eb
# fmt: on
ROTATION_BITS = 7

# URL parsing regex components
URL_PROVIDERS = "|".join([p.value for p in Provider] + list(provider_aliases))
MAX_NAME_LEN = 64
BUCKET_CHARS = r"[A-Za-z0-9@#._-]"
# Keep namespace prefixes with the bucket when classifying errors.
_NS_NAME = rf"#{BUCKET_CHARS}{{0,{MAX_NAME_LEN}}}"
NS_PART = rf"(?:@{BUCKET_CHARS}{{0,{MAX_NAME_LEN}}}(?:{_NS_NAME})?|{_NS_NAME})/"


class HttpError(BaseModel):
    """
    Represents an error returned by the API.
    """

    status_code: int
    message: str = ""
    method: str = ""
    url_path: str = ""
    remote_addr: str = ""
    caller: str = ""
    node: str = ""


# In a legacy "note:one two ETag:abc", the space before "ETag:" ends the value "one two".
_LEGACY_BOUNDARY = re.compile(r" (?=[^ :]*:)")
# Keep "Fri, 20 Nov 2026 12:34:56 GMT" together even though "12:34:56" looks like a key.
_HTTP_DATE = re.compile(rb".{25} GMT(?= |\Z)", re.DOTALL)
# In an escaped pair such as ":note:a%2G", "%2G" is invalid because G is not a hex digit.
_INVALID_ESCAPE = re.compile(r"%(?![0-9a-fA-F]{2})")


def _unescape_listing_field(field: str) -> str:
    if "%" not in field:
        return field
    # Join literal and escaped bytes before decoding them as UTF-8.
    raw = unquote_to_bytes(field.encode("utf-8", "surrogateescape"))
    return raw.decode("utf-8", "surrogateescape")


def decode_listing_metadata(custom: str, version: str) -> Dict[str, str]:
    """Decode current and legacy listings as in cmn/objlist_utils.go (S2CustomMD)."""
    metadata = {}
    if not (custom.startswith("[") and custom.endswith("]")):
        return metadata

    rest = custom[1:-1]
    while rest:
        escaped = rest.startswith(":")
        key, sep, tail = rest.removeprefix(":").partition(":")
        if not key or not sep:
            break
        if escaped:
            value, _, rest = tail.partition(" ")
            if _INVALID_ESCAPE.search(key) or _INVALID_ESCAPE.search(value):
                break
            key = _unescape_listing_field(key)
            value = _unescape_listing_field(value)
        else:
            # Go measures the HTTP date in bytes.
            if key == HEADER_LAST_MODIFIED and (
                date := _HTTP_DATE.match(tail.encode("utf-8", "surrogateescape"))
            ):
                value = date[0].decode("utf-8", "surrogateescape")
            else:
                boundary = _LEGACY_BOUNDARY.search(tail)
                value = tail[: boundary.start()] if boundary else tail
            rest = tail[len(value) + 1 :]
        metadata.setdefault(key, value)

    if metadata and version and not metadata.get(CUSTOM_MD_VERSION):
        metadata[CUSTOM_MD_VERSION] = version
    return metadata


_TRUE_VALUES = frozenset(("1", "t", "true", "y", "yes", "on"))


def parse_bool(s: Optional[str]) -> bool:
    """
    Parse a string as a boolean (case-insensitive).

    Returns True for `1`, `t`, `true`, `y`, `yes`, `on`; False for any other
    value (including empty string and None). Mirrors the truthy set accepted
    by Go's `cos.ParseBool`.

    Args:
        s (Optional[str]): String value to parse.

    Returns:
        bool: Parsed boolean value.
    """
    if not s:
        return False
    return s.strip().lower() in _TRUE_VALUES


def probing_frequency(dur: int) -> float:
    """
    Given a timeout, return an interval to wait between retries

    Args:
        dur: Duration of timeout

    Returns:
        Frequency to probe
    """
    freq = min(dur / 8.0, 1.0)
    freq = max(dur / 64.0, freq)
    return max(freq, 0.1)


def read_file_bytes(filepath: str) -> bytes:
    """
    Given a filepath, read the content as bytes
    Args:
        filepath: Existing local filepath

    Returns: Raw bytes
    """
    with open(filepath, "rb") as reader:
        return reader.read()


def _check_path_exists(path: Path) -> None:
    if not path.exists():
        raise ValueError(f"Path: {path} does not exist")


def validate_file(path: Union[str, Path]) -> None:
    """
    Validate that a file exists and is a file
    Args:
        path (str or Path): Path to validate
    Raises:
        ValueError: If path does not exist or is not a file
    """
    if isinstance(path, str):
        path = Path(path)
    _check_path_exists(path)
    if not path.is_file():
        raise ValueError(f"Path: {path} is a directory, not a file")


def validate_directory(path: Union[str, Path]) -> None:
    """
    Validate that a directory exists and is a directory
    Args:
        path (str or Path): Path to validate
    Raises:
        ValueError: If path does not exist or is not a directory
    """
    if isinstance(path, str):
        path = Path(path)
    _check_path_exists(path)
    if not path.is_dir():
        raise ValueError(f"Path: {path} is a file, not a directory")


def get_file_size(file: Path) -> str:
    """
    Get the size of a file and return it in human-readable format
    Args:
        file: File to read

    Returns:
        Size of file as human-readable string

    """
    size = file.stat().st_size
    return humanize.naturalsize(size) if size else "unknown"


def expand_braces(template: str) -> Iterator[str]:
    """
    Given a string template, apply bash-style brace expansion to return a list of strings
    Args:
        template: Valid brace expansion input, e.g. prefix-{0..10..2}-gap-{11..15}-suffix

    Returns:
        Iterator of brace expansion output

    """
    # pylint: disable = fixme
    # TODO Build custom expansion to validate consistent with cmn/cos/template.go TemplateRange
    return braceexpand.braceexpand(template)


def decode_response(
    res_model: Type[T],
    resp: requests.Response,
) -> T:
    """
    Parse response content from the cluster into a Python class,
     decoding with msgpack depending on content type in header

    Args:
        res_model (Type[T]): Resulting type to which the response should be deserialized
        resp (Response): Response from the AIS cluster

    """
    if resp.headers.get(HEADER_CONTENT_TYPE) == MSGPACK_CONTENT_TYPE:
        return msgpack.decode(resp.content, type=res_model)
    return TypeAdapter(res_model).validate_json(resp.text)


def parse_url(url: str) -> Tuple[str, str, str]:
    """
    Parse AIS URLs for bucket and object names.

    Args:
        url (str): Complete URL of the object (e.g., "ais://bucket1/file.txt")

    Returns:
        Tuple[str, str, str]: Provider, bucket name, and object name
    """
    # Not `urlparse`: object names may contain "?" and "#", which it would
    # split off as query and fragment.
    provider, sep, rest = url.partition(BCK_PROVIDER_SEPARATOR)
    if not sep or "/" in provider:
        return "", "", url.lstrip("/")
    bck_name, _, obj_name = rest.partition("/")
    return provider.lower(), bck_name, obj_name.lstrip("/")


def extract_and_parse_url(msg: str) -> Optional[Tuple[str, str, bool]]:
    """
    Extract provider, bucket, and whether an object is present from raw string.

    Args:
        msg (str): Any string that may contain an AIS FQN.

    Returns:
        Optional[Tuple[str, str, bool]]: (prov, bck, has_obj) if a FQN is found, otherwise None.
    """
    pattern = (
        rf"({URL_PROVIDERS})://((?:{NS_PART})?{BUCKET_CHARS}{{1,{MAX_NAME_LEN}}})"
        rf"(?:(/)|(?!{BUCKET_CHARS}))"
    )
    match = re.search(pattern, msg)
    if not match:
        return None

    prov = match.group(1)
    bck = match.group(2)
    has_obj = bool(match.group(3))

    return prov, bck, has_obj


def get_logger(name: str, log_format: str = DEFAULT_LOG_FORMAT):
    """
    Create or retrieve a logger with the specified configuration.

    Args:
        name (str): The name of the logger.
        log_format (str, optional): Logging format.

    Returns:
        logging.Logger: Configured logger instance.
    """
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(log_format))
        logger.addHandler(handler)
    logger.propagate = False
    return logger


# Translated from:
# http://xoshiro.di.unimi.it/xoshiro256starstar.c
# Scrambled Linear Pseudorandom Number Generators
# David Blackman, Sebastiano Vigna
# https://arxiv.org/abs/1805.01407
# http://www.pcg-random.org/posts/a-quick-look-at-xoshiro256.html
def xoshiro256_hash(seed: int) -> int:
    """
    Xoshiro256-inspired hash function with 64-bit overflow behavior.
    """
    z = (seed + GOLDEN_RATIO) & MASK
    z = (z ^ (z >> 30)) * CONST1 & MASK
    z = (z ^ (z >> 27)) * CONST2 & MASK
    z = (z ^ (z >> 31)) + GOLDEN_RATIO & MASK
    z = (z ^ (z >> 30)) * CONST1 & MASK
    z = (z ^ (z >> 27)) * CONST2 & MASK
    z = (z ^ (z >> 31)) * 5 & MASK
    rotated = ((z << ROTATION_BITS) | (z >> (64 - ROTATION_BITS))) & MASK
    return (rotated * 9) & MASK


def get_digest(name: str) -> int:
    """
    Get the xxhash digest of a given string.
    """
    return xxhash.xxh64(name.encode("utf-8"), seed=XX_HASH_SEED).intdigest()


def convert_to_seconds(time_val: Union[str, int]) -> int:
    """
    Converts a time value (e.g., '5s', '10m', '2h', '3d', or 10) to seconds.
    If no unit is provided (e.g., '10' or 10), seconds are assumed.

    Args:
        time_val (Union[str, int]): The time value to convert.

    Returns:
        int: The equivalent time in seconds.

    Raises:
        ValueError: If the format or unit is invalid.
    """
    multipliers = {"s": 1, "m": 60, "h": 3600, "d": 86400}

    if isinstance(time_val, int):
        return time_val

    if not isinstance(time_val, str) or not time_val.strip():
        raise ValueError("Time value must be a non-empty string or integer.")

    time_val = time_val.strip()

    if time_val.isdigit():
        return int(time_val)

    num, unit = time_val[:-1], time_val[-1]

    if unit not in multipliers:
        raise ValueError(f"Unsupported time unit: '{unit}'. Use 's', 'm', 'h', or 'd'.")

    if not num.isdigit():
        raise ValueError(f"Invalid numeric value in time: '{num}'.")

    return int(num) * multipliers[unit]


def is_read_timeout(exc: requests.ConnectionError) -> bool:
    """
    Check if a given ConnectionError was caused by an underlying ReadTimeoutError
    Args:
        exc: Any requests.ConnectionError.

    Returns: If ReadTimeoutError cause the exception.

    """
    if len(exc.args) < 1:
        return False
    inner_exc = exc.args[0]
    # Expect it to be wrapped in urllib's retry
    if not isinstance(inner_exc, MaxRetryError):
        return False
    # urllib3 ReadTimeoutError != requests ReadTimeout
    return isinstance(inner_exc.reason, ReadTimeoutError)


def get_provider_from_request(
    req: Union[requests.Request, requests.PreparedRequest],
) -> Provider:
    """
    Given either a Request or PreparedRequest, return an AIS bucket provider.
    The request property of a `requests.RequestException` can be either of these types,
        so this can be used to find the bucket provider involved in the initial request.

    Args:
        req (Union[requests.Request, requests.PreparedRequest]): Any request or prepared request.

    Returns:
        Parsed AIS bucket Provider Enum.
    """
    if isinstance(req, requests.Request):
        qparams = req.params
    else:
        parsed_url = parse_request_url(req)
        qparams = dict(parse_qsl(parsed_url.query))
    if not qparams:
        raise ValueError("Cannot parse provider from request with no query params")
    return Provider.parse(qparams.get(QPARAM_PROVIDER, ""))


def parse_request_url(
    req: Union[requests.Request, requests.PreparedRequest],
) -> ParseResult:
    """
    Parse a request or prepared request into a type-safe ParseResult guaranteed not to be ParseResultBytes.

    Args:
        req: requests library Request or PreparedRequest

    Returns:
        Resulting urllib.parse.ParseResult from the request URL
    """
    url = req.url
    if not isinstance(url, str):
        raise ValueError(f"Cannot parse request with non-string URL: {url!r}")
    return urlparse(url)


def get_object_url_components(
    req: PreparedRequest, qparams: List[str]
) -> Tuple[str, Dict[str, str]]:
    """
    Extract the bucket+object path and the bucket-identifying qparams
    (provider, and namespace when present) from the failed request's URL.

    Args:
        req (PreparedRequest): Original AIS object request
        qparams (List[str]): List of qparams to preserve

    Returns:
        Tuple of (path, params):
            - path: e.g. `"objects/<bucket>/<encoded-obj>"`
            - params: Provider and namespace query params from original request
    """
    parsed_url = parse_request_url(req)
    marker = f"/{URL_PATH_OBJECTS}/"
    # First "/objects/" in the path is always the AIS API boundary; any
    # later occurrence is part of bucket/object names and must be preserved.
    # Drop /v1/ prefix so the final output looks like "objects/bucket/obj"
    try:
        bck_obj = parsed_url.path.split(marker, 1)[1]
    except IndexError:
        raise ValueError(
            f"Cannot extract object path from request URL: {req.url!r}"
        ) from None
    path = f"{URL_PATH_OBJECTS}/{bck_obj}"

    # Preserve only requested qparams and drop all others (including cluster signing key)
    original_params = dict(parse_qsl(parsed_url.query))
    out_params = {k: v for k in qparams if (v := original_params.get(k))}
    return path, out_params


def is_plain_https_url(value: str) -> bool:
    """Return whether a URL is HTTPS without credentials, query, or fragment."""
    try:
        url = urlsplit(value)
        # Access the port to trigger urllib's deferred validation.
        _ = url.port
    except ValueError:
        return False
    return (
        url.scheme == "https"
        and bool(url.hostname)
        and not any(c.isspace() for c in value)
        and url.username is None
        and url.password is None
        and not url.query
        and not url.fragment
    )
