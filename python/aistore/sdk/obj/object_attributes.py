#
# SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

from dataclasses import dataclass
from typing import Dict, List, Optional

from requests import Response
from requests.structures import CaseInsensitiveDict
from urllib3 import HTTPHeaderDict

from aistore.sdk.const import (
    AIS_ACCESS_TIME,
    AIS_CHECKSUM_TYPE,
    AIS_CHECKSUM_VALUE,
    AIS_CHUNKS_COUNT,
    AIS_CHUNKS_MAX_CHUNK_SIZE,
    AIS_CUSTOM_MD,
    AIS_EC_DATA,
    AIS_EC_GENERATION,
    AIS_EC_PARITY,
    AIS_EC_REPLICATED,
    AIS_LOCATION,
    AIS_MIRROR_COPIES,
    AIS_MIRROR_PATHS,
    AIS_PRESENT,
    AIS_VERSION,
    HEADER_CONTENT_LENGTH,
    HEADER_ETAG,
    HEADER_LAST_MODIFIED,
)


def get_object_headers(response: Response) -> CaseInsensitiveDict:
    """Return a copy of the response headers with separate custom metadata fields."""
    headers = CaseInsensitiveDict(response.headers)
    raw = getattr(getattr(response, "raw", None), "headers", None)
    if isinstance(raw, HTTPHeaderDict) and AIS_CUSTOM_MD in raw:
        if headers.get(AIS_CUSTOM_MD) == raw[AIS_CUSTOM_MD]:
            headers[AIS_CUSTOM_MD] = raw.getlist(AIS_CUSTOM_MD)
    return headers


@dataclass
class ECInfo:
    """Erasure-coding metadata for an object."""

    generation: int = 0
    data_slices: int = 0
    parity_slices: int = 0
    is_ec_copy: bool = False


@dataclass
class ChunksInfo:
    """Chunk metadata for an object."""

    chunk_count: int = 0
    max_chunk_size: int = 0


# pylint: disable=too-few-public-methods
class ObjectAttributes:
    """Information about an object returned by AIS.

    This includes values such as size, checksum, version, presence, and storage
    location. The `Object` stores the object's name, bucket, and provider.
    """

    def __init__(self, response_headers: CaseInsensitiveDict):
        self._response_headers = response_headers

    def _parse_int_header(self, name: str) -> int:
        try:
            return int(self._response_headers.get(name, 0))
        except (TypeError, ValueError):
            return 0

    @property
    def size(self) -> int:
        """Size of the object content."""
        return self._parse_int_header(HEADER_CONTENT_LENGTH)

    @property
    def checksum_type(self) -> str:
        """Checksum type, such as xxhash or md5."""
        return self._response_headers.get(AIS_CHECKSUM_TYPE, "")

    @property
    def checksum_value(self) -> str:
        """Checksum value."""
        return self._response_headers.get(AIS_CHECKSUM_VALUE, "")

    @property
    def access_time(self) -> str:
        """Object access time."""
        return self._response_headers.get(AIS_ACCESS_TIME, "")

    @property
    def obj_version(self) -> str:
        """Object version."""
        return self._response_headers.get(AIS_VERSION, "")

    @property
    def custom_metadata(self) -> Dict[str, str]:
        """Custom object metadata."""
        entries = self._response_headers.get(AIS_CUSTOM_MD) or []
        if isinstance(entries, str):
            # Hooks and older serialized attributes can supply a combined header.
            entries = [entry.strip() for entry in entries.split(",")]
        metadata = {}
        for entry in entries:
            key, separator, value = entry.partition("=")
            if separator:
                metadata[key] = value
        return metadata

    @property
    def present(self) -> bool:
        """Whether the object is present in the cluster."""
        return self._response_headers.get(AIS_PRESENT, "") == "true"

    @property
    def location(self) -> str:
        """Location of the object on its target."""
        return self._response_headers.get(AIS_LOCATION, "")

    @property
    def mirror_paths(self) -> List[str]:
        """Filesystem paths containing mirrored copies of the object."""
        value = self._response_headers.get(AIS_MIRROR_PATHS, "").strip("[]")
        return value.split(",") if value else []

    @property
    def mirror_copies(self) -> int:
        """Number of mirrored copies of the object."""
        return self._parse_int_header(AIS_MIRROR_COPIES)

    @property
    def ec(self) -> Optional[ECInfo]:
        """Erasure-coding metadata, or None when unavailable."""
        headers = (
            AIS_EC_GENERATION,
            AIS_EC_DATA,
            AIS_EC_PARITY,
            AIS_EC_REPLICATED,
        )
        if not any(self._response_headers.get(header, "") for header in headers):
            return None
        return ECInfo(
            generation=self._parse_int_header(AIS_EC_GENERATION),
            data_slices=self._parse_int_header(AIS_EC_DATA),
            parity_slices=self._parse_int_header(AIS_EC_PARITY),
            is_ec_copy=self._response_headers.get(AIS_EC_REPLICATED, "") == "true",
        )

    @property
    def last_modified(self) -> str:
        """Last modification time in RFC 1123 format."""
        return self._response_headers.get(HEADER_LAST_MODIFIED, "")

    @property
    def etag(self) -> str:
        """Entity tag with surrounding quotes removed."""
        return self._response_headers.get(HEADER_ETAG, "").strip('"')

    @property
    def chunks(self) -> Optional[ChunksInfo]:
        """Chunk metadata, or None for a monolithic object."""
        count = self._response_headers.get(AIS_CHUNKS_COUNT, "")
        max_size = self._response_headers.get(AIS_CHUNKS_MAX_CHUNK_SIZE, "")
        if not count and not max_size:
            return None
        return ChunksInfo(
            chunk_count=self._parse_int_header(AIS_CHUNKS_COUNT),
            max_chunk_size=self._parse_int_header(AIS_CHUNKS_MAX_CHUNK_SIZE),
        )
