#
# SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

from typing import Dict, Optional

from requests.structures import CaseInsensitiveDict

from aistore.sdk.const import (
    AIS_BCK_NAME,
    AIS_BCK_PROVIDER,
    AIS_OBJ_NAME,
)
from aistore.sdk.obj.object_attributes import ObjectAttributes


class ObjectProps(ObjectAttributes):
    """
    Object metadata together with the object's name, bucket, and provider.

    `Object.props` and `Object.props_cached` return this type. Other metadata
    fields are defined by `ObjectAttributes`.

    Args:
        response_headers (CaseInsensitiveDict): Response headers containing object attributes.
        custom_metadata (dict, optional): Custom metadata decoded from a bucket listing.
    """

    def __init__(
        self,
        response_headers: CaseInsensitiveDict,
        custom_metadata: Optional[Dict[str, str]] = None,
    ):
        super().__init__(response_headers)
        self._listing_metadata = custom_metadata

    @property
    def custom_metadata(self) -> Dict[str, str]:
        """Custom metadata returned by the listing or object headers."""
        metadata = getattr(self, "_listing_metadata", None)
        if metadata is None:
            return super().custom_metadata
        return metadata.copy()

    @property
    def bucket_name(self):
        """
        Name of object's bucket
        """
        return self._response_headers.get(AIS_BCK_NAME, "")

    @property
    def bucket_provider(self):
        """
        Provider of object's bucket.
        """
        return self._response_headers.get(AIS_BCK_PROVIDER, "")

    @property
    def name(self) -> str:
        """
        Name of the object.
        """
        return self._response_headers.get(AIS_OBJ_NAME, "")
