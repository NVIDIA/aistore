#
# SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

from typing import Callable

from aistore.sdk.types import BucketEntry


# pylint: disable=unused-variable
class ObjectIterator:
    """
    Represents an iterable that will fetch all objects from a bucket, querying as needed with the specified function

    Args:
        list_objects (Callable): Function returning a BucketList from an AIS cluster
    """

    _token: str = ""
    _uuid: str = ""

    def __init__(self, list_objects: Callable):
        self._list_objects = list_objects
        self._fetched: list[BucketEntry] = []

    def __iter__(self):
        return self

    def __next__(self) -> BucketEntry:
        # Iterator is exhausted.
        if len(self._fetched) == 0 and self._token == "" and self._uuid != "":
            raise StopIteration
        # Remote listing filters can leave an empty page with a continuation
        # token, for example when NOT_CACHED excludes every entry in that page.
        # Continue until an entry is available or the listing ends.
        while len(self._fetched) == 0:
            resp = self._list_objects(uuid=self._uuid, token=self._token)
            self._fetched = resp.entries
            # Reverse once so pop() preserves order without shifting entries.
            self._fetched.reverse()
            self._uuid = resp.uuid
            self._token = resp.continuation_token
            # Empty page and no token mean no more objects left.
            if len(self._fetched) == 0 and self._token == "":
                raise StopIteration
        return self._fetched.pop()
