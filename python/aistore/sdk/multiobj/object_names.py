#
# SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
from typing import List, Iterator, Dict

from aistore.sdk.multiobj.object_collection import ObjectCollection


class ObjectNames(ObjectCollection):
    """
    A collection of object names, provided as a list of strings

    Args:
        names (List[str]): Object names to copy into the selection.

    Raises:
        ValueError: The collection is empty or contains an invalid name.
    """

    def __init__(self, names: List[str]):
        if not isinstance(names, (list, tuple)):
            raise ValueError("Expected a list of object names")
        self._names = list(names)
        if not self._names:
            raise ValueError("Object selection must not be empty")
        if any(not isinstance(name, str) or not name for name in self._names):
            raise ValueError("Expected non-empty object names")

    def __str__(self) -> str:
        return str(self._names)

    def get_value(self) -> Dict[str, any]:
        return {"objnames": self._names}

    def __iter__(self) -> Iterator[str]:
        return iter(self._names)
