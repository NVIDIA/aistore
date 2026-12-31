#
# SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
import re

from typing import Iterator

from aistore.sdk import utils
from aistore.sdk.errors import InvalidObjectRangeIndex
from aistore.sdk.multiobj.object_collection import ObjectCollection


# pylint: disable=too-few-public-methods
class ObjectRange(ObjectCollection):
    """
    Class representing a range of object names

    Args:
        prefix (str): Prefix contained in all names of objects
        min_index (int, optional): Non-negative start. Omit both indices for a prefix selection.
        max_index (int, optional): Inclusive end. Must be at least min_index.
        pad_width (int, optional): Left-pad indices with zeros up to the width provided, e.g. pad_width = 3 will
            transform 1 to 001
        step (int, optional): Positive integer increment between items
        suffix (str, optional): Suffix at the end of all object names

    Raises:
        InvalidObjectRangeIndex: Invalid bounds, padding width or step.
        ValueError: A suffix was supplied without indices.
    """

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def __init__(
        self,
        prefix: str,
        min_index: int = None,
        max_index: int = None,
        pad_width: int = 0,
        step: int = 1,
        suffix: str = "",
    ):
        self._prefix = prefix
        self._step = step
        self._suffix = suffix
        self._validate_indices(min_index, max_index, pad_width, step)
        min_set = min_index is not None
        if self._suffix and not min_set:
            raise ValueError("Suffix cannot be used without indices")
        self._min_index = str(min_index).zfill(pad_width) if min_set else None
        self._max_index = str(max_index).zfill(pad_width) if min_set else None

    @classmethod
    def from_string(cls, range_string: str):
        """
        Construct an ObjectRange instance from a valid range string like 'input-{00..99..1}.txt'

        Args:
            range_string (str): The range string to parse

        Returns:
            ObjectRange: An instance of the ObjectRange class
        """
        pattern = r"(?P<prefix>.*)\{(?P<min_index>\d+)\.\.(?P<max_index>\d+)(?:\.\.(?P<step>\d+))?\}(?P<suffix>.*)?"
        match = re.match(pattern, range_string)
        if not match:
            raise ValueError(f"Invalid range string format: {range_string}")
        parts = match.groupdict()
        min_index = int(parts["min_index"])
        max_index = int(parts["max_index"])
        prefix = parts["prefix"]
        step = int(parts["step"]) if parts["step"] else 1
        suffix = parts["suffix"] if parts["suffix"] else ""
        pad_width = len(parts["min_index"])

        return cls(prefix, min_index, max_index, pad_width, step, suffix)

    @staticmethod
    def _validate_indices(min_index, max_index, pad_width, step):
        """
        Validate the step, inclusive bounds and padding width.

        Raises:
            InvalidObjectRangeIndex: If the indices passed to the range are not valid
        """
        if isinstance(step, bool) or not isinstance(step, int) or step <= 0:
            raise InvalidObjectRangeIndex("Step must be a positive integer")
        if min_index is None and max_index is None:
            return
        if any(
            isinstance(i, bool) or not isinstance(i, int)
            for i in (min_index, max_index)
        ):
            raise InvalidObjectRangeIndex("Provide two integer indices or neither")
        if min_index < 0:
            raise InvalidObjectRangeIndex("Indices must be non-negative")
        if min_index > max_index:
            raise InvalidObjectRangeIndex(
                f"{min_index} must be less than or equal to {max_index}"
            )
        if pad_width != 0 and len(str(min_index)) > pad_width:
            raise InvalidObjectRangeIndex(
                f"Number of digits in min index {min_index} must not be greater than pad width {pad_width}"
            )

    def _indices_set(self) -> bool:
        if all([self._min_index, self._max_index]):
            return True
        return False

    def __str__(self) -> str:
        if self._indices_set():
            return f"{self._prefix}{{{self._min_index}..{self._max_index}..{self._step}}}{self._suffix}"
        return f"{self._prefix}"

    def __iter__(self) -> Iterator[str]:
        if not self._indices_set():
            raise RuntimeError("Cannot iterate over object range with no indices")
        return utils.expand_braces(str(self))

    def get_value(self):
        return {"template": str(self)}
