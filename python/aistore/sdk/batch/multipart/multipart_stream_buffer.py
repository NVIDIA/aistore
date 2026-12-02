#
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

from typing import Iterator, Optional

from aistore.sdk.batch.multipart.sliding_window_buffer import SlidingWindowBuffer
from aistore.sdk.const import (
    WHITESPACE_CHARS,
    UNIX_LINE_END,
    WIN_LINE_END,
)

BOUNDARY_MARGIN = 8


class MultipartStreamBuffer:
    """
    Manages reading content from an iterator and buffering it efficiently.

    This class handles the low-level details of reading from content iterators
    and managing the sliding window buffer. It provides an abstraction layer
    that prevents higher-level classes from directly manipulating the buffer.

    Args:
        content_iter (Iterator[bytes]): Iterator yielding chunks of content data
        boundary (bytes): The multipart boundary marker to detect
        max_buffer_size (int): Maximum size of the internal sliding window buffer
    """

    def __init__(
        self,
        content_iter: Iterator[bytes],
        boundary: bytes,
        max_buffer_size: int,
    ):
        self._content_iter = content_iter
        self._exhausted = False
        self._boundary = boundary
        self._max_buffer_size = max_buffer_size
        self._boundary_safety_margin = len(self._boundary) + BOUNDARY_MARGIN
        self._whitespace_bytes = bytes(WHITESPACE_CHARS) + WIN_LINE_END + UNIX_LINE_END

        # Use _boundary_safety_margin (not just len(boundary)) so the sliding
        # window's overlap = 2 * safety_margin. This prevents sliding from
        # discarding boundary or early-header bytes when the buffer is smaller
        # than 2 * safety_margin (e.g. right after the boundary is consumed and
        # before _extract_headers issues its first no-slide read).
        self._buffer = SlidingWindowBuffer(
            self._max_buffer_size, self._boundary_safety_margin
        )

    @property
    def boundary(self) -> bytes:
        """
        Get the boundary pattern.

        Returns:
            bytes: The boundary pattern
        """
        return self._boundary

    def _fill_buffer_safely(self, min_size: int = 0) -> bool:
        """
        Fill buffer ensuring we have at least min_size bytes available,
        with boundary safety margin.

        This method ensures we always have enough data in the buffer to avoid
        boundary splits when consuming data.

        Args:
            min_size (int): Minimum buffer size required

        Returns:
            bool: True if sufficient data available, False if stream exhausted
        """
        # Calculate required buffer size using boundary safety margin
        required_size = max(min_size, self._boundary_safety_margin)

        while self.get_buffer_size() < required_size and not self._exhausted:
            if not self._read_next_chunk():
                break

        return self.get_buffer_size() >= min_size

    def _read_next_chunk(self) -> bool:
        """
        Read one chunk from content iterator into buffer.

        Returns:
            bool: True if chunk read successfully, False if iterator exhausted
        """
        if self._exhausted:
            return False

        try:
            chunk = next(self._content_iter)
            # whether buffer slides is not relevant here
            self._buffer.append(chunk)
            return True
        except StopIteration:
            self._exhausted = True
            return False

    def get_buffer_size(self) -> int:
        """
        Get current buffer size for safe content calculations.

        Returns:
            int: Current size of buffer
        """
        return len(self._buffer)

    def ensure_data_available(self, min_bytes: int = 0) -> bool:
        """
        Ensure at least min_bytes are available in buffer.

        Args:
            min_bytes (int): Minimum buffer size required. Defaults to 0

        Returns:
            bool: True if sufficient buffer available, False if stream exhausted
        """
        return self._fill_buffer_safely(min_bytes)

    def read_chunk(self) -> Optional[bytes]:
        """
        Pop the next non-empty chunk from the stream without appending it to the buffer.

        Skips empty chunks — some servers emit b"" as valid iterator values;
        only StopIteration signals true stream exhaustion.

        Returns:
            bytes: The next non-empty chunk, or None if the stream is exhausted
        """
        if self._exhausted:
            return None
        while True:
            try:
                chunk = next(self._content_iter)
                if not chunk:
                    continue
                return chunk
            except StopIteration:
                self._exhausted = True
                return None

    def append_chunk(self, chunk: bytes, no_slide: bool = False) -> None:
        """
        Append a chunk to the buffer.

        Args:
            chunk (bytes): Data to append.
            no_slide (bool): If True, the sliding window is never activated and all
                previously buffered bytes are preserved. Use during header extraction
                where losing buffered bytes would silently corrupt the returned header.
                Defaults to False.
        """
        if no_slide:
            self._buffer.append_no_slide(chunk)
        else:
            self._buffer.append(chunk)

    def force_read_chunk(self) -> int:
        """
        Read one chunk and append it to the buffer regardless of current buffer size.
        Used during preamble/boundary scanning where sliding is safe.

        Returns:
            int: Positive chunk size on success, 0 if the stream is exhausted
        """
        chunk = self.read_chunk()
        if chunk is None:
            return 0
        self.append_chunk(chunk)
        return len(chunk)

    def has_data(self) -> bool:
        """
        Check if buffer has any data or can get more.

        Returns:
            bool: True if data is available or can be obtained
        """
        return self.get_buffer_size() > 0 or not self._exhausted

    def is_exhausted(self) -> bool:
        """
        Check if both stream and buffer are exhausted.

        Returns:
            bool: True if no more data can be obtained
        """
        return self._exhausted and self.get_buffer_size() == 0

    def find_pattern(self, pattern: bytes, start: int = 0) -> int:
        """
        Find pattern in current buffer data.

        Args:
            pattern (bytes): Pattern to search for
            start (int): Starting offset for search. Defaults to 0.

        Returns:
            int: Position of pattern relative to buffer start, -1 if not found
        """
        return self._buffer.find_relative(pattern, start)

    def get_data_slice(self, start: int = 0, end: Optional[int] = None) -> bytes:
        """
        Get a copy of data slice from buffer.

        Args:
            start (int): Starting position. Defaults to 0.
            end (Optional[int]): Ending position, None for end of buffer.

        Returns:
            bytes: Copy of requested data range
        """
        return self._buffer.get_data_bytes(start, end)

    def consume_data(self, length: int) -> bytes:
        """
        Consume and return data from buffer, ensuring boundary safety.

        This method ensures that after consumption, we maintain enough
        buffer data to avoid boundary splits.

        Args:
            length (int): Number of bytes to consume

        Returns:
            bytes: Consumed data
        """
        # Consume the requested data
        consumed = self._buffer.consume(length)

        # Ensure we maintain boundary safety margin after consumption
        if self._boundary and not self._exhausted:
            self._fill_buffer_safely()

        return consumed

    def skip_whitespace(self) -> int:
        """
        Skip leading whitespace in buffer.

        Returns:
            int: Number of whitespace bytes that were skipped
        """
        return self._buffer.skip_leading_whitespace()

    def consume_before_pattern(
        self, pos: int, pattern: bytes, clean_endings: bool = True
    ) -> bytes:
        """
        Consume content before a pattern at a known position and return it.

        Args:
            pos (int): Known position of the pattern in the buffer
            pattern (bytes): Pattern to search for in the buffer (for length calculation)
            clean_endings (bool): Whether to strip whitespace and line endings
                from consumed content. Defaults to True.

        Returns:
            bytes: Content found before the pattern, with optional cleaning applied.
                Returns empty bytes if position is invalid.
        """
        if pos == -1:
            return b""

        content = self._buffer.get_data_bytes(0, pos)
        if clean_endings:
            content = content.rstrip(self._whitespace_bytes)

        # Consume content + pattern
        self._buffer.discard(pos + len(pattern))

        # Maintain boundary safety margin after consumption
        if self._boundary and not self._exhausted:
            self._fill_buffer_safely()

        return content

    def read_until_boundary(self, clean_endings: bool = True) -> Iterator[bytes]:
        """
        Read and consume all data until the next boundary is found.

        Args:
            clean_endings (bool): Whether to strip whitespace and line endings
                from consumed content. Defaults to True.

        Yields:
            bytes: All content before the boundary, with optional cleaning applied.

        Raises:
            ValueError: If no boundary has been set for this reader
        """
        if self._boundary is None:
            raise ValueError("No boundary set for this content reader")

        boundary_found = False
        while not self._exhausted:
            if not self._fill_buffer_safely():
                break

            boundary_pos = self.find_boundary_position()

            if boundary_pos != -1:
                # Found boundary so yield content before it and finish
                boundary_found = True

                # consume_before_pattern always consumes the boundary itself, even
                # when boundary_pos == 0 (empty body), so the next part's headers
                # are available from the front of the buffer on the next call
                content = self.consume_before_pattern(
                    boundary_pos, self._boundary, clean_endings=clean_endings
                )
                if content:
                    yield content
                break

            # No boundary found so yield safe portion and continue
            safe_size = self.get_safe_content_size()
            if safe_size > 0:
                content = self.consume_data(safe_size)
                if content:
                    yield content
            else:
                if not self._read_next_chunk():
                    break

        remaining = self._flush_remaining_body(boundary_found, clean_endings)
        if remaining:
            yield remaining

    def _flush_remaining_body(
        self, boundary_found: bool, clean_endings: bool
    ) -> Optional[bytes]:
        """
        Return any buffered bytes that are legitimate body content after the main
        read loop exits, or None if nothing should be yielded.

        When the boundary was already found and consumed in the loop, whatever
        lingers in the buffer (e.g. "--" from "--boundary--") is epilogue and
        must be discarded silently. When the loop exited due to stream exhaustion
        without finding a boundary, the buffer may hold trailing body bytes or a
        "body--boundary--epilogue" sequence (if _exhausted was set by a refill
        inside consume_data before the loop even ran); in the latter case only
        the bytes before the boundary are returned.

        Args:
            boundary_found (bool): Whether the read loop found and consumed a boundary
            clean_endings (bool): Whether to strip whitespace and line endings
                from remaining content

        Returns:
            Optional[bytes]: Remaining body bytes to yield, or None if nothing
                should be yielded (stream not exhausted, no data, boundary already
                found, or no content before boundary)
        """
        if not self._exhausted or self.get_buffer_size() == 0:
            return None
        if boundary_found:
            # Leave the buffer untouched since the remaining bytes may be the next
            # part's headers/body. Epilogue bytes  that follow the closing boundary
            # are filtered upstream because get_next_part() discards any headers
            # starting with "--"
            return None
        remaining = self.get_data_slice()
        if self._boundary:
            bpos = remaining.find(self._boundary)
            if bpos != -1:
                remaining = remaining[:bpos]
        if clean_endings:
            remaining = remaining.rstrip(self._whitespace_bytes)
        self._buffer.discard(self.get_buffer_size())
        return remaining if remaining else None

    def find_boundary_position(self) -> int:
        """
        Find boundary position in current buffer.

        Returns:
            int: Position of boundary within buffer, -1 if not found or no boundary set

        Raises:
            ValueError: If no boundary has been set for this reader
        """
        if self._boundary is None:
            raise ValueError("No boundary set for this content reader")
        return self.find_pattern(self._boundary)

    def get_safe_content_size(self) -> int:
        """
        Get size of content that can be safely consumed without risking boundary split.

        This ensures we don't consume data that might contain a partial boundary
        that spans across buffer chunks.

        Returns:
            int: Size of content consumable without a boundary split.
                 Returns full buffer size if no boundary is set.
        """
        if self._boundary is None:
            return self.get_buffer_size()
        return max(0, self.get_buffer_size() - len(self._boundary) - 8)

    def get_boundary_size(self) -> int:
        """
        Get the size of the boundary pattern.

        Returns:
            int: Size of boundary in bytes, 0 if no boundary set
        """
        return len(self._boundary) if self._boundary is not None else 0

    def has_boundary(self) -> bool:
        """
        Check if a boundary has been configured for this reader.

        Returns:
            bool: True if boundary is set, False otherwise
        """
        return self._boundary is not None
