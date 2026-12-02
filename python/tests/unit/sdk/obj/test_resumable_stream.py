#
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

import unittest

from requests.exceptions import ChunkedEncodingError

from aistore.sdk.obj.obj_file.errors import (
    ObjectFileReaderMaxResumeError,
    ObjectFileReaderUnexpectedEOF,
)
from aistore.sdk.obj.obj_file.stream import ResumableStream
from tests.utils import cases, scripted_content_provider

DATA = b"0123456789abcdef"


def _make_stream(
    streams,
    *,
    resumable=None,
    ignores_offset=False,
    max_resume=3,
    known_length=True,
):
    """Each stream specifies its end offset, chunk size, and terminal error."""
    provider = scripted_content_provider(
        streams,
        DATA,
        resumable=resumable,
        ignores_offset=ignores_offset,
        known_length=known_length,
    )
    return ResumableStream(provider, max_resume), provider


def _drain(stream):
    return b"".join(bytes(chunk) for chunk in stream)


class TestResumableStreamDelivery(unittest.TestCase):
    """The stream delivers every byte of the object exactly once."""

    def test_uninterrupted_stream_yields_chunks(self):
        stream, _ = _make_stream([(16, 6, None)])

        self.assertEqual([6, 6, 4], [len(chunk) for chunk in stream])

    @cases(False, True)
    def test_broken_stream_delivers_each_byte_once_after_resume(self, ignores_offset):
        """The caller sees each byte once whether or not the target honors the range."""
        stream, provider = _make_stream(
            [(8, 4, ChunkedEncodingError("interrupted")), (16, 4, None)],
            resumable=[True],
            ignores_offset=ignores_offset,
        )

        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 8], provider.offsets)

    def test_replay_spanning_several_restarts_delivers_each_byte_once(self):
        error = ChunkedEncodingError("interrupted")
        stream, provider = _make_stream(
            [(8, 4, error), (4, 2, error), (12, 3, error), (16, 5, None)]
        )

        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 0, 0, 0], provider.offsets)
        self.assertEqual(len(DATA), stream.delivered_position)

    def test_streams_sharing_a_provider_keep_separate_positions(self):
        """Several `as_file()` readers share one provider, so position state cannot live there."""
        stream_a, provider = _make_stream(
            [(8, 4, ChunkedEncodingError("interrupted")), (16, 4, None), (16, 4, None)],
            resumable=[True],
        )

        # Drive A past a resume, so it reads at an offset.
        for _ in range(3):
            next(stream_a)
        self.assertEqual([0, 8], provider.offsets)

        stream_b = ResumableStream(provider, max_resume=3)
        self.assertEqual(DATA[:4], bytes(next(stream_b)))

        self.assertEqual(DATA[12:], _drain(stream_a))

    def test_restart_can_become_resumable_mid_replay(self):
        error = ChunkedEncodingError("interrupted")
        stream, provider = _make_stream(
            [(8, 4, error), (4, 2, error), (16, 3, None)],
            resumable=[False, True],
        )

        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 0, 8], provider.offsets)


class TestResumableStreamShortRead(unittest.TestCase):
    """A stream that ends before the object does must be resumed, not reported as EOF."""

    def test_clean_short_eof_resumes(self):
        stream, provider = _make_stream([(8, 4, None), (16, 3, None)], resumable=[True])

        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 8], provider.offsets)

    def test_clean_short_eof_while_replaying_resumes_again(self):
        """A restarted stream that also ends early must be replaced in turn."""
        stream, provider = _make_stream([(8, 4, None), (4, 2, None), (16, 3, None)])

        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 0, 0], provider.offsets)

    def test_unknown_length_eof_mid_replay_resumes(self):
        """A restarted stream that stops before the replay completes is still short."""
        stream, provider = _make_stream(
            [(8, 4, ChunkedEncodingError("interrupted")), (4, 2, None), (16, 3, None)],
            known_length=False,
        )

        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 0, 0], provider.offsets)


class TestResumableStreamBudget(unittest.TestCase):
    """Resumes are capped, and the cap is restored by a restart."""

    @cases(ChunkedEncodingError("interrupted"), None)
    def test_exhausted_budget_raises(self, error):
        """Both a broken stream and a clean short EOF consume the budget."""
        stream, provider = _make_stream(
            [(8, 4, error), (4, 2, error), (4, 2, error)], max_resume=2
        )

        with self.assertRaises(ObjectFileReaderMaxResumeError):
            _drain(stream)

        # The budget allows two replacement streams after the original.
        self.assertEqual([0, 0, 0], provider.offsets)

    def test_progress_restores_budget(self):
        """Interruptions separated by new data never exhaust the budget."""
        error = ChunkedEncodingError("interrupted")
        stream, provider = _make_stream(
            [(4, 4, error), (8, 4, error), (12, 4, error), (16, 4, None)],
            resumable=[True] * 3,
            max_resume=1,
        )

        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 4, 8, 12], provider.offsets)

    def test_new_bytes_after_replay_restore_budget(self):
        """A chunk that ends a replay and carries new bytes counts as progress."""
        error = ChunkedEncodingError("interrupted")
        stream, provider = _make_stream(
            [(6, 6, error), (8, 4, error), (16, 4, None)], max_resume=1
        )

        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 0, 0], provider.offsets)

    def test_clean_short_eof_reports_unexpected_eof_as_the_cause(self):
        """A stream that ends early without raising still reports why it was resumed."""
        stream, _ = _make_stream([(8, 4, None)], max_resume=0)

        with self.assertRaises(ObjectFileReaderMaxResumeError) as context:
            _drain(stream)

        self.assertIsInstance(
            context.exception.original_error, ObjectFileReaderUnexpectedEOF
        )

    def test_restart_restores_budget_and_position(self):
        """A restart discards the exhausted budget and all progress made so far."""
        error = ChunkedEncodingError("interrupted")
        stream, provider = _make_stream(
            [(4, 4, error), (4, 4, error), (0, 4, error), (16, 4, None)],
            resumable=[True, True],
            max_resume=1,
        )

        next(stream)
        with self.assertRaises(ObjectFileReaderMaxResumeError):
            next(stream)
        self.assertEqual(4, stream.delivered_position)

        stream.restart()

        self.assertEqual(0, stream.delivered_position)
        # The restored budget covers one failure before any new data arrives.
        self.assertEqual(DATA, _drain(stream))
        self.assertEqual([0, 4, 0, 0], provider.offsets)
