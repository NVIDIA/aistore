#
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
# pylint: disable=too-many-lines
import base64
import tarfile
import unittest
from io import BytesIO
from unittest.mock import Mock, patch

from requests import Response
from requests.exceptions import HTTPError
from tenacity import Retrying, stop_after_attempt, retry_if_exception_type
from urllib3.util.retry import Retry

from aistore.sdk.batch.batch import Batch
from aistore.sdk.batch.extractor.archive_stream_extractor import ArchiveStreamExtractor
from aistore.sdk.batch.multipart.multipart_decoder import MultipartDecoder
from aistore.sdk.batch.types import MossIn, MossOut, MossResp
from aistore.sdk.bucket import Bucket
from aistore.sdk.namespace import Namespace
from aistore.sdk.provider import Provider
from aistore.sdk.const import (
    GB_BCK,
    GB_IN,
    GB_PROVIDER,
    GB_UNAME,
    QPARAM_COLOC,
    QPARAM_NAMESPACE,
)
from aistore.sdk.enums import Colocation
from aistore.sdk.errors import AISError, ErrBckNotFound
from aistore.sdk.obj.object import Object
from aistore.sdk.request_client import RequestClient
from aistore.sdk.retry_config import NETWORK_RETRY_EXCEPTIONS, RetryConfig


# pylint: disable=unsubscriptable-object,too-many-public-methods
class TestBatch(unittest.TestCase):
    """
    Unit tests for Batch class.

    Tests cover initialization, add() method, and get() execution with different modes.
    """

    def setUp(self):
        """Set up test fixtures before each test method."""
        self.mock_request_client = Mock(spec=RequestClient)

        # Setup mock bucket
        self.mock_bucket = Mock(spec=Bucket)
        self.mock_bucket.name = "test-bucket"
        self.mock_bucket.provider = Provider.AIS
        self.mock_bucket.qparam = {"provider": "ais"}

    def test_batch_init_empty(self):
        """Test Batch initialization with no objects."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)

        self.assertEqual(len(batch), 0)
        self.assertIsNotNone(batch.request)
        self.assertEqual(batch.bucket, self.mock_bucket)

    def test_batch_init_with_string(self):
        """Test Batch initialization with a single string object name."""
        batch = Batch(
            self.mock_request_client, objects="file.txt", bucket=self.mock_bucket
        )

        self.assertEqual(len(batch), 1)
        self.assertEqual(batch.request.moss_in[0].obj_name, "file.txt")

    def test_batch_init_with_string_list(self):
        """Test Batch initialization with list of string object names."""
        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt", "file3.txt"],
            bucket=self.mock_bucket,
        )

        self.assertEqual(len(batch), 3)
        self.assertEqual(batch.request.moss_in[0].obj_name, "file1.txt")
        self.assertEqual(batch.request.moss_in[1].obj_name, "file2.txt")
        self.assertEqual(batch.request.moss_in[2].obj_name, "file3.txt")

    def test_batch_init_with_object(self):
        """Test Batch initialization with Object instance."""
        mock_obj = Mock(spec=Object)
        mock_obj.name = "test.txt"
        mock_obj.bucket_name = "test-bucket"
        mock_obj.bucket_provider.value = "ais"

        batch = Batch(
            self.mock_request_client, objects=mock_obj, bucket=self.mock_bucket
        )

        self.assertEqual(len(batch), 1)
        self.assertEqual(batch.request.moss_in[0].obj_name, "test.txt")
        self.assertEqual(batch.request.moss_in[0].bck, "test-bucket")
        self.assertEqual(batch.request.moss_in[0].provider, "ais")

    def test_batch_init_with_object_list(self):
        """Test Batch initialization with list of Object instances."""
        mock_obj1 = Mock(spec=Object)
        mock_obj1.name = "test1.txt"
        mock_obj1.bucket_name = "bucket1"
        mock_obj1.bucket_provider.value = "ais"

        mock_obj2 = Mock(spec=Object)
        mock_obj2.name = "test2.txt"
        mock_obj2.bucket_name = "bucket2"
        mock_obj2.bucket_provider.value = "s3"

        batch = Batch(
            self.mock_request_client,
            objects=[mock_obj1, mock_obj2],
            bucket=self.mock_bucket,
        )

        self.assertEqual(len(batch), 2)
        self.assertEqual(batch.request.moss_in[0].obj_name, "test1.txt")
        self.assertEqual(batch.request.moss_in[1].obj_name, "test2.txt")

    def test_batch_add_string(self):
        """Test adding object by string name."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        result = batch.add("file.txt")

        # Should return self for chaining
        self.assertIs(result, batch)
        self.assertEqual(len(batch), 1)
        self.assertEqual(batch.request.moss_in[0].obj_name, "file.txt")

    def test_batch_add_with_archpath(self):
        """Test adding object with archpath for archive extraction."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch.add("shard.tar", archpath="images/photo.jpg")

        self.assertEqual(len(batch), 1)
        self.assertEqual(batch.request.moss_in[0].obj_name, "shard.tar")
        self.assertEqual(batch.request.moss_in[0].archpath, "images/photo.jpg")

    def test_batch_add_with_byte_range(self):
        """Test adding object with byte range."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch.add("large.bin", start=1024, length=2048)

        self.assertEqual(len(batch), 1)
        moss_in = batch.request.moss_in[0]
        self.assertEqual(moss_in.obj_name, "large.bin")
        self.assertEqual(moss_in.start, 1024)
        self.assertEqual(moss_in.length, 2048)

    def test_batch_add_with_byte_range_from_start(self):
        """Test adding object with a leading byte range (start=0)."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch.add("large.bin", start=0, length=512)

        moss_in = batch.request.moss_in[0]
        # start=0 is the default offset, so it is left unset (omitted from the wire
        # payload, mirroring Go's omitempty), while length is carried through.
        self.assertIsNone(moss_in.start)
        self.assertEqual(moss_in.length, 512)
        moss_in_dict = moss_in.dict()
        self.assertNotIn("start", moss_in_dict)
        self.assertEqual(moss_in_dict["length"], 512)

    def test_batch_add_byte_range_with_archpath(self):
        """Test adding a byte range scoped to an extracted archived file."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch.add("shard.tar", archpath="data/file.bin", start=10, length=20)

        moss_in = batch.request.moss_in[0]
        self.assertEqual(moss_in.archpath, "data/file.bin")
        self.assertEqual(moss_in.start, 10)
        self.assertEqual(moss_in.length, 20)

    def test_batch_add_byte_range_serialization(self):
        """Test that start/length are serialized with the expected aliases."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch.add("large.bin", start=1024, length=2048)

        moss_in_dict = batch.request.moss_in[0].dict()
        self.assertEqual(moss_in_dict["start"], 1024)
        self.assertEqual(moss_in_dict["length"], 2048)

    def test_batch_add_negative_start_raises_error(self):
        """Test that a negative start offset raises ValueError."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        with self.assertRaises(ValueError) as context:
            batch.add("large.bin", start=-1, length=10)
        self.assertIn("start=-1", str(context.exception))

    def test_batch_add_negative_length_raises_error(self):
        """Test that a negative length raises ValueError."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        with self.assertRaises(ValueError) as context:
            batch.add("large.bin", start=0, length=-10)
        self.assertIn("length=-10", str(context.exception))

    def test_batch_add_with_opaque(self):
        """Encode tracking bytes as standard Base64 in the request JSON."""
        for opaque, encoded in (
            (b"user-id-123", "dXNlci1pZC0xMjM="),
            (b"\xfb\xff", "+/8="),
            (None, None),
        ):
            with self.subTest(opaque=opaque):
                batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
                batch.add("tracked.txt", opaque=opaque)
                self.assertEqual(batch.request.dict()["in"][0].get("opaque"), encoded)

    def test_batch_add_chaining(self):
        """Test method chaining with add()."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch.add("file1.txt").add("file2.txt").add("file3.txt")

        self.assertEqual(len(batch), 3)

    def test_batch_namespace_overrides(self):
        """The default, an Object and an explicit bucket can select different namespaces."""
        client = self.mock_request_client
        default = Bucket("images", client, namespace=Namespace(name="train"))
        other = Bucket("images", client, namespace=Namespace(name="eval"))
        batch = Batch(client, bucket=default)
        batch.add("sample").add(other.object("sample"))
        batch.add("sample", bck="archive", provider=Provider.AMAZON.value)
        batch.get(raw=True)

        request = client.request.call_args.kwargs
        self.assertEqual(request["params"][QPARAM_NAMESPACE], "@#train")
        first, second, override = request["json"][GB_IN]
        self.assertEqual(first[GB_UNAME], "ais/@#train/images/")
        self.assertEqual(second[GB_UNAME], "ais/@#eval/images/")
        self.assertEqual(override[GB_BCK], "archive")
        self.assertEqual(override[GB_PROVIDER], Provider.AMAZON.value)
        self.assertNotIn(GB_UNAME, override)

    def test_batch_add_with_bck_provider_override(self):
        """Test that add() accepts a per-call bck/provider for string object
        names, so callers with heterogeneous buckets don't need to build an
        Object/BucketDetails wrapper (bucket.object(obj_name)) per call."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch.add("other.txt", bck="other-bucket", provider="s3")

        self.assertEqual(len(batch), 1)
        moss_in = batch.request.moss_in[0]
        self.assertEqual(moss_in.obj_name, "other.txt")
        self.assertEqual(moss_in.bck, "other-bucket")
        self.assertEqual(moss_in.provider, "s3")
        # The default bucket must be untouched.
        self.assertEqual(self.mock_bucket.name, "test-bucket")

    def test_batch_add_with_bck_provider_no_default_bucket(self):
        """Test that bck/provider works even without a default bucket set."""
        batch = Batch(self.mock_request_client)
        batch.add("other.txt", bck="other-bucket", provider="s3")

        moss_in = batch.request.moss_in[0]
        self.assertEqual(moss_in.bck, "other-bucket")
        self.assertEqual(moss_in.provider, "s3")

    def test_batch_add_provider_without_bck_raises_error(self):
        """Test that provider alone (without bck) raises ValueError, rather than
        silently falling back to the default bucket's name with the override's
        provider (a mismatched bucket/provider pair)."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        with self.assertRaises(ValueError) as context:
            batch.add("file.txt", provider="s3")
        self.assertIn("bck and provider must be set together", str(context.exception))

    def test_batch_add_bck_without_provider_raises_error(self):
        """Test that bck alone (without provider) raises ValueError, rather than
        silently producing a MossIn with bck set but provider=None (which would
        drop the default bucket's provider instead of inheriting or requiring it)."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        with self.assertRaises(ValueError) as context:
            batch.add("file.txt", bck="other-bucket")
        self.assertIn("bck and provider must be set together", str(context.exception))

    def test_batch_add_bck_with_object_raises_error(self):
        """Test that combining bck/provider with an Object instance raises."""
        mock_obj = Mock(spec=Object)
        mock_obj.name = "test.txt"
        mock_obj.bucket_name = "test-bucket"
        mock_obj.bucket_provider.value = "ais"

        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        with self.assertRaises(ValueError) as context:
            batch.add(mock_obj, bck="other-bucket", provider="s3")
        self.assertIn("cannot be combined with an Object", str(context.exception))

    def test_batch_add_moss_in_matches_validating_constructor(self):
        """Guard that add() produces the same MossIn as constructing it directly,
        for every parameter combination add() supports (including the bck/provider
        override), so behavior stays consistent as the method evolves."""
        cases = [
            {"obj": "file.txt"},
            {"obj": "shard.tar", "archpath": "images/photo.jpg"},
            {"obj": "large.bin", "start": 1024, "length": 2048},
            {"obj": "large.bin", "start": 0, "length": 512},
            {"obj": "large.bin", "start": 1024, "length": -1},
            {"obj": "tracked.txt", "opaque": b"user-id-123"},
            {"obj": "other.txt", "bck": "other-bucket", "provider": "s3"},
            {
                "obj": "shard.tar",
                "archpath": "data/file.bin",
                "start": 10,
                "length": 20,
                "opaque": b"tag",
            },
        ]
        for kwargs in cases:
            with self.subTest(kwargs=kwargs):
                batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
                batch.add(**kwargs)
                constructed = batch.request.moss_in[0]

                opaque = kwargs.get("opaque")
                default_provider = self.mock_bucket.provider.value
                expected = MossIn(
                    obj_name=kwargs["obj"],
                    bck=kwargs.get("bck") or self.mock_bucket.name,
                    provider=kwargs.get("provider") or default_provider,
                    opaque=(
                        base64.b64encode(opaque).decode("utf-8") if opaque else None
                    ),
                    archpath=kwargs.get("archpath") or None,
                    start=kwargs.get("start") or None,
                    length=kwargs.get("length") or None,
                )

                self.assertEqual(constructed.model_dump(), expected.model_dump())
                self.assertEqual(constructed.dict(), expected.dict())

    def test_batch_init_with_options(self):
        """Test Batch initialization with various options."""
        batch = Batch(
            self.mock_request_client,
            bucket=self.mock_bucket,
            output_format=".tar.gz",
            cont_on_err=True,
            only_obj_name=True,
            streaming_get=True,
        )

        self.assertEqual(batch.request.output_format, ".tar.gz")
        self.assertTrue(batch.request.cont_on_err)
        self.assertTrue(batch.request.only_obj_name)
        self.assertTrue(batch.request.streaming_get)

    def test_get_batch_empty_request(self):
        """Test get() with empty batch raises ValueError."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)

        with self.assertRaises(ValueError) as context:
            list(batch.get())
        self.assertIn("No objects added to batch", str(context.exception))

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_get_batch_streaming(self, mock_get_extractor):
        """Test Batch get() in streaming mode."""
        # Setup extractor manager mock before creating batch
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt"],
            bucket=self.mock_bucket,
            streaming_get=True,
        )

        mock_response = Mock()
        mock_response.raw = BytesIO(self._create_test_tar())
        self.mock_request_client.request.return_value = mock_response

        # Configure mock extractor
        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file1.txt", bucket="test-bucket", provider="ais"),
                    b"content1",
                ),
                (
                    MossOut(obj_name="file2.txt", bucket="test-bucket", provider="ais"),
                    b"content2",
                ),
            ]
        )

        result = list(batch.get())

        # Verify
        self.mock_request_client.request.assert_called_once()
        mock_extractor.extract.assert_called_once()

        self.assertEqual(len(result), 2)
        self.assertEqual(result[0][0].obj_name, "file1.txt")
        self.assertEqual(result[0][1], b"content1")
        self.assertEqual(result[1][0].obj_name, "file2.txt")
        self.assertEqual(result[1][1], b"content2")

    def test_get_batch_tar_buffer_size(self):
        """Forward the per-call TAR buffer size while preserving batch clearing."""
        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt"],
            bucket=self.mock_bucket,
        )
        request_snapshot = batch.request.model_copy()
        response = self.mock_request_client.request.return_value

        entry = (Mock(spec=MossOut), b"content")
        with patch.object(
            batch.extractor, "extract", return_value=iter((entry,))
        ) as extract:
            result = batch.get(tar_buffer_size=128 * 1024)

            self.assertEqual(list(result), [entry])
            extract.assert_called_once_with(
                response,
                response.raw,
                request_snapshot,
                None,
                buffer_size=128 * 1024,
            )
        self.mock_request_client.request.assert_called_once()
        self.assertEqual(len(batch), 0)

    def test_get_batch_invalid_tar_buffer_size(self):
        """Reject invalid sizes before sending a request or clearing the batch."""
        for size in (0, -1, 1.5, "65536", True, False):
            with self.subTest(tar_buffer_size=size):
                batch = Batch(
                    self.mock_request_client,
                    objects=["file1.txt"],
                    bucket=self.mock_bucket,
                )
                request_snapshot = batch.request.model_copy()

                with self.assertRaisesRegex(ValueError, "positive integer"):
                    batch.get(tar_buffer_size=size)

                self.mock_request_client.request.assert_not_called()
                self.assertEqual(batch.request, request_snapshot)

    def test_get_batch_tar_buffer_size_unsupported_mode(self):
        """Reject buffer overrides when TAR extraction will not run."""
        for output_format, raw in ((".zip", False), (".tar", True), (".zip", True)):
            with self.subTest(output_format=output_format, raw=raw):
                batch = Batch(
                    self.mock_request_client,
                    objects=["file1.txt"],
                    bucket=self.mock_bucket,
                    output_format=output_format,
                )
                request_snapshot = batch.request.model_copy()

                with self.assertRaisesRegex(ValueError, "requires TAR extraction"):
                    batch.get(raw=raw, tar_buffer_size=64 * 1024)

                self.mock_request_client.request.assert_not_called()
                self.assertEqual(batch.request, request_snapshot)

    @patch("aistore.sdk.batch.batch.get_extractor")
    @patch("aistore.sdk.batch.batch.MultipartDecoder")
    def test_get_batch_non_streaming(self, mock_decoder_class, mock_get_extractor):
        """Test Batch get() in non-streaming mode."""
        # Setup extractor manager mock before creating batch
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt"],
            bucket=self.mock_bucket,
            streaming_get=False,
        )

        mock_response = Mock()
        mock_response.raw = BytesIO(self._create_test_tar())
        mock_response.headers = {"Content-Type": "multipart/mixed; boundary=12345"}
        self.mock_request_client.request.return_value = mock_response

        # Create mock MossResp
        moss_resp = MossResp(
            out=[
                MossOut(
                    obj_name="file1.txt", bucket="test-bucket", provider="ais", size=10
                ),
                MossOut(
                    obj_name="file2.txt", bucket="test-bucket", provider="ais", size=10
                ),
            ],
            uuid="test-uuid",
        )

        # Create mock decoder parts
        json_part = moss_resp.model_dump_json(by_alias=True).encode()
        tar_data = self._create_test_tar()
        mock_parts = iter(
            [
                ({"Content-Type": "application/json"}, json_part),
                ({"Content-Type": "application/octet-stream"}, tar_data),
            ]
        )

        # Configure mock decoder
        mock_decoder = Mock(spec=MultipartDecoder)
        mock_decoder.decode.return_value = mock_parts
        mock_decoder.encoding = "utf-8"
        mock_decoder.parse_as_stream = False
        mock_decoder_class.return_value = mock_decoder

        # Configure mock extractor
        mock_extractor.extract.return_value = iter(
            [
                (moss_resp.out[0], b"content1"),
                (moss_resp.out[1], b"content2"),
            ]
        )

        result = list(batch.get())

        # Verify
        mock_extractor.extract.assert_called()
        self.assertEqual(len(result), 2)

    def test_get_batch_raw(self):
        """Test Batch get() with raw=True returns raw stream."""
        batch = Batch(
            self.mock_request_client, objects=["file.txt"], bucket=self.mock_bucket
        )

        mock_response = Mock()
        mock_response.raw = BytesIO(b"raw tar data")
        self.mock_request_client.request.return_value = mock_response

        result = batch.get(raw=True)

        # Should return raw stream
        self.assertIsInstance(result, BytesIO)
        self.assertEqual(result.read(), b"raw tar data")

    def test_batch_repr(self):
        """Test Batch string representation."""
        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt"],
            bucket=self.mock_bucket,
            output_format=".tar.gz",
        )

        repr_str = repr(batch)
        self.assertIn("Batch", repr_str)
        self.assertIn("objects=2", repr_str)
        self.assertIn("format=.tar.gz", repr_str)

    def test_batch_init_with_unsupported_object_type(self):
        """Test Batch initialization with unsupported object type raises ValueError."""
        with self.assertRaises(ValueError) as context:
            Batch(
                self.mock_request_client,
                objects=[123, 456],  # Invalid type
                bucket=self.mock_bucket,
            )
        self.assertIn("Unsupported object type", str(context.exception))

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_moss_out_with_error_message(self, mock_get_extractor):
        """Test handling of MossOut with error message."""
        # Setup extractor manager mock before creating batch
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["missing.txt"],
            bucket=self.mock_bucket,
            streaming_get=False,
        )

        mock_response = Mock()
        mock_response.raw = BytesIO(b"empty tar")
        mock_response.headers = {"Content-Type": "multipart/mixed; boundary=12345"}
        self.mock_request_client.request.return_value = mock_response

        # Create MossResp with error
        moss_resp = MossResp(
            out=[
                MossOut(
                    obj_name="missing.txt",
                    bucket="test-bucket",
                    provider="ais",
                    err_msg="object not found",
                    size=0,
                )
            ],
            uuid="test-uuid",
        )

        json_part = moss_resp.model_dump_json(by_alias=True).encode()
        tar_data = b"empty tar"
        mock_parts = iter(
            [
                ({"Content-Type": "application/json"}, json_part),
                ({"Content-Type": "application/octet-stream"}, tar_data),
            ]
        )

        mock_decoder = Mock(spec=MultipartDecoder)
        mock_decoder.decode.return_value = mock_parts
        mock_decoder.encoding = "utf-8"

        with patch(
            "aistore.sdk.batch.batch.MultipartDecoder", return_value=mock_decoder
        ):
            mock_extractor.extract.return_value = iter(
                [
                    (moss_resp.out[0], b""),
                ]
            )

            result = list(batch.get())

            # Verify error is preserved
            self.assertEqual(len(result), 1)
            self.assertEqual(result[0][0].err_msg, "object not found")

    def test_batch_with_mixed_parameters(self):
        """Test Batch with objects having different parameters."""
        batch = Batch(
            self.mock_request_client, objects=["simple.txt"], bucket=self.mock_bucket
        )

        # Add object with archpath
        batch.add("archive.tar", archpath="data/file.json")

        # Add object with byte range
        batch.add("large.bin", start=1024, length=2048)

        # Add object with opaque
        batch.add("tracked.txt", opaque=b"user-123")

        # Add object with all parameters
        batch.add(
            "complex.tar",
            archpath="nested/data.txt",
            start=0,
            length=512,
            opaque=b"meta",
        )

        self.assertEqual(len(batch), 5)

        # Verify each object has correct parameters
        self.assertEqual(batch.request.moss_in[0].obj_name, "simple.txt")
        self.assertIsNone(batch.request.moss_in[0].archpath)

        self.assertEqual(batch.request.moss_in[1].obj_name, "archive.tar")
        self.assertEqual(batch.request.moss_in[1].archpath, "data/file.json")

        self.assertEqual(batch.request.moss_in[2].obj_name, "large.bin")
        self.assertEqual(batch.request.moss_in[2].start, 1024)
        self.assertEqual(batch.request.moss_in[2].length, 2048)

        self.assertEqual(batch.request.moss_in[3].obj_name, "tracked.txt")
        self.assertIsNotNone(batch.request.moss_in[3].opaque)

        self.assertEqual(batch.request.moss_in[4].obj_name, "complex.tar")
        self.assertEqual(batch.request.moss_in[4].archpath, "nested/data.txt")
        # start=0 is the default offset and is left unset (omitted on the wire)
        self.assertIsNone(batch.request.moss_in[4].start)
        self.assertEqual(batch.request.moss_in[4].length, 512)

    def test_batch_with_different_output_formats(self):
        """Test Batch with different archive output formats."""
        formats = [".tar", ".tar.gz", ".tgz", ".zip"]

        for fmt in formats:
            batch = Batch(
                self.mock_request_client,
                objects=["file.txt"],
                bucket=self.mock_bucket,
                output_format=fmt,
            )
            self.assertEqual(batch.request.output_format, fmt)

    def test_moss_in_dict_serialization(self):
        """Test MossIn serialization excludes defaults and uses aliases."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch.add("file.txt")

        moss_in_dict = batch.request.moss_in[0].dict()

        # Should have obj_name with alias
        self.assertIn("objname", moss_in_dict)
        self.assertEqual(moss_in_dict["objname"], "file.txt")

        # Should exclude defaults (None values)
        self.assertNotIn("bck", moss_in_dict)
        self.assertNotIn("archpath", moss_in_dict)

    def test_moss_req_dict_serialization(self):
        """Test MossReq serialization."""
        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt"],
            bucket=self.mock_bucket,
            output_format=".tar.gz",
            cont_on_err=True,
        )

        req_dict = batch.request.dict()

        # Should have aliases
        self.assertIn("in", req_dict)
        self.assertIn("mime", req_dict)
        self.assertIn("coer", req_dict)

        # Should have correct values
        self.assertEqual(len(req_dict["in"]), 2)
        self.assertEqual(req_dict["mime"], ".tar.gz")
        self.assertTrue(req_dict["coer"])

    def test_batch_len(self):
        """Test __len__ method of Batch."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)

        self.assertEqual(len(batch), 0)

        batch.add("file1.txt")
        self.assertEqual(len(batch), 1)

        batch.add("file2.txt")
        batch.add("file3.txt")
        self.assertEqual(len(batch), 3)

    @patch("aistore.sdk.batch.batch.get_extractor")
    @patch("aistore.sdk.batch.batch.MultipartDecoder")
    def test_batch_decode_as_stream(self, mock_decoder_class, mock_get_extractor):
        """Test Batch get() with decode_as_stream=True."""
        # Setup extractor manager mock before creating batch
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            streaming_get=False,
        )

        mock_response = Mock()
        mock_response.headers = {"Content-Type": "multipart/mixed; boundary=12345"}
        self.mock_request_client.request.return_value = mock_response

        # Create mock streaming parts
        moss_resp = MossResp(
            out=[
                MossOut(
                    obj_name="file.txt", bucket="test-bucket", provider="ais", size=10
                )
            ],
            uuid="test-uuid",
        )

        json_stream = Mock()
        json_stream.read.return_value = moss_resp.model_dump_json(
            by_alias=True
        ).encode()

        tar_stream = BytesIO(b"empty tar content")

        mock_parts = iter(
            [
                ({"Content-Type": "application/json"}, json_stream),
                ({"Content-Type": "application/octet-stream"}, tar_stream),
            ]
        )

        mock_decoder = Mock(spec=MultipartDecoder)
        mock_decoder.decode.return_value = mock_parts
        mock_decoder.encoding = "utf-8"
        mock_decoder.parse_as_stream = True
        mock_decoder_class.return_value = mock_decoder

        mock_extractor.extract.return_value = iter(
            [
                (moss_resp.out[0], b"content"),
            ]
        )

        result = list(batch.get(decode_as_stream=True))

        # Verify decode_as_stream was passed
        self.assertEqual(len(result), 1)
        mock_extractor.extract.assert_called()

    def test_batch_with_object_from_different_buckets(self):
        """Test Batch with Object instances from different buckets."""
        mock_obj1 = Mock(spec=Object)
        mock_obj1.name = "file1.txt"
        mock_obj1.bucket_name = "bucket-a"
        mock_obj1.bucket_provider.value = "ais"

        mock_obj2 = Mock(spec=Object)
        mock_obj2.name = "file2.txt"
        mock_obj2.bucket_name = "bucket-b"
        mock_obj2.bucket_provider.value = "s3"

        # Default bucket is set but objects override it
        batch = Batch(
            self.mock_request_client,
            objects=[mock_obj1, mock_obj2],
            bucket=self.mock_bucket,
        )

        self.assertEqual(len(batch), 2)
        self.assertEqual(batch.request.moss_in[0].bck, "bucket-a")
        self.assertEqual(batch.request.moss_in[0].provider, "ais")
        self.assertEqual(batch.request.moss_in[1].bck, "bucket-b")
        self.assertEqual(batch.request.moss_in[1].provider, "s3")

    def test_moss_out_opaque_encoding_decoding(self):
        """Test opaque data is properly base64 encoded/decoded."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)

        opaque_data = b"user-tracking-id-12345"
        batch.add("file.txt", opaque=opaque_data)

        # Opaque should be base64 encoded in MossIn
        moss_in = batch.request.moss_in[0]
        self.assertIsNotNone(moss_in.opaque)
        self.assertIsInstance(moss_in.opaque, str)

        # Simulate MossOut receiving base64 encoded opaque
        moss_out = MossOut(
            obj_name="file.txt",
            bucket="test-bucket",
            provider="ais",
            opaque=moss_in.opaque,  # Pass base64 string
        )

        # Should be decoded back to bytes
        self.assertEqual(moss_out.opaque, opaque_data)

    def test_batch_options_only_obj_name(self):
        """Test only_obj_name option."""
        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            only_obj_name=True,
        )

        self.assertTrue(batch.request.only_obj_name)

    def test_batch_options_cont_on_err(self):
        """Test cont_on_err option."""
        # Default should be False
        batch1 = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            cont_on_err=False,
        )
        self.assertFalse(batch1.request.cont_on_err)

        # Explicit True
        batch2 = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            cont_on_err=True,
        )
        self.assertTrue(batch2.request.cont_on_err)

    def test_batch_without_bucket(self):
        """Test Batch can be created without default bucket."""
        batch = Batch(self.mock_request_client)
        self.assertIsNone(batch.bucket)

        # Can still add objects (they need their own bucket info)
        mock_obj = Mock(spec=Object)
        mock_obj.name = "file.txt"
        mock_obj.bucket_name = "specific-bucket"
        mock_obj.bucket_provider.value = "ais"

        batch.add(mock_obj)
        self.assertEqual(len(batch), 1)

    def test_batch_init_with_string_no_bucket_raises_error(self):
        """Test Batch initialization with string object but no bucket raises ValueError."""
        with self.assertRaises(ValueError) as context:
            Batch(self.mock_request_client, objects="file.txt")

        self.assertIn("Bucket must be provided", str(context.exception))
        self.assertIn("raw names", str(context.exception))

    def test_batch_init_with_string_list_no_bucket_raises_error(self):
        """Test Batch initialization with list of strings but no bucket raises ValueError."""
        with self.assertRaises(ValueError) as context:
            Batch(self.mock_request_client, objects=["file1.txt", "file2.txt"])

        self.assertIn("Bucket must be provided", str(context.exception))
        self.assertIn("raw names", str(context.exception))

    def test_batch_add_string_no_bucket_raises_error(self):
        """Test Batch.add() with string object but no bucket raises ValueError."""
        batch = Batch(self.mock_request_client)

        with self.assertRaises(ValueError) as context:
            batch.add("file.txt")

        self.assertIn("Bucket must be provided", str(context.exception))
        self.assertIn("raw names", str(context.exception))

    def test_batch_add_string_with_archpath_no_bucket_raises_error(self):
        """Test Batch.add() with string and archpath but no bucket raises ValueError."""
        batch = Batch(self.mock_request_client)

        with self.assertRaises(ValueError) as context:
            batch.add("archive.tar", archpath="file.txt")

        self.assertIn("Bucket must be provided", str(context.exception))
        self.assertIn("raw names", str(context.exception))

    def test_batch_add_string_with_opaque_no_bucket_raises_error(self):
        """Test Batch.add() with string and opaque but no bucket raises ValueError."""
        batch = Batch(self.mock_request_client)

        with self.assertRaises(ValueError) as context:
            batch.add("file.txt", opaque=b"tracking-data")

        self.assertIn("Bucket must be provided", str(context.exception))
        self.assertIn("raw names", str(context.exception))

    def test_batch_mixed_list_partial_strings_no_bucket_raises_error(self):
        """Test Batch with mixed list (Object + string) fails on string when no bucket."""
        mock_obj = Mock(spec=Object)
        mock_obj.name = "file1.txt"
        mock_obj.bucket_name = "bucket1"
        mock_obj.bucket_provider.value = "ais"

        # Mixed list: first Object (ok), then string (should fail)
        with self.assertRaises(ValueError) as context:
            Batch(self.mock_request_client, objects=[mock_obj, "file2.txt"])

        self.assertIn("Bucket must be provided", str(context.exception))
        self.assertIn("raw names", str(context.exception))

    def test_moss_resp_uuid_tracking(self):
        """Test that MossResp UUID is properly handled."""
        moss_resp = MossResp(
            out=[
                MossOut(
                    obj_name="file.txt", bucket="test-bucket", provider="ais", size=10
                )
            ],
            uuid="request-uuid-12345",
        )

        self.assertEqual(moss_resp.uuid, "request-uuid-12345")

        # Serialize and verify
        resp_dict = moss_resp.model_dump(by_alias=True)
        self.assertIn("uuid", resp_dict)
        self.assertEqual(resp_dict["uuid"], "request-uuid-12345")

    def test_batch_moss_in_all_have_bucket(self):
        """Test that all MossIn objects in the batch request have the 'bck' (bucket) field set."""

        # Create different ways of adding objects

        # 1. String objects with batch-level bucket
        batch1 = Batch(
            self.mock_request_client,
            objects=["a.txt", "b.txt"],
            bucket=self.mock_bucket,
        )
        for moss_in in batch1.request.moss_in:
            self.assertTrue(hasattr(moss_in, "bck"))
            self.assertIsNotNone(moss_in.bck)
            self.assertEqual(moss_in.bck, self.mock_bucket.name)

        # 2. Object instances with their own buckets
        mock_obj1 = Mock(spec=Object)
        mock_obj1.name = "x.txt"
        mock_obj1.bucket_name = "mybucket"
        mock_obj1.bucket_provider.value = "ais"

        batch2 = Batch(self.mock_request_client, objects=[mock_obj1])
        for moss_in in batch2.request.moss_in:
            self.assertTrue(hasattr(moss_in, "bck"))
            self.assertIsNotNone(moss_in.bck)
            self.assertEqual(moss_in.bck, mock_obj1.bucket_name)

        # 3. Mixed list: string + obj, with batch-level bucket
        mock_obj2 = Mock(spec=Object)
        mock_obj2.name = "y.txt"
        mock_obj2.bucket_name = "anotherbucket"
        mock_obj2.bucket_provider.value = "ais"

        batch3 = Batch(
            self.mock_request_client,
            objects=[mock_obj2, "z.txt"],
            bucket=self.mock_bucket,
        )
        bcks = [m.bck for m in batch3.request.moss_in]
        # First is object's bucket, second is default batch bucket
        self.assertEqual(bcks[0], mock_obj2.bucket_name)
        self.assertEqual(bcks[1], self.mock_bucket.name)

        # 4. Add using .add() with string and batch bucket
        batch4 = Batch(self.mock_request_client, bucket=self.mock_bucket)
        batch4.add("t.txt")
        for moss_in in batch4.request.moss_in:
            self.assertIsNotNone(moss_in.bck)
            self.assertEqual(moss_in.bck, self.mock_bucket.name)

        # 5. Add using .add() with Object
        mock_obj3 = Mock(spec=Object)
        mock_obj3.name = "bar.txt"
        mock_obj3.bucket_name = "bk"
        mock_obj3.bucket_provider.value = "ais"
        batch4.add(mock_obj3)
        moss_in_obj = [m for m in batch4.request.moss_in if m.obj_name == "bar.txt"][0]
        self.assertEqual(moss_in_obj.bck, "bk")

    def test_clear_empty_batch(self):
        """Test clearing an empty batch."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)

        self.assertEqual(len(batch), 0)
        result = batch.clear()

        # Should still be empty
        self.assertEqual(len(batch), 0)
        # Should return self for chaining
        self.assertIs(result, batch)

    def test_clear_batch_with_objects(self):
        """Test clearing a batch that has objects."""
        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt", "file3.txt"],
            bucket=self.mock_bucket,
        )

        self.assertEqual(len(batch), 3)
        result = batch.clear()

        # Should be empty after clear
        self.assertEqual(len(batch), 0)
        self.assertEqual(len(batch.request.moss_in), 0)
        # Should return self for chaining
        self.assertIs(result, batch)

    def test_clear_allows_chaining(self):
        """Test that clear() can be chained with add()."""
        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt"],
            bucket=self.mock_bucket,
        )

        self.assertEqual(len(batch), 2)

        # Clear and add in one chain
        batch.clear().add("file3.txt").add("file4.txt")

        self.assertEqual(len(batch), 2)
        self.assertEqual(batch.request.moss_in[0].obj_name, "file3.txt")
        self.assertEqual(batch.request.moss_in[1].obj_name, "file4.txt")

    def test_clear_after_add(self):
        """Test clearing batch after adding objects one by one."""
        batch = Batch(self.mock_request_client, bucket=self.mock_bucket)

        batch.add("file1.txt")
        batch.add("file2.txt")
        self.assertEqual(len(batch), 2)

        batch.clear()
        self.assertEqual(len(batch), 0)

        # Can add new objects after clear
        batch.add("file3.txt")
        self.assertEqual(len(batch), 1)
        self.assertEqual(batch.request.moss_in[0].obj_name, "file3.txt")

    def test_clear_preserves_batch_configuration(self):
        """Test that clear() only clears objects, not batch configuration."""
        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt"],
            bucket=self.mock_bucket,
            output_format=".tar.gz",
            cont_on_err=False,
            only_obj_name=True,
            streaming_get=False,
        )

        # Verify initial configuration
        self.assertEqual(batch.request.output_format, ".tar.gz")
        self.assertFalse(batch.request.cont_on_err)
        self.assertTrue(batch.request.only_obj_name)
        self.assertFalse(batch.request.streaming_get)
        self.assertEqual(batch.bucket, self.mock_bucket)

        # Clear the batch
        batch.clear()

        # Configuration should be preserved
        self.assertEqual(batch.request.output_format, ".tar.gz")
        self.assertFalse(batch.request.cont_on_err)
        self.assertTrue(batch.request.only_obj_name)
        self.assertFalse(batch.request.streaming_get)
        self.assertEqual(batch.bucket, self.mock_bucket)

        # Only objects should be cleared
        self.assertEqual(len(batch), 0)

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_get_with_clear_batch_false(self, mock_get_extractor):
        """Test that get(clear_batch=False) preserves batch objects."""
        # Setup extractor manager mock
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt"],
            bucket=self.mock_bucket,
            streaming_get=True,
        )

        # Verify initial state
        self.assertEqual(len(batch), 2)

        mock_response = Mock()
        mock_response.raw = BytesIO(self._create_test_tar())
        self.mock_request_client.request.return_value = mock_response

        # Configure mock extractor
        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file1.txt", bucket="test-bucket", provider="ais"),
                    b"content1",
                ),
                (
                    MossOut(obj_name="file2.txt", bucket="test-bucket", provider="ais"),
                    b"content2",
                ),
            ]
        )

        # Execute get() with clear_batch=False
        result = list(batch.get(clear_batch=False))

        # Verify results were returned
        self.assertEqual(len(result), 2)

        # Batch should NOT be cleared
        self.assertEqual(
            len(batch), 2, "Batch should retain objects when clear_batch=False"
        )
        self.assertEqual(len(batch.request.moss_in), 2)
        self.assertEqual(batch.request.moss_in[0].obj_name, "file1.txt")
        self.assertEqual(batch.request.moss_in[1].obj_name, "file2.txt")

    @patch("aistore.sdk.batch.batch.MultipartDecoder")
    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_pending_result_keeps_request_metadata(
        self, mock_get_extractor, mock_decoder
    ):
        """Pending results survive reordering and a later clearing get()."""
        mock_get_extractor.return_value.extract.side_effect = (
            lambda _response, _stream, request, _metadata: (
                request.moss_in[i].obj_name for i in range(2)
            )
        )
        mock_decoder.return_value.encoding = "utf-8"
        mock_decoder.return_value.decode.side_effect = lambda _response: iter(
            [({}, b"{}"), ({}, b"")]
        )
        for streaming in (True, False):
            with self.subTest(streaming=streaming):
                batch = Batch(
                    self.mock_request_client,
                    ["first", "second"],
                    self.mock_bucket,
                    streaming_get=streaming,
                )
                pending = batch.get(clear_batch=False)
                batch.requests_list.reverse()
                clearing = batch.get()
                batch.add("third")
                self.assertEqual(list(pending), ["first", "second"])
                self.assertEqual(list(clearing), ["second", "first"])

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_get_clear_batch_false_allows_accumulation(self, mock_get_extractor):
        """Test that clear_batch=False allows adding more objects after get()."""
        # Setup extractor manager mock
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt"],
            bucket=self.mock_bucket,
            streaming_get=True,
        )

        mock_response = Mock()
        mock_response.raw = BytesIO(self._create_test_tar())
        self.mock_request_client.request.return_value = mock_response

        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file1.txt", bucket="test-bucket", provider="ais"),
                    b"content1",
                ),
            ]
        )

        # First get with clear_batch=False
        list(batch.get(clear_batch=False))
        self.assertEqual(len(batch), 1)

        # Add more objects
        batch.add("file2.txt")
        self.assertEqual(len(batch), 2)

        # Verify both objects are in the batch
        self.assertEqual(batch.request.moss_in[0].obj_name, "file1.txt")
        self.assertEqual(batch.request.moss_in[1].obj_name, "file2.txt")

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_batch_reset_after_get(self, mock_get_extractor):
        """Test that batch request is reset after get() execution."""
        # Setup extractor manager mock before creating batch
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt"],
            bucket=self.mock_bucket,
            streaming_get=True,
        )

        # Verify objects added
        self.assertEqual(len(batch), 2)
        self.assertEqual(len(batch.request.moss_in), 2)

        mock_response = Mock()
        mock_response.raw = BytesIO(self._create_test_tar())
        self.mock_request_client.request.return_value = mock_response

        # Configure mock extractor
        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file1.txt", bucket="test-bucket", provider="ais"),
                    b"content1",
                ),
                (
                    MossOut(obj_name="file2.txt", bucket="test-bucket", provider="ais"),
                    b"content2",
                ),
            ]
        )

        # Execute get()
        list(batch.get())

        # Verify batch request was reset
        self.assertEqual(len(batch), 0, "Batch should be empty after get()")
        self.assertEqual(
            len(batch.request.moss_in), 0, "moss_in list should be cleared after get()"
        )

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_batch_reuse_after_get(self, mock_get_extractor):
        """Test that batch can be reused after get() is executed."""
        # Setup extractor manager mock before creating batch
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file1.txt", "file2.txt"],
            bucket=self.mock_bucket,
            streaming_get=True,
        )

        mock_response = Mock()
        mock_response.raw = BytesIO(self._create_test_tar())
        self.mock_request_client.request.return_value = mock_response

        # Configure mock extractor for first request
        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file1.txt", bucket="test-bucket", provider="ais"),
                    b"content1",
                ),
                (
                    MossOut(obj_name="file2.txt", bucket="test-bucket", provider="ais"),
                    b"content2",
                ),
            ]
        )

        # First get() execution
        results1 = list(batch.get())
        self.assertEqual(len(results1), 2)
        self.assertEqual(len(batch), 0, "Batch should be empty after first get()")

        # Add new objects and execute again
        batch.add("file3.txt").add("file4.txt")
        self.assertEqual(len(batch), 2, "Batch should have 2 new objects")

        # Configure mock extractor for second request
        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file3.txt", bucket="test-bucket", provider="ais"),
                    b"content3",
                ),
                (
                    MossOut(obj_name="file4.txt", bucket="test-bucket", provider="ais"),
                    b"content4",
                ),
            ]
        )

        # Second get() execution
        results2 = list(batch.get())
        self.assertEqual(len(results2), 2)
        self.assertEqual(len(batch), 0, "Batch should be empty after second get()")

        # Verify second request has different objects
        self.assertEqual(results2[0][0].obj_name, "file3.txt")
        self.assertEqual(results2[1][0].obj_name, "file4.txt")

        # Verify batch configuration was preserved
        self.assertTrue(batch.request.streaming_get)
        self.assertEqual(batch.bucket, self.mock_bucket)

    # pylint: disable=protected-access
    def test_batch_429_max_retries_exceeded(self):
        """Test that Batch raises error after max retries on persistent 429."""
        # Create custom retry config with fewer attempts for faster test

        custom_retry_config = RetryConfig(
            http_retry=Retry(
                total=2,  # Only 2 retries for this test
                backoff_factor=0.1,
                status_forcelist=[429, 500, 502, 503, 504],
                connect=0,
                read=0,
            ),
            network_retry=Retrying(
                stop=stop_after_attempt(2),
                retry=retry_if_exception_type(NETWORK_RETRY_EXCEPTIONS),
                reraise=True,
            ),
        )

        # Create new request client with custom retry config
        mock_session_manager = Mock(session=Mock())

        custom_request_client = RequestClient(
            endpoint="http://localhost:8080",
            session_manager=mock_session_manager,
            retry_config=custom_retry_config,
        )

        batch = Batch(
            custom_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            streaming_get=True,
        )

        # Mock persistent 429 responses
        mock_response_429 = Mock(
            spec=Response,
            status_code=429,
            text="Too Many Requests: persistent resource pressure",
            request=Mock(
                url="http://localhost:8080/v1/gb/test-bucket",
                method="GET",
            ),
            headers={},
        )
        mock_response_429.raise_for_status.side_effect = HTTPError(
            response=mock_response_429
        )

        # Always return 429 from the underlying session (the RequestExecutor
        # owned by `custom_request_client` calls into this same session).
        mock_session_manager.session.request = Mock(return_value=mock_response_429)

        # Should raise AISError after exhausting retries
        with self.assertRaises(AISError) as context:
            list(batch.get())

        # Verify error message contains 429
        self.assertIn("429", str(context.exception))

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_batch_429_with_multiple_requests(self, mock_get_extractor):
        """Test that 429 handling works correctly across multiple batch requests."""
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            bucket=self.mock_bucket,
        )

        # First request: immediate success
        batch.add("file1.txt")

        mock_response_1 = Mock(
            spec=Response,
            status_code=200,
            raw=BytesIO(self._create_test_tar()),
        )
        self.mock_request_client.request.return_value = mock_response_1

        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file1.txt", bucket="test-bucket", provider="ais"),
                    b"content1",
                ),
            ]
        )

        result1 = list(batch.get())
        self.assertEqual(len(result1), 1)

        # Second request: 429 then success
        batch.add("file2.txt")

        mock_response_429 = Mock(
            spec=Response,
            status_code=429,
            text="Too Many Requests",
            request=Mock(url="http://localhost:8080/v1/gb/test-bucket"),
            headers={},
            raw=BytesIO(b""),
        )

        mock_response_2 = Mock(
            spec=Response,
            status_code=200,
            raw=BytesIO(self._create_test_tar()),
        )

        self.mock_request_client.request.side_effect = [
            mock_response_429,
            mock_response_2,
        ]

        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file2.txt", bucket="test-bucket", provider="ais"),
                    b"content2",
                ),
            ]
        )

        result2 = list(batch.get())
        # Check that request() was called twice (first for 429, then for 200)
        self.assertEqual(self.mock_request_client.request.call_count, 2)
        self.assertEqual(len(result2), 1)
        self.assertEqual(result2[0][0].obj_name, "file2.txt")

    def test_get_batch_bucket_not_found_raises_error(self):
        """Test that a nonexistent bucket surfaces as ErrBckNotFound (a
        subclass of AISError) from get(). Neither Batch.add() nor __init__
        validate that a bucket actually exists - bck/provider are just
        strings until the request is sent - so this only surfaces once the
        server responds to the real GetBatch request; get() doesn't catch or
        reinterpret it, it just propagates like any other AISError."""
        batch = Batch(
            self.mock_request_client, objects=["file.txt"], bucket=self.mock_bucket
        )

        self.mock_request_client.request.side_effect = ErrBckNotFound(
            status_code=404,
            message='bucket "test-bucket" does not exist',
            req_url="http://localhost:8080/v1/gb/test-bucket",
            req=Mock(),
        )

        with self.assertRaises(AISError) as context:
            list(batch.get())

        self.assertIsInstance(context.exception, ErrBckNotFound)
        self.assertIn("does not exist", str(context.exception))

    # ===========================================
    # Colocation Tests
    # ===========================================

    def test_batch_init_default_colocation(self):
        """Test Batch initialization with default colocation (Colocation.NONE)."""
        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
        )

        # Default colocation (Colocation.NONE) results in None in MossReq
        self.assertIsNone(batch.request.colocation)

    def test_batch_init_with_colocation_none(self):
        """Test Batch initialization with explicit Colocation.NONE."""
        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            colocation=Colocation.NONE,
        )

        # Colocation.NONE results in None (not serialized to server)
        self.assertIsNone(batch.request.colocation)

    def test_batch_init_with_colocation_target_aware(self):
        """Test Batch initialization with Colocation.TARGET_AWARE."""
        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            colocation=Colocation.TARGET_AWARE,
        )

        self.assertEqual(batch.request.colocation, Colocation.TARGET_AWARE)

    def test_batch_init_with_colocation_target_and_shard_aware(self):
        """TARGET_AND_SHARD_AWARE raises NotImplementedError (not yet on server side)."""
        with self.assertRaises(NotImplementedError):
            Batch(
                self.mock_request_client,
                objects=["file.txt"],
                bucket=self.mock_bucket,
                colocation=Colocation.TARGET_AND_SHARD_AWARE,
            )

    def test_batch_init_with_invalid_colocation_raises_error(self):
        """Test Batch initialization with invalid colocation value raises ValueError."""
        with self.assertRaises(ValueError) as context:
            Batch(
                self.mock_request_client,
                objects=["file.txt"],
                bucket=self.mock_bucket,
                colocation=4,  # Invalid value
            )

        self.assertIn("Invalid colocation value: 4", str(context.exception))

    def test_batch_init_with_negative_colocation_raises_error(self):
        """Test Batch initialization with negative colocation value raises ValueError."""
        with self.assertRaises(ValueError) as context:
            Batch(
                self.mock_request_client,
                objects=["file.txt"],
                bucket=self.mock_bucket,
                colocation=-1,  # Invalid negative value
            )

        self.assertIn("Invalid colocation value: -1", str(context.exception))

    def test_moss_req_colocation_serialization(self):
        """Test MossReq colocation field serialization."""
        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            colocation=Colocation.TARGET_AWARE,
        )

        req_dict = batch.request.dict()

        # Should have 'coloc' alias in serialized dict
        self.assertIn("coloc", req_dict)
        self.assertEqual(req_dict["coloc"], Colocation.TARGET_AWARE)

    def test_moss_req_colocation_not_serialized_when_none(self):
        """Test MossReq colocation field is not serialized when None."""
        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            colocation=Colocation.NONE,
        )

        req_dict = batch.request.dict()

        # Should NOT have 'coloc' in serialized dict when colocation is None
        self.assertNotIn("coloc", req_dict)

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_get_batch_with_colocation_query_param(self, mock_get_extractor):
        """Test that colocation is passed as query parameter when > Colocation.NONE."""
        # Setup extractor manager mock
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            colocation=Colocation.TARGET_AWARE,
            streaming_get=True,
        )

        mock_response = Mock()
        mock_response.raw = BytesIO(self._create_test_tar())
        self.mock_request_client.request.return_value = mock_response

        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file.txt", bucket="test-bucket", provider="ais"),
                    b"content",
                ),
            ]
        )

        list(batch.get())

        # Verify request was called with coloc query param
        call_args = self.mock_request_client.request.call_args
        params = call_args.kwargs.get("params", {})

        self.assertIn(QPARAM_COLOC, params)
        self.assertEqual(params[QPARAM_COLOC], str(Colocation.TARGET_AWARE.value))

    def test_get_batch_with_colocation_target_and_shard_aware_query_param(self):
        """TARGET_AND_SHARD_AWARE raises NotImplementedError before any request is made."""
        with self.assertRaises(NotImplementedError):
            Batch(
                self.mock_request_client,
                objects=["file.txt"],
                bucket=self.mock_bucket,
                colocation=Colocation.TARGET_AND_SHARD_AWARE,
                streaming_get=True,
            )

    @patch("aistore.sdk.batch.batch.get_extractor")
    def test_get_batch_without_colocation_no_query_param(self, mock_get_extractor):
        """Test that coloc query param is NOT set when colocation is Colocation.NONE."""
        # Setup extractor manager mock
        mock_extractor = Mock(spec=ArchiveStreamExtractor)
        mock_get_extractor.return_value = mock_extractor

        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            colocation=Colocation.NONE,
            streaming_get=True,
        )

        mock_response = Mock()
        mock_response.raw = BytesIO(self._create_test_tar())
        self.mock_request_client.request.return_value = mock_response

        mock_extractor.extract.return_value = iter(
            [
                (
                    MossOut(obj_name="file.txt", bucket="test-bucket", provider="ais"),
                    b"content",
                ),
            ]
        )

        list(batch.get())

        # Verify request was called WITHOUT coloc query param
        call_args = self.mock_request_client.request.call_args
        params = call_args.kwargs.get("params", {})

        self.assertNotIn(QPARAM_COLOC, params)

    def test_clear_preserves_colocation(self):
        """Test that clear() preserves colocation setting."""
        batch = Batch(
            self.mock_request_client,
            objects=["file.txt"],
            bucket=self.mock_bucket,
            colocation=Colocation.TARGET_AWARE,
        )

        self.assertEqual(batch.request.colocation, Colocation.TARGET_AWARE)

        batch.clear()

        self.assertEqual(batch.request.colocation, Colocation.TARGET_AWARE)

    @staticmethod
    def _create_test_tar() -> bytes:
        """Helper method to create a test tar archive."""
        tar_buffer = BytesIO()

        with tarfile.open(fileobj=tar_buffer, mode="w") as tar:
            # Add test file 1
            file1_data = b"This is test file 1 content"
            file1_info = tarfile.TarInfo(name="file1.txt")
            file1_info.size = len(file1_data)
            tar.addfile(file1_info, BytesIO(file1_data))

            # Add test file 2
            file2_data = b"This is test file 2 content"
            file2_info = tarfile.TarInfo(name="file2.txt")
            file2_info.size = len(file2_data)
            tar.addfile(file2_info, BytesIO(file2_data))

        tar_buffer.seek(0)
        return tar_buffer.read()
