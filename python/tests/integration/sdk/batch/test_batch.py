#
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

import tarfile
import unittest
from io import BytesIO
from unittest.mock import patch

from aistore.sdk.batch.errors import BatchTruncatedError
from aistore.sdk.errors import AISError
from aistore.sdk.const import GB_IN, GB_MISSING_FILES_DIR
from aistore.sdk.namespace import Namespace

from tests.integration import REMOTE_SET
from tests.integration.sdk.parallel_test_base import ParallelTestBase
from tests.utils import case_matrix


class TestBatch(ParallelTestBase):  # pylint: disable=too-many-public-methods
    """Integration tests for Batch API with various modes and configurations."""

    @case_matrix([(True, False), (False, False), (False, True)])
    def test_close_batch_before_iteration(self, case):
        """Close the HTTP response even when no batch entries are read."""
        streaming_get, decode_as_stream = case
        obj, _ = self._create_object_with_content()
        batch = self.client.batch(objects=[obj], streaming_get=streaming_get)
        request = batch.request_client.request

        def capture_response(*args, **kwargs):
            response = request(*args, **kwargs)
            self.addCleanup(response.close)
            responses.append(response)
            return response

        responses = []
        with patch.object(
            batch.request_client, "request", side_effect=capture_response
        ):
            result = batch.get(decode_as_stream=decode_as_stream)

        response = responses[0]
        with patch.object(response, "close", wraps=response.close) as close:
            result.close()
            result.close()
            close.assert_called_once_with()
        self.assertTrue(response.raw.closed)

    @case_matrix(
        [("multipart", False), ("multipart", True), ("stream", False), ("stream", True)]
    )
    def test_batch_single_object(self, case):
        """
        Test batch retrieval of a single object in different modes.

        Tests both multipart and streaming modes, with and without bucket in URL.
        """
        mode, bucket_in_url = case

        # Create test object with content
        obj, expected_content = self._create_object_with_content()

        # Configure batch mode
        stream_get = mode == "stream"
        bucket = self.bucket if bucket_in_url else None

        # Create and execute batch request
        batch = self.client.batch(
            objects=[obj], bucket=bucket, streaming_get=stream_get
        )
        results = list(batch.get())

        # Verify results
        self.assertEqual(len(results), 1, f"Expected 1 result, got {len(results)}")

        batch_response, actual_content = results[0]
        self.assertEqual(
            batch_response.obj_name,
            obj.name,
            f"Object name mismatch: expected {obj.name}, got {batch_response.obj_name}",
        )
        self.assertEqual(
            actual_content,
            expected_content,
            f"Content mismatch: expected {len(expected_content)} bytes, got {len(actual_content)} bytes",
        )

        # Verify response metadata
        self.assertIsNotNone(batch_response.bucket)
        self.assertIsNotNone(batch_response.provider)
        self.assertGreater(batch_response.size, 0, "Size should be greater than 0")

        # In non-streaming mode, we should have error info available
        if not stream_get:
            # No error expected for successful retrieval
            self.assertIsNone(
                batch_response.err_msg,
                f"Unexpected error in response: {batch_response.err_msg}",
            )

    # pylint: disable=too-many-locals
    @case_matrix(
        [("multipart", False), ("multipart", True), ("stream", False), ("stream", True)]
    )
    def test_batch_multiple_objects(self, case):
        """
        Test batch retrieval of multiple objects in different modes.

        Verifies that all objects are retrieved correctly and in order.
        """
        mode, bucket_in_url = case

        # Create multiple test objects
        obj1, content1 = self._create_object_with_content()
        obj2, content2 = self._create_object_with_content()
        obj3, content3 = self._create_object_with_content()

        expected_objects = [
            (obj1, content1),
            (obj2, content2),
            (obj3, content3),
        ]

        # Configure batch mode
        stream_get = mode == "stream"
        bucket = self.bucket if bucket_in_url else None

        # Create and execute batch request
        batch = self.client.batch(
            objects=[obj1, obj2, obj3], bucket=bucket, streaming_get=stream_get
        )
        results = list(batch.get())

        # Verify number of results
        self.assertEqual(len(results), 3, f"Expected 3 results, got {len(results)}")

        # Verify each result
        for i, (batch_response, actual_content) in enumerate(results):
            expected_obj, expected_content = expected_objects[i]

            self.assertEqual(
                batch_response.obj_name, expected_obj.name, f"Object {i}: name mismatch"
            )
            self.assertEqual(
                actual_content, expected_content, f"Object {i}: content mismatch"
            )
            self.assertGreater(
                batch_response.size, 0, f"Object {i}: size should be > 0"
            )

    def test_batch_with_archpath(self):
        """Test batch retrieval with archpath to extract files from tar archive."""
        # Create sample data
        sample_files = {
            "file1.txt": b"Content of file 1",
            "dir/file2.txt": b"Content of file 2 in directory",
            "dir/subdir/file3.txt": b"Content of file 3 in subdirectory",
        }

        # Create tar archive
        tar_buffer = BytesIO()
        with tarfile.open(fileobj=tar_buffer, mode="w") as tar:
            for filename, content in sample_files.items():
                tarinfo = tarfile.TarInfo(name=filename)
                tarinfo.size = len(content)
                tar.addfile(tarinfo, BytesIO(content))

        # Upload tar archive
        archive_obj = self.bucket.object("test-archive.tar")
        archive_obj.get_writer().put_content(tar_buffer.getvalue())

        # Create batch request to extract specific files
        batch = self.client.batch(bucket=self.bucket, streaming_get=True)
        batch.add(archive_obj, archpath="file1.txt")
        batch.add(archive_obj, archpath="dir/file2.txt")
        batch.add(archive_obj, archpath="dir/subdir/file3.txt")

        # Execute and verify
        results = list(batch.get())
        self.assertEqual(len(results), 3, "Expected 3 extracted files")

        # Verify each extracted file
        for i, (batch_response, actual_content) in enumerate(results):
            expected_filename = list(sample_files.keys())[i]
            expected_content = sample_files[expected_filename]
            self.assertEqual(batch_response.obj_name, archive_obj.name)
            self.assertEqual(batch_response.archpath, expected_filename)
            self.assertEqual(
                actual_content,
                expected_content,
                f"Content mismatch for {expected_filename}",
            )

    def test_batch_with_opaque_data(self):
        """Test batch request with opaque user data."""
        obj, content = self._create_object_with_content()

        # User-provided tracking data
        opaque_data = b"user-tracking-id-12345"

        batch = self.client.batch(bucket=self.bucket, streaming_get=False)
        batch.add(obj, opaque=opaque_data)

        results = list(batch.get())
        self.assertEqual(len(results), 1)

        batch_response, actual_content = results[0]
        self.assertEqual(batch_response.obj_name, obj.name)
        self.assertEqual(actual_content, content)

        # Verify opaque data is preserved
        self.assertEqual(
            batch_response.opaque,
            opaque_data,
            "Opaque data should be returned unchanged",
        )

    @case_matrix([".tar", ".zip"], [True, False])
    def test_batch_continue_on_error(self, output_format, streaming):
        """Report missing objects, shards, and archived files without flagging empty objects."""
        valid_obj, valid_content = self._create_object_with_content(obj_size=64)
        shard = self.bucket.object(f"{self.obj_prefix}.tar")
        empty = self.bucket.object(f"{GB_MISSING_FILES_DIR}/{self.obj_prefix}")
        self._register_for_post_test_cleanup(
            names=[shard.name, empty.name], is_bucket=False
        )
        archive = BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as tar:
            member = tarfile.TarInfo("file.txt")
            member.size = len(valid_content)
            tar.addfile(member, BytesIO(valid_content))
        shard.get_writer().put_content(archive.getvalue())
        empty.get_writer().put_content(b"")

        batch = self.client.batch(
            bucket=self.bucket,
            output_format=output_format,
            streaming_get=streaming,
            cont_on_err=True,
            only_obj_name=True,
        )
        batch.add(f"{self.obj_prefix}-missing.txt")
        batch.add(f"{self.obj_prefix}-missing.tar", archpath="file.txt")
        batch.add(shard, archpath="missing.txt")
        batch.add(valid_obj)
        batch.add(shard, archpath="file.txt")
        batch.add(empty)
        results = list(batch.get())
        self.assertEqual(len(results), 6)
        for path_kind, (metadata, content) in zip(
            ("object", "whole shard", "archived file"), results[:3]
        ):
            with self.subTest(path=path_kind):
                self.assertTrue(metadata.err_msg)
                if streaming:
                    self.assertEqual(
                        metadata.err_msg, "Batch entry failed on the server"
                    )
                self.assertEqual(content, b"")
        self.assertEqual([metadata.err_msg for metadata, _ in results[3:]], [None] * 3)
        self.assertEqual(
            [content for _, content in results[3:]], [valid_content, valid_content, b""]
        )

    @case_matrix([".tar", ".zip"], [True, False])
    def test_batch_truncated_archive(self, output_format, streaming):
        """Raise on a short archive with cont_on_err=False; continue with cont_on_err=True."""
        contents = self._create_objects(num_obj=3, obj_size=64)
        names = list(contents)
        request = self.client.batch(bucket=self.bucket).request_client.request

        def omit_last(*args, **kwargs):
            # Return a real short archive and metadata; keep the client's full request.
            kwargs["json"] = {**kwargs["json"], GB_IN: kwargs["json"][GB_IN][:-1]}
            return request(*args, **kwargs)

        for cont_on_err in (False, True):
            for decode_as_stream in (False,) if streaming else (False, True):
                with self.subTest(
                    cont_on_err=cont_on_err, decode_as_stream=decode_as_stream
                ):
                    batch = self.client.batch(
                        names,
                        self.bucket,
                        output_format=output_format,
                        streaming_get=streaming,
                        cont_on_err=cont_on_err,
                    )
                    received = []
                    with patch.object(
                        batch.request_client, "request", side_effect=omit_last
                    ):
                        result = batch.get(decode_as_stream=decode_as_stream)
                        if cont_on_err:
                            received.extend(result)
                        else:
                            with self.assertRaisesRegex(
                                BatchTruncatedError, "received 2 of 3"
                            ):
                                for item in result:
                                    received.append(item)
                    self.assertEqual(
                        [content for _, content in received],
                        [contents[name] for name in names[:-1]],
                    )

    def test_batch_empty_error(self):
        """Test that empty batch raises appropriate error."""
        batch = self.client.batch(bucket=self.bucket, streaming_get=False)

        with self.assertRaisesRegex(ValueError, "No objects added to batch"):
            list(batch.get())

    def test_batch_raw_mode(self):
        """Test batch retrieval in raw mode (no extraction)."""
        obj, _ = self._create_object_with_content()

        batch = self.client.batch(
            objects=[obj], bucket=self.bucket, streaming_get=False
        )
        raw_result = batch.get(raw=True)

        # Raw mode should return a stream
        self.assertTrue(
            hasattr(raw_result, "read"), "Raw mode should return a file-like object"
        )

        raw_result.close()

    def test_batch_method_chaining(self):
        """Test that add() method supports chaining."""
        obj1, _ = self._create_object_with_content()
        obj2, _ = self._create_object_with_content()
        obj3, _ = self._create_object_with_content()

        # Test method chaining
        batch = self.client.batch(bucket=self.bucket, streaming_get=False)
        result = batch.add(obj1).add(obj2).add(obj3)

        # Verify chaining returns self
        self.assertIs(result, batch, "add() should return self for chaining")

        # Verify all objects were added
        self.assertEqual(len(batch), 3, "Should have 3 objects in batch")

        # Execute and verify
        results = list(batch.get())
        self.assertEqual(len(results), 3, "Should retrieve 3 objects")

    @unittest.skipUnless(REMOTE_SET, "Remote bucket is not set")
    def test_batch_remote_bucket(self):
        """Test batch with remote bucket objects."""
        obj, content = self._create_object_with_content()

        batch = self.client.batch(streaming_get=False)
        batch.add(obj)

        results = list(batch.get())

        self.assertEqual(len(results), 1)
        batch_response, actual_content = results[0]
        self.assertEqual(batch_response.obj_name, obj.name)
        self.assertEqual(actual_content, content)

    def test_batch_length(self):
        """Test batch __len__ method."""
        batch = self.client.batch(bucket=self.bucket, streaming_get=False)

        self.assertEqual(len(batch), 0, "Empty batch should have length 0")

        obj1, _ = self._create_object_with_content()
        batch.add(obj1)
        self.assertEqual(len(batch), 1, "Batch with 1 object should have length 1")

        obj2, _ = self._create_object_with_content()
        batch.add(obj2)
        self.assertEqual(len(batch), 2, "Batch with 2 objects should have length 2")

    def test_batch_repr(self):
        """Test batch string representation."""
        batch = self.client.batch(
            bucket=self.bucket, streaming_get=False, output_format=".tar.gz"
        )

        obj, _ = self._create_object_with_content()
        batch.add(obj)

        repr_str = repr(batch)
        self.assertIn("Batch", repr_str, "Repr should contain 'Batch'")
        self.assertIn("1", repr_str, "Repr should show number of objects")
        self.assertIn(".tar.gz", repr_str, "Repr should show output format")

    def test_batch_default_namespace(self):
        """Only an explicit bucket override should select the same-named global bucket."""
        global_bucket = self._create_bucket()
        blue = self.client.bucket(global_bucket.name, namespace=Namespace(name="blue"))
        blue.create()
        self.addCleanup(blue.delete)
        name = self.obj_prefix
        blue.object(name).get_writer().put_content(b"blue-data")
        global_bucket.object(name).get_writer().put_content(b"global-data")

        for streaming in (True, False):
            with self.subTest(streaming=streaming):
                batch = self.client.batch([name], bucket=blue, streaming_get=streaming)
                batch.add(name, bck=global_bucket.name, provider="ais")
                batch.add(f"{name}-missing")
                results = list(batch.get())
                self.assertEqual(
                    [data for _, data in results], [b"blue-data", b"global-data", b""]
                )
                self.assertEqual(results[0][0].provider, "ais")
                self.assertTrue(results[2][0].err_msg)

    def test_batch_multiple_buckets(self):
        """
        Test batch retrieval from multiple different buckets.

        Verifies that objects from different buckets can be retrieved
        in a single batch request.
        """
        # Create second bucket
        bucket2 = self._create_bucket()

        # Create objects in different buckets
        obj1, content1 = self._create_object_with_content()

        # Create object in second bucket
        obj2, content2 = self._create_object_with_content()
        # Copy to bucket2 by creating a new object there
        obj2_in_bucket2 = bucket2.object(obj2.name)
        obj2_in_bucket2.get_writer().put_content(content2)

        # Create batch with objects from both buckets
        batch = self.client.batch(streaming_get=False)
        batch.add(obj1)
        batch.add(obj2_in_bucket2)

        results = list(batch.get())

        # Verify both objects retrieved
        self.assertEqual(len(results), 2, "Should retrieve objects from both buckets")

        # Verify first object
        resp1, data1 = results[0]
        self.assertEqual(resp1.obj_name, obj1.name)
        self.assertEqual(resp1.bucket, obj1.bucket_name)
        self.assertEqual(data1, content1)

        # Verify second object
        resp2, data2 = results[1]
        self.assertEqual(resp2.obj_name, obj2_in_bucket2.name)
        self.assertEqual(resp2.bucket, obj2_in_bucket2.bucket_name)
        self.assertEqual(data2, content2)

    def test_batch_nonexistent_bucket_error(self):
        """
        Test batch error handling when bucket doesn't exist.

        Verifies that appropriate error is raised when trying to
        retrieve from a non-existent bucket.
        """

        # Create object reference to non-existent bucket
        fake_bucket = self.client.bucket("non-existent-bucket-12345")

        # Create batch request
        batch = self.client.batch(objects=["obj"], bucket=fake_bucket)

        # Should raise AISError
        with self.assertRaises(AISError) as context:
            list(batch.get())

        # Verify error details
        error_str = str(context.exception)
        self.assertIn("404", error_str, "Should be a 400 error")
        self.assertIn(
            "does not exist", error_str.lower(), "Error should mention bucket not found"
        )

    def test_batch_byte_ranges(self):
        """
        Test batch retrieval with byte range requests (multipart mode).

        Verifies that specific byte ranges can be requested from an object and that
        the returned MossOut.size reflects the requested range length.
        """
        # Create object with known content
        obj, content = self._create_object_with_content(obj_size=100)

        # Request specific byte ranges
        batch = self.client.batch(bucket=self.bucket, streaming_get=False)
        batch.add(obj, start=0, length=10)  # First 10 bytes
        batch.add(obj, start=10, length=10)  # Next 10 bytes
        batch.add(obj, start=90, length=10)  # Last 10 bytes

        results = list(batch.get())
        self.assertEqual(len(results), 3, "Should retrieve 3 byte ranges")

        # Verify byte ranges and per-entry size metadata
        resp1, data1 = results[0]
        self.assertEqual(data1, content[:10], "First 10 bytes mismatch")
        self.assertEqual(resp1.size, 10, "Size should equal the range length")

        resp2, data2 = results[1]
        self.assertEqual(data2, content[10:20], "Second 10 bytes mismatch")
        self.assertEqual(resp2.size, 10, "Size should equal the range length")

        resp3, data3 = results[2]
        self.assertEqual(data3, content[90:100], "Last 10 bytes mismatch")
        self.assertEqual(resp3.size, 10, "Size should equal the range length")

    def test_batch_byte_ranges_streaming(self):
        """
        Test batch retrieval with byte range requests in streaming mode.

        Verifies that ranged reads also work over the pure-archive streaming path.
        """
        obj, content = self._create_object_with_content(obj_size=100)

        batch = self.client.batch(bucket=self.bucket, streaming_get=True)
        batch.add(obj, start=5, length=20)
        batch.add(obj, start=50, length=25)

        results = list(batch.get())
        self.assertEqual(len(results), 2, "Should retrieve 2 byte ranges")

        _, data1 = results[0]
        self.assertEqual(data1, content[5:25], "First range mismatch")

        _, data2 = results[1]
        self.assertEqual(data2, content[50:75], "Second range mismatch")

    def test_batch_byte_range_full_then_ranged(self):
        """
        Test mixing a full-object read with a ranged read for the same object.
        """
        obj, content = self._create_object_with_content(obj_size=64)

        batch = self.client.batch(bucket=self.bucket, streaming_get=False)
        batch.add(obj)  # full object
        batch.add(obj, start=8, length=16)  # sub-range

        results = list(batch.get())
        self.assertEqual(len(results), 2, "Should retrieve full object and range")

        _, full_data = results[0]
        self.assertEqual(full_data, content, "Full object content mismatch")

        _, ranged_data = results[1]
        self.assertEqual(ranged_data, content[8:24], "Ranged content mismatch")

    def test_batch_byte_range_archpath(self):
        """
        Test ranged reads scoped to a file extracted from an archive (shard).

        When archpath is set, the range applies to the extracted archived file.
        """
        sample_files = {
            "file1.txt": b"0123456789abcdefghijklmnopqrstuvwxyz",
            "dir/file2.txt": b"the quick brown fox jumps over the lazy dog",
        }

        # Build and upload a tar shard
        tar_buffer = BytesIO()
        with tarfile.open(fileobj=tar_buffer, mode="w") as tar:
            for filename, content in sample_files.items():
                tarinfo = tarfile.TarInfo(name=filename)
                tarinfo.size = len(content)
                tar.addfile(tarinfo, BytesIO(content))

        archive_obj = self.bucket.object("range-archive.tar")
        archive_obj.get_writer().put_content(tar_buffer.getvalue())
        self._register_for_post_test_cleanup(names=[archive_obj.name], is_bucket=False)

        batch = self.client.batch(bucket=self.bucket, streaming_get=False)
        batch.add(archive_obj, archpath="file1.txt", start=0, length=10)
        batch.add(archive_obj, archpath="dir/file2.txt", start=4, length=5)

        results = list(batch.get())
        self.assertEqual(len(results), 2, "Should retrieve 2 ranged archived files")

        _, data1 = results[0]
        self.assertEqual(
            data1, sample_files["file1.txt"][:10], "Archived file1 range mismatch"
        )

        _, data2 = results[1]
        self.assertEqual(
            data2,
            sample_files["dir/file2.txt"][4:9],
            "Archived file2 range mismatch",
        )

    # Note: an out-of-bounds (unsatisfiable) range is intentionally not asserted
    # here. The server's handling is object-placement dependent: a local object
    # surfaces a hard 400 (ErrRangeNotSatisfiable), while a remote object's range
    # error arrives at the designated target as a send-break/hole and is not
    # reliably propagated as a client error - so there is no deterministic,
    # topology-independent contract to assert at the SDK level. Client-side range
    # validation is covered by test_batch_invalid_byte_range_client_side below.

    def test_batch_invalid_byte_range_client_side(self):
        """
        Test that obviously invalid ranges are rejected client-side before any request.
        """
        obj, _ = self._create_object_with_content(obj_size=20)
        batch = self.client.batch(bucket=self.bucket, streaming_get=False)

        with self.assertRaises(ValueError):
            batch.add(obj, start=-1, length=10)

        with self.assertRaises(ValueError):
            batch.add(obj, start=0, length=-5)

    def test_batch_no_default_bucket(self):
        """Test batch retrieval with no default bucket."""
        batch = self.client.batch()

        with self.assertRaises(ValueError) as context:
            batch.add("obj1")

        self.assertIn(
            "Bucket must be provided when objects are specified as raw names",
            str(context.exception),
            "Should raise ValueError with 'No bucket provided' message",
        )

    @case_matrix([("multipart", False), ("stream", True)])
    def test_batch_reset_after_get(self, case):
        """
        Test that batch request is reset after get() execution.

        Verifies that the moss_in list is cleared after get() is called,
        allowing the batch object to be reused.
        """
        _, stream_get = case

        # Create test objects
        obj1, _ = self._create_object_with_content()
        obj2, _ = self._create_object_with_content()

        # Create batch with initial objects
        batch = self.client.batch(
            objects=[obj1, obj2], bucket=self.bucket, streaming_get=stream_get
        )

        # Verify objects added
        self.assertEqual(len(batch), 2, "Batch should have 2 objects before get()")

        # Execute get()
        results = list(batch.get())
        self.assertEqual(len(results), 2, "Should retrieve 2 objects")

        # Verify batch was reset
        self.assertEqual(
            len(batch), 0, "Batch should be empty after get() (reset logic)"
        )

    @case_matrix([("multipart", False), ("stream", True)])
    def test_batch_reuse_after_get(self, case):
        """
        Test that batch can be reused after get() is executed.

        Verifies the builder pattern: execute get(), add new objects, execute get() again.
        """
        _, stream_get = case

        # Create first set of objects
        obj1, content1 = self._create_object_with_content()
        obj2, content2 = self._create_object_with_content()

        # Create batch and execute first request
        batch = self.client.batch(
            objects=[obj1, obj2], bucket=self.bucket, streaming_get=stream_get
        )

        results1 = list(batch.get())
        self.assertEqual(len(results1), 2, "First get() should retrieve 2 objects")
        self.assertEqual(len(batch), 0, "Batch should be empty after first get()")

        # Verify first results
        self.assertEqual(results1[0][0].obj_name, obj1.name)
        self.assertEqual(results1[0][1], content1)
        self.assertEqual(results1[1][0].obj_name, obj2.name)
        self.assertEqual(results1[1][1], content2)

        # Add new objects to the same batch instance
        obj3, content3 = self._create_object_with_content()
        obj4, content4 = self._create_object_with_content()

        batch.add(obj3).add(obj4)
        self.assertEqual(
            len(batch), 2, "Batch should have 2 new objects after adding them"
        )

        # Execute second request
        results2 = list(batch.get())
        self.assertEqual(len(results2), 2, "Second get() should retrieve 2 objects")
        self.assertEqual(len(batch), 0, "Batch should be empty after second get()")

        # Verify second results have different objects
        self.assertEqual(results2[0][0].obj_name, obj3.name)
        self.assertEqual(results2[0][1], content3)
        self.assertEqual(results2[1][0].obj_name, obj4.name)
        self.assertEqual(results2[1][1], content4)
