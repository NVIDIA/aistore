#
# SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

# pylint: disable=duplicate-code

from datetime import datetime, timedelta, timezone
import tarfile
import threading
import time
import unittest

import pytest

from aistore.sdk.const import HEADER_XACTION_ID
from aistore.sdk.errors import JobInfoNotFound
from aistore.sdk.xact_const import (
    XACT_KIND_COPY_OBJECTS,
    XACT_KIND_GET_BATCH,
    XACT_KIND_LRU,
)
from tests.integration.sdk.parallel_test_base import ParallelTestBase
from tests.integration import REMOTE_SET
from tests.const import TEST_TIMEOUT, MEDIUM_FILE_SIZE, MIB
from tests.utils import call_with_busy_retry


class TestJobOps(ParallelTestBase):  # pylint: disable=unused-variable
    @pytest.mark.nonparallel("lru incompatible with some job types")
    def test_job_start_wait(self):
        job_id = self.client.job(job_kind="lru").start()
        result = self.client.job(job_id=job_id).wait(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)
        self.assertNotEqual(0, self.client.job(job_id=job_id).status().end_time)

    def test_job_wait_for_idle(self):
        obj_names = list(self._create_objects().keys())
        existing_names = {
            obj.name for obj in self.bucket.list_objects(prefix=self.obj_prefix).entries
        }
        self.assertEqual(set(obj_names), existing_names)

        # Start a deletion job that will reach an finished state
        job_id = self.bucket.objects(obj_names=obj_names).delete()
        result = self.client.job(job_id).wait(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)

        self.assertEqual(
            0, len(self.bucket.list_objects(prefix=self.obj_prefix).entries)
        )

    def test_job_wait(self):
        object_names = list(self._create_objects().keys())
        # Delete does not idle when finished
        job_id = self.bucket.objects(obj_names=object_names).delete()
        result = self.client.job(job_id=job_id).wait(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)
        # Check that objects do not exist
        existing_obj = {entry.name for entry in self.bucket.list_all_objects()}
        self.assertTrue(set(object_names).isdisjoint(existing_obj))

    @unittest.skipIf(
        not REMOTE_SET,
        "Remote bucket is not set",
    )
    def test_job_wait_blob_download(self):
        obj, _ = self._create_object_with_content(obj_size=MEDIUM_FILE_SIZE)

        evict_job_id = self.bucket.objects(obj_names=[obj.name]).evict()
        result = self.client.job(evict_job_id).wait(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)
        self.assertFalse(obj.props.present)

        job_id = obj.blob_download(chunk_size=MIB)
        self.assertNotEqual(job_id, "")
        result = self.client.job(job_id=job_id).wait(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)

        self.assertTrue(obj.props.present)

    def test_job_wait_dispatch_idle_kind(self):
        """`wait()` with an idle kind (copy-listrange) must converge via
        the snaps/idle path, not block forever on terminal `end_time`."""
        obj_names = list(self._create_objects().keys())
        to_bck = self._create_bucket(prefix="wait-dispatch-dst")
        obj_group = self.bucket.objects(obj_names=obj_names)
        copy_job_ids = call_with_busy_retry(obj_group.copy, to_bck)
        self.assertTrue(copy_job_ids, "expected at least one copy-listrange job id")

        for job_id in copy_job_ids:
            result = self.client.job(
                job_id=job_id, job_kind=XACT_KIND_COPY_OBJECTS
            ).wait(timeout=TEST_TIMEOUT)
            self.assertTrue(
                result.success,
                f"copy-listrange wait failed: {result.error}",
            )

        self.assertEqual(len(obj_names), len(to_bck.list_all_objects()))

    @pytest.mark.nonparallel("lru incompatible with some job types")
    def test_job_wait_dispatch_terminal_kind(self):
        """`wait()` with a non-idle kind (lru) must follow the terminal
        (`end_time`) path -- same observable behavior as before convergence."""
        job_id = self.client.job(job_kind=XACT_KIND_LRU).start()
        result = self.client.job(job_id=job_id, job_kind=XACT_KIND_LRU).wait(
            timeout=TEST_TIMEOUT
        )
        self.assertTrue(result.success)
        self.assertNotEqual(0, self.client.job(job_id=job_id).status().end_time)

    #
    # get-batch (x-moss) is an idle kind; exercise the descriptor-aware
    # wait() against a real running job, including the aborted case raised
    # in review ("does this handle aborted idle-type jobs cleanly?").
    #
    # NOTE: a single get-batch xaction can service multiple
    # requests/work items, so a fresh request is not guaranteed to produce
    # a distinguishable new id even when it succeeds, so
    # validate the response header xaction ID
    #

    @staticmethod
    def _batch_job_id(stream) -> str:
        job_id = stream.headers.get(HEADER_XACTION_ID, "").strip('"')
        assert job_id, "get-batch response missing xaction id header"
        return job_id

    @pytest.mark.nonparallel("get-batch wait/abort dispatch")
    def test_job_wait_get_batch_finishes(self):
        """`wait()` on a get-batch (idle kind) converges via the snaps/idle
        path once the batch completes, returning success."""
        obj_names = list(self._create_objects().keys())

        batch = self.client.batch(
            objects=obj_names, bucket=self.bucket, streaming_get=True
        )
        stream = batch.get(raw=True)
        job_id = self._batch_job_id(stream)
        try:
            # consume fully (via tar, the default output format) -> xaction goes idle
            with tarfile.open(fileobj=stream, mode="r|*") as tar:
                count = sum(member.isfile() for member in tar)
            self.assertEqual(len(obj_names), count)
        finally:
            stream.close()

        result = self.client.job(job_id=job_id, job_kind=XACT_KIND_GET_BATCH).wait(
            timeout=TEST_TIMEOUT
        )
        self.assertTrue(result.success, f"get-batch wait failed: {result.error}")

    @pytest.mark.nonparallel("get-batch wait/abort dispatch")
    def test_job_wait_get_batch_aborted(self):
        """An aborted get-batch (idle kind) must make `wait()` return promptly
        with a failed result -- not block until timeout."""
        obj_names = list(self._create_objects().keys())

        batch = self.client.batch(
            objects=obj_names, bucket=self.bucket, streaming_get=True
        )
        stream = batch.get(raw=True)
        job_id = self._batch_job_id(stream)
        try:
            # drain so the streaming target is not blocked on write
            while stream.read(128 * 1024):
                pass
        finally:
            stream.close()

        self.client.job(job_id=job_id, job_kind=XACT_KIND_GET_BATCH).abort()

        result = self.client.job(job_id=job_id, job_kind=XACT_KIND_GET_BATCH).wait(
            timeout=TEST_TIMEOUT
        )
        self.assertFalse(result.success, "aborted get-batch should not report success")
        self.assertIsNotNone(result.error)

    @pytest.mark.nonparallel("get-batch wait/abort dispatch")
    def test_job_wait_get_batch_aborted_while_running(self):
        """Abort a get-batch that is still streaming, then `wait()`: it must
        return a failed result rather than raising Timeout. The stream is
        drained slowly in the background so the target keeps making progress
        (never hard-blocks on a full socket buffer) while the job runs."""
        obj_names = list(
            self._create_objects(num_obj=12, obj_size=MEDIUM_FILE_SIZE).keys()
        )

        batch = self.client.batch(
            objects=obj_names, bucket=self.bucket, streaming_get=True
        )
        stream = batch.get(raw=True)
        job_id = self._batch_job_id(stream)
        stop = threading.Event()

        def _drain():
            try:
                while not stop.is_set():
                    chunk = stream.read(128 * 1024)
                    if not chunk:
                        break
                    time.sleep(0.01)
            except Exception:  # pylint: disable=broad-except
                pass  # stream torn down by the abort -- expected

        drainer = threading.Thread(target=_drain, daemon=True)
        drainer.start()
        try:
            self.client.job(job_id=job_id, job_kind=XACT_KIND_GET_BATCH).abort()
            result = self.client.job(job_id=job_id, job_kind=XACT_KIND_GET_BATCH).wait(
                timeout=TEST_TIMEOUT
            )
            self.assertFalse(result.success)
            self.assertIsNotNone(result.error)
        finally:
            stop.set()
            drainer.join(timeout=TEST_TIMEOUT)
            try:
                stream.close()
            except Exception:  # pylint: disable=broad-except
                pass

    @pytest.mark.nonparallel("lru incompatible with some job types")
    def test_get_within_timeframe(self):
        start_time = datetime.now(timezone.utc) - timedelta(seconds=1)
        job_id = self.client.job(job_kind="lru").start()
        result = self.client.job(job_id=job_id).wait(timeout=TEST_TIMEOUT)
        self.assertTrue(result.success)
        end_time = datetime.now(timezone.utc) + timedelta(seconds=1)
        self.assertNotEqual(job_id, "")
        jobs_list = self.client.job(job_id=job_id).get_within_timeframe(
            start_time=start_time, end_time=end_time
        )
        matching_job_ids = {snap.id for snap in jobs_list}

        self.assertGreater(len(matching_job_ids), 0)
        self.assertTrue(job_id in matching_job_ids)

    def test_get_within_timeframe_running_job(self):
        """A job that is still running has not ended before `end_time`."""
        obj_names = list(self._create_objects().keys())
        to_bck = self._create_bucket(prefix="timeframe-dst")
        start_time = datetime.now(timezone.utc) - timedelta(seconds=1)
        copy_job_ids = call_with_busy_retry(
            self.bucket.objects(obj_names=obj_names).copy, to_bck
        )
        job = self.client.job(job_id=copy_job_ids[0], job_kind=XACT_KIND_COPY_OBJECTS)

        # copy-listrange stays idle for a while before it finishes
        end_time = datetime.now(timezone.utc)
        running = [s.id for s in job.get_within_timeframe(start_time=start_time)]
        self.assertIn(job.job_id, running)
        with self.assertRaises(JobInfoNotFound):
            job.get_within_timeframe(start_time=start_time, end_time=end_time)
