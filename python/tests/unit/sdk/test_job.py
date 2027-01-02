#
# SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock, patch, call
from aistore.sdk import Bucket
from aistore.sdk.const import (
    GO_ZERO_TIME,
    QPARAM_WHAT,
    QPARAM_FORCE,
    HTTP_METHOD_GET,
    HTTP_METHOD_PUT,
    WHAT_ONE_XACT_STATUS,
    URL_PATH_CLUSTER,
    ACT_START,
    ACT_XACT_STOP,
    WHAT_QUERY_XACT_STATS,
)
from aistore.sdk.errors import JobInfoNotFound, Timeout
from aistore.sdk.wait_result import WaitResult
from aistore.sdk.request_client import RequestClient
from aistore.sdk.types import (
    JobStatus,
    JobArgs,
    ActionMsg,
    JobSnap,
    AggregatedJobSnap,
)
from aistore.sdk.utils import probing_frequency
from aistore.sdk.job import Job
from aistore.sdk.xact_const import (
    XACT_KIND_BLOB_DL,
    XACT_KIND_DELETE_OBJECTS,
    XACT_KIND_DOWNLOAD,
    XACT_KIND_LRU,
    XACT_KIND_RESILVER,
)


# pylint: disable=unused-variable, too-many-public-methods
class TestJob(unittest.TestCase):
    def setUp(self):
        self.mock_client = Mock()
        self.job_id = "1234"
        self.job_kind = "test job"
        self.default_job = Job(self.mock_client)
        self.job = Job(self.mock_client, self.job_id, self.job_kind)

    def test_properties(self):
        self.assertEqual(self.job_id, self.job.job_id)
        self.assertEqual(self.job_kind, self.job.job_kind)

    def test_job_status(self):
        expected_request_val = JobArgs(id=self.job_id, kind=self.job_kind).as_dict()
        returned_status = JobStatus()
        self.mock_client.request_deserialize.return_value = returned_status

        res = self.job.status()

        self.assertEqual(returned_status, res)
        self.mock_client.request_deserialize.assert_called_with(
            HTTP_METHOD_GET,
            path=URL_PATH_CLUSTER,
            res_model=JobStatus,
            json=expected_request_val,
            params={QPARAM_WHAT: WHAT_ONE_XACT_STATUS},
        )

    def test_job_status_no_id(self):
        job_no_id = Job(self.mock_client)
        with self.assertRaises(ValueError):
            job_no_id.status()

    @patch("aistore.sdk.job.time.sleep")
    @patch("aistore.sdk.job.Job.status")
    def test_wait_default_params(self, mock_status, mock_sleep):
        timeout = 300
        frequency = probing_frequency(timeout)
        expected_status_calls = [
            call(),
            call(),
            call(),
        ]
        expected_sleep_calls = [call(frequency), call(frequency)]
        self.wait_exec_assert(
            self.default_job,
            mock_status,
            mock_sleep,
            expected_status_calls,
            expected_sleep_calls,
        )

    @patch("aistore.sdk.job.time.sleep")
    @patch("aistore.sdk.job.Job.status")
    def test_wait(self, mock_status, mock_sleep):
        timeout = 20
        frequency = probing_frequency(timeout)
        expected_status_calls = [call(), call(), call()]
        expected_sleep_calls = [call(frequency), call(frequency)]
        self.wait_exec_assert(
            self.job,
            mock_status,
            mock_sleep,
            expected_status_calls,
            expected_sleep_calls,
            timeout=timeout,
        )

    @patch("aistore.sdk.job.time.sleep")
    @patch("aistore.sdk.job.Job.status")
    # pylint: disable=unused-argument
    def test_wait_timeout(self, mock_status, mock_sleep):
        mock_status.return_value = JobStatus(end_time=0)

        with self.assertRaises(Timeout):
            self.job.wait()

    def test_wait_verbose_does_not_mutate_shared_logger(self):
        """Verify terminal waits gate logs without changing global logger state."""
        job = Job(self.mock_client, self.job_id, XACT_KIND_LRU)
        status = JobStatus(uuid=self.job_id, end_time=1)

        with (
            patch.object(job, "status", return_value=status),
            patch("aistore.sdk.job.logger") as mock_logger,
        ):
            original_disabled = object()
            mock_logger.disabled = original_disabled

            job.wait(verbose=False)

            self.assertIs(mock_logger.disabled, original_disabled)
            mock_logger.info.assert_not_called()
            mock_logger.error.assert_not_called()

            job.wait(verbose=True)

            self.assertIs(mock_logger.disabled, original_disabled)
            mock_logger.info.assert_called_once_with(
                "Job '%s' finished successfully", self.job_id
            )

    def test_wait_for_idle_verbose_does_not_mutate_shared_logger(self):
        """Verify idle waits gate logs without changing global logger state."""
        details = AggregatedJobSnap.model_validate(
            {"target": [JobSnap(id=self.job_id, is_idle=True)]}
        )

        with (
            patch.object(self.job, "get_details", side_effect=[details, details]),
            patch("aistore.sdk.job.time.sleep"),
            patch("aistore.sdk.job.logger") as mock_logger,
        ):
            original_disabled = object()
            mock_logger.disabled = original_disabled

            result = self.job.wait_for_idle(verbose=False)

            self.assertTrue(result.success)
            self.assertIs(mock_logger.disabled, original_disabled)
            mock_logger.info.assert_not_called()
            mock_logger.error.assert_not_called()

    #
    # Descriptor-aware wait() dispatch (mirrors Go `api.WaitForXaction`).
    #

    @patch("aistore.sdk.job.time.sleep")
    @patch("aistore.sdk.job.Job.status")
    def test_wait_dispatch_terminal_for_non_idle_kind(self, mock_status, mock_sleep):
        # `delete-listrange` is non-idle in `xact.Table` -> terminal path.
        job = Job(
            self.mock_client, job_id=self.job_id, job_kind=XACT_KIND_DELETE_OBJECTS
        )
        mock_status.side_effect = [
            JobStatus(end_time=0),
            JobStatus(end_time=1),
        ]

        result = job.wait(timeout=20)

        self.assertTrue(result.success)
        # Uses Job.status() (terminal path), NOT get_details/request_deserialize.
        self.assertEqual(2, mock_status.call_count)
        self.mock_client.request_deserialize.assert_not_called()
        mock_sleep.assert_called()

    @patch("aistore.sdk.job.time.sleep")
    @patch("aistore.sdk.job.Job.status")
    def test_wait_dispatch_idle_for_idle_kind(self, mock_status, mock_sleep):
        # `download` is an idle kind -> snaps path via `_wait_for_condition`.
        job = Job(self.mock_client, job_id=self.job_id, job_kind=XACT_KIND_DOWNLOAD)
        snap_running = JobSnap(id=self.job_id, is_idle=False)
        snap_idle = JobSnap(id=self.job_id, is_idle=True)
        idle = AggregatedJobSnap.model_validate({"d1": [snap_idle], "d2": [snap_idle]})
        self.mock_client.request_deserialize.side_effect = [
            AggregatedJobSnap.model_validate(
                {"d1": [snap_running], "d2": [snap_running]}
            ),
            idle,
            idle,
        ]

        result = job.wait(timeout=20)

        self.assertTrue(result.success)
        # Uses snaps endpoint (WHAT_QUERY_XACT_STATS), NOT Job.status().
        mock_status.assert_not_called()
        # running, idle, idle -> idle must hold for 2 consecutive polls
        self.assertEqual(3, self.mock_client.request_deserialize.call_count)
        called_kwargs = self.mock_client.request_deserialize.call_args.kwargs
        self.assertEqual(called_kwargs["params"], {QPARAM_WHAT: WHAT_QUERY_XACT_STATS})
        self.assertEqual(called_kwargs["res_model"], AggregatedJobSnap)
        mock_sleep.assert_called()

    @patch("aistore.sdk.job.Job.status")
    def test_wait_dispatch_single_target_non_ic_kinds_use_snapshots(self, mock_status):
        for kind in (XACT_KIND_BLOB_DL, XACT_KIND_RESILVER):
            with self.subTest(kind=kind):
                job = Job(self.mock_client, job_id=self.job_id, job_kind=kind)
                self.mock_client.request_deserialize.return_value = (
                    AggregatedJobSnap.model_validate(
                        {
                            "target": [
                                JobSnap(
                                    id=self.job_id,
                                    end_time="2024-01-01T00:00:00Z",
                                )
                            ]
                        }
                    )
                )

                result = job.wait(timeout=20)

                self.assertTrue(result.success)
                mock_status.assert_not_called()
                called_kwargs = self.mock_client.request_deserialize.call_args.kwargs
                self.assertEqual(
                    called_kwargs["params"], {QPARAM_WHAT: WHAT_QUERY_XACT_STATS}
                )
                self.assertEqual(called_kwargs["res_model"], AggregatedJobSnap)
                self.mock_client.reset_mock()

    @patch("aistore.sdk.job.time.sleep", Mock())
    def test_wait_idle_requires_two_consecutive(self):
        # A single idle poll is not enough, and an interleaved running poll
        # resets the streak -- done only after 2 consecutive idle polls
        # (mirrors Go's numConsecutiveIdle).
        job = Job(self.mock_client, job_id=self.job_id, job_kind=XACT_KIND_DOWNLOAD)
        running = AggregatedJobSnap.model_validate(
            {"d1": [JobSnap(id=self.job_id, is_idle=False)]}
        )
        idle = AggregatedJobSnap.model_validate(
            {"d1": [JobSnap(id=self.job_id, is_idle=True)]}
        )
        self.mock_client.request_deserialize.side_effect = [idle, running, idle, idle]

        result = job.wait(timeout=20)

        self.assertTrue(result.success)
        # idle, (reset), idle, idle -> 4 polls before completing
        self.assertEqual(4, self.mock_client.request_deserialize.call_count)

    @patch("aistore.sdk.job.Job.status")
    def test_wait_no_kind_resolves_then_terminal(self, mock_status):
        # Empty kind: wait() resolves the kind by id; a terminal kind (lru)
        # then follows the status path.
        job = Job(self.mock_client, job_id=self.job_id, job_kind="")
        self.mock_client.request_deserialize.return_value = (
            AggregatedJobSnap.model_validate(
                {"d1": [JobSnap(id=self.job_id, kind=XACT_KIND_LRU)]}
            )
        )
        mock_status.side_effect = [JobStatus(end_time=1)]

        result = job.wait(timeout=20)

        self.assertTrue(result.success)
        self.assertEqual(XACT_KIND_LRU, job.job_kind)  # resolved + cached
        mock_status.assert_called_once()

    @patch("aistore.sdk.job.time.sleep", Mock())
    def test_wait_no_kind_resolves_idle(self):
        # Empty kind: wait() resolves an idle kind (download) and dispatches
        # via the snaps/idle path.
        job = Job(self.mock_client, job_id=self.job_id, job_kind="")
        idle = AggregatedJobSnap.model_validate(
            {"d1": [JobSnap(id=self.job_id, kind=XACT_KIND_DOWNLOAD, is_idle=True)]}
        )
        self.mock_client.request_deserialize.side_effect = [
            AggregatedJobSnap.model_validate(
                {"d1": [JobSnap(id=self.job_id, kind=XACT_KIND_DOWNLOAD)]}
            ),  # _resolve_kind
            idle,  # idle poll 1
            idle,  # idle poll 2 (idle must hold for 2 consecutive polls)
        ]

        result = job.wait(timeout=20)

        self.assertTrue(result.success)
        self.assertEqual(XACT_KIND_DOWNLOAD, job.job_kind)
        self.assertEqual(3, self.mock_client.request_deserialize.call_count)

    def test_wait_no_kind_not_found(self):
        # Empty kind and id not found -> JobInfoNotFound.
        job = Job(self.mock_client, job_id=self.job_id, job_kind="")
        self.mock_client.request_deserialize.return_value = (
            AggregatedJobSnap.model_validate({})
        )

        with self.assertRaises(JobInfoNotFound):
            job.wait(timeout=20)

    @patch("aistore.sdk.job.time.sleep")
    @patch("aistore.sdk.job.Job.status")
    def test_wait_dispatch_unknown_kind_uses_terminal(self, mock_status, mock_sleep):
        # Unknown kind -> SDK falls back to terminal (does not raise).
        job = Job(self.mock_client, job_id=self.job_id, job_kind="future-xaction-kind")
        mock_status.side_effect = [JobStatus(end_time=1)]

        result = job.wait(timeout=20)

        self.assertTrue(result.success)
        self.assertEqual(1, mock_status.call_count)
        self.mock_client.request_deserialize.assert_not_called()
        mock_sleep.assert_not_called()

    @patch("aistore.sdk.job.time.sleep", Mock())
    def test_wait_dispatch_idle_kind_timeout(self):
        # Idle kind that never reaches idle -> Timeout via snaps path.
        job = Job(self.mock_client, job_id=self.job_id, job_kind=XACT_KIND_DOWNLOAD)
        never_idle = AggregatedJobSnap.model_validate(
            {"d1": [JobSnap(id=self.job_id, is_idle=False)]}
        )
        self.mock_client.request_deserialize.return_value = never_idle

        with self.assertRaises(Timeout):
            job.wait(timeout=1)

    @patch("aistore.sdk.job.time.sleep", Mock())
    def test_wait_dispatch_idle_kind_aborted_single_target(self):
        # Idle kind: wait() returns as soon as ANY target reports aborted,
        # without requiring all targets to converge.
        job = Job(self.mock_client, job_id=self.job_id, job_kind=XACT_KIND_DOWNLOAD)
        aborted_mix = AggregatedJobSnap.model_validate(
            {
                "d1": [JobSnap(id=self.job_id, aborted=True, abort_err="user abort")],
                "d2": [JobSnap(id=self.job_id, is_idle=False)],
            }
        )
        self.mock_client.request_deserialize.return_value = aborted_mix

        result = job.wait(timeout=20)

        self.assertFalse(result.success)
        self.assertEqual("user abort", result.error)
        # Returned on the first snaps poll; did not wait for d2.
        self.assertEqual(1, self.mock_client.request_deserialize.call_count)

    @patch("aistore.sdk.job.time.sleep", Mock())
    def test_wait_dispatch_terminal_kind_lru(self):
        # `lru` is non-idle -> terminal path, same as default `wait()`.
        job = Job(self.mock_client, job_id=self.job_id, job_kind=XACT_KIND_LRU)
        with patch("aistore.sdk.job.Job.status") as mock_status:
            mock_status.side_effect = [JobStatus(end_time=1)]
            result = job.wait(timeout=20)
            self.assertTrue(result.success)
            mock_status.assert_called_once()
        self.mock_client.request_deserialize.assert_not_called()

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def wait_exec_assert(
        self,
        job,
        mock_status,
        mock_sleep,
        expected_status_calls,
        expected_sleep_calls,
        **kwargs,
    ):
        mock_status.side_effect = [
            JobStatus(end_time=0),
            JobStatus(end_time=0),
            JobStatus(end_time=1),
        ]

        result = job.wait(**kwargs)
        self.assertTrue(result.success)
        self.assertIsInstance(result, WaitResult)

        mock_status.assert_has_calls(expected_status_calls)
        mock_sleep.assert_has_calls(expected_sleep_calls)
        self.assertEqual(3, mock_status.call_count)
        self.assertEqual(2, mock_sleep.call_count)

    @patch("aistore.sdk.job.time.sleep")
    def test_wait_for_idle(self, mock_sleep):
        snap_other_job_idle = JobSnap(id="other_id", is_idle=True)
        snap_job_running = JobSnap(id=self.job_id, is_idle=False)
        snap_job_idle = JobSnap(id=self.job_id, is_idle=True)
        self.mock_client.request_deserialize.side_effect = [
            AggregatedJobSnap.model_validate(
                {
                    "d1": [snap_other_job_idle, snap_job_running],
                    "d2": [snap_job_running],
                }
            ),
            AggregatedJobSnap.model_validate(
                {"d1": [snap_job_running], "d2": [snap_job_idle]}
            ),
            AggregatedJobSnap.model_validate(
                {"d1": [snap_job_idle], "d2": [snap_job_idle]}
            ),
            AggregatedJobSnap.model_validate(
                {"d1": [snap_job_idle], "d2": [snap_job_idle]}
            ),
        ]
        timeout = 20
        frequency = probing_frequency(timeout)
        expected_request_val = JobArgs(id=self.job_id, kind=self.job_kind).as_dict()
        expected_request_params = {QPARAM_WHAT: WHAT_QUERY_XACT_STATS}
        expected_call = call(
            HTTP_METHOD_GET,
            path=URL_PATH_CLUSTER,
            json=expected_request_val,
            params=expected_request_params,
            res_model=AggregatedJobSnap,
        )

        expected_client_requests = [expected_call for _ in range(2)]
        expected_sleep_calls = [call(frequency), call(frequency), call(frequency)]

        result = self.job.wait_for_idle(timeout=timeout)
        self.assertTrue(result.success)
        self.assertIsInstance(result, WaitResult)
        self.mock_client.request_deserialize.assert_has_calls(expected_client_requests)
        mock_sleep.assert_has_calls(expected_sleep_calls)
        self.assertEqual(4, self.mock_client.request_deserialize.call_count)
        self.assertEqual(3, mock_sleep.call_count)

    @patch("aistore.sdk.job.time.sleep")
    # pylint: disable=unused-argument
    def test_wait_for_idle_timeout(self, mock_sleep):
        res = AggregatedJobSnap.model_validate(
            {
                "d1": [JobSnap(id=self.job_id, is_idle=True)],
                "d2": [JobSnap(id=self.job_id, is_idle=False)],
            }
        )
        self.mock_client.request_deserialize.return_value = res
        with self.assertRaises(Timeout):
            self.job.wait_for_idle()

    @patch("aistore.sdk.job.time.sleep")
    # pylint: disable=unused-argument
    def test_wait_for_idle_no_snapshots(self, mock_sleep):
        res = AggregatedJobSnap.model_validate({})
        self.mock_client.request_deserialize.return_value = res
        with self.assertRaises(Timeout):
            self.job.wait_for_idle()

    @patch("aistore.sdk.job.time.sleep")
    # pylint: disable=unused-argument
    def test_wait_for_idle_no_job_in_snapshots(self, mock_sleep):
        res = AggregatedJobSnap.model_validate(
            {
                "d1": [JobSnap(id="1"), JobSnap(id="2")],
                "d2": [JobSnap(id="2")],
            }
        )
        self.mock_client.request_deserialize.return_value = res
        with self.assertRaises(Timeout):
            self.job.wait_for_idle()

    def test_job_start_single_bucket(self):
        daemon_id = "daemon id"
        bucket = Bucket(
            client=Mock(RequestClient),
            name="single bucket",
        )
        expected_json = JobArgs(
            kind=self.job_kind, daemon_id=daemon_id, bucket=bucket.as_model()
        ).as_dict()
        self.job_start_exec_assert(
            self.job,
            expected_json,
            {QPARAM_FORCE: "true"},
            daemon_id=daemon_id,
            force=True,
            buckets=[bucket],
        )

    def test_job_start_bucket_list(self):
        daemon_id = "daemon id"
        buckets = [
            Bucket(
                client=Mock(RequestClient),
                name="first bucket",
            ),
            Bucket(
                client=Mock(RequestClient),
                name="second bucket",
            ),
        ]
        expected_json = JobArgs(
            kind=self.job_kind,
            daemon_id=daemon_id,
            buckets=[bucket.as_model() for bucket in buckets],
        ).as_dict()
        self.job_start_exec_assert(
            self.job,
            expected_json,
            {QPARAM_FORCE: "true"},
            daemon_id=daemon_id,
            force=True,
            buckets=buckets,
        )

    def test_job_start_default_params(self):
        expected_act_value = JobArgs().as_dict()
        self.job_start_exec_assert(self.default_job, expected_act_value, {})

    def job_start_exec_assert(self, job, expected_json, expected_params, **kwargs):
        expected_action = ActionMsg(action=ACT_START, value=expected_json).model_dump()
        response_txt = "response"
        response = Mock()
        response.text = response_txt
        self.mock_client.request.return_value = response
        res = job.start(**kwargs)
        self.assertEqual(response_txt, res)
        self.mock_client.request.assert_called_with(
            HTTP_METHOD_PUT,
            path=URL_PATH_CLUSTER,
            json=expected_action,
            params=expected_params,
        )

    def test_job_abort(self):
        # abort issues an `xstop` ActionMsg scoped by id+kind (mirrors
        # Go api.AbortXaction).
        expected_action = ActionMsg(
            action=ACT_XACT_STOP,
            value=JobArgs(id=self.job_id, kind=self.job_kind).as_dict(),
        ).model_dump()

        self.job.abort()

        self.mock_client.request.assert_called_with(
            HTTP_METHOD_PUT,
            path=URL_PATH_CLUSTER,
            json=expected_action,
        )

    def test_job_abort_requires_id_or_kind(self):
        # A job with neither id nor kind cannot be scoped -> ValueError.
        with self.assertRaises(ValueError):
            self.default_job.abort()
        self.mock_client.request.assert_not_called()

    @patch("aistore.sdk.job.time.sleep", Mock())
    def test_wait_single_node_finishes_successfully(self):
        finished_snapshot = AggregatedJobSnap.model_validate(
            {
                "key": [
                    JobSnap(
                        id=self.job_id,
                        is_idle=True,
                        end_time="2024-01-01T00:00:00Z",
                        aborted=False,
                    )
                ]
            }
        )
        self.mock_client.request_deserialize.return_value = finished_snapshot

        result = self.job.wait_single_node()
        self.assertTrue(result.success)
        self.assertIsInstance(result, WaitResult)
        self.assertIsNotNone(result.end_time)
        self.mock_client.request_deserialize.assert_called()
        self.assertEqual(self.mock_client.request_deserialize.call_count, 1)

    @patch("aistore.sdk.job.time.sleep", Mock())
    def test_wait_single_node_is_aborted(self):
        aborted_snapshot = AggregatedJobSnap.model_validate(
            {
                "key": [
                    JobSnap(
                        id=self.job_id,
                        is_idle=True,
                        end_time="2024-01-01T00:00:00Z",
                        aborted=True,
                    )
                ]
            }
        )
        self.mock_client.request_deserialize.return_value = aborted_snapshot

        result = self.job.wait_single_node()
        self.assertFalse(result.success)
        self.assertIsInstance(result, WaitResult)
        self.mock_client.request_deserialize.assert_called()

    @patch("aistore.sdk.job.time.sleep", Mock())
    def test_wait_single_node_timeout(self):
        ongoing_snapshots = AggregatedJobSnap.model_validate(
            {
                "key": [
                    JobSnap(
                        id=self.job_id,
                        is_idle=False,
                        end_time=GO_ZERO_TIME,
                        aborted=False,
                    )
                ]
            }
        )
        self.mock_client.request_deserialize.return_value = ongoing_snapshots

        with self.assertRaises(Timeout):
            self.job.wait_single_node()

    def test_get_within_timeframe_found_jobs(self):
        start_time = datetime.now(timezone.utc) - timedelta(days=1)
        end_time = datetime.now(timezone.utc)

        mock_snapshots = [
            JobSnap(
                id="1234",
                kind="test job",
                start_time=(start_time.isoformat()),
                end_time=(end_time.isoformat()),
                aborted=False,
                is_idle=True,
            )
        ]
        self.mock_client.request_deserialize.return_value = (
            AggregatedJobSnap.model_validate({"key": mock_snapshots})
        )

        found_jobs = self.job.get_within_timeframe(start_time, end_time)

        self.assertEqual(len(found_jobs), len(mock_snapshots))
        for found_job, expected_snapshot in zip(found_jobs, mock_snapshots):
            self.assertEqual(found_job.id, expected_snapshot.id)
            self.assertEqual(found_job.start_time, expected_snapshot.start_time)
            self.assertEqual(found_job.end_time, expected_snapshot.end_time)

    def test_get_within_timeframe_running_job(self):
        start_time = datetime.now(timezone.utc) - timedelta(days=1)
        end_time = datetime.now(timezone.utc)

        for running_end_time in (GO_ZERO_TIME, ""):
            with self.subTest(end_time=running_end_time):
                running = JobSnap(
                    id="1234",
                    kind="test job",
                    start_time=start_time.isoformat(),
                    end_time=running_end_time,
                )
                self.mock_client.request_deserialize.return_value = (
                    AggregatedJobSnap.model_validate({"key": [running]})
                )

                found_jobs = self.job.get_within_timeframe(start_time)
                self.assertEqual(["1234"], [snap.id for snap in found_jobs])
                with self.assertRaises(JobInfoNotFound):
                    self.job.get_within_timeframe(start_time, end_time)

    def test_get_within_timeframe_no_jobs_found(self):
        start_time = datetime.now(timezone.utc) - timedelta(days=1)
        end_time = datetime.now(timezone.utc)
        self.mock_client.request_deserialize.return_value = (
            AggregatedJobSnap.model_validate({})
        )
        with self.assertRaises(JobInfoNotFound):
            self.job.get_within_timeframe(start_time, end_time)

    def test_get_details(self):
        mock_snapshot = JobSnap(
            id="1234",
            kind="test job",
            start_time="2024-01-01T00:00:00Z",
            end_time="2024-01-02T00:00:00Z",
            aborted=False,
            is_idle=True,
        )
        self.mock_client.request_deserialize.return_value = (
            AggregatedJobSnap.model_validate(
                {"target1": [mock_snapshot], "target2": [mock_snapshot]}
            )
        )

        details = self.job.get_details()

        self.assertEqual(len(details.root.keys()), 2)
        for target, snapshots in details.root.items():
            self.assertIn(target, ["target1", "target2"])
            for snapshot in snapshots:
                self.assertEqual(snapshot.id, mock_snapshot.id)
                self.assertEqual(snapshot.kind, mock_snapshot.kind)
                self.assertEqual(snapshot.start_time, mock_snapshot.start_time)
                self.assertEqual(snapshot.end_time, mock_snapshot.end_time)
                self.assertEqual(snapshot.aborted, mock_snapshot.aborted)
                self.assertEqual(snapshot.is_idle, mock_snapshot.is_idle)

    def test_get_total_time_completed(self):
        snapshot1 = JobSnap(
            start_time="2025-03-10T00:00:00.000000000Z",
            end_time="2025-03-11T00:00:00.000000000Z",
        )
        snapshot2 = JobSnap(
            start_time="2025-03-10T00:00:00.000000000Z",
            end_time="2025-03-12T00:00:00.000000000Z",
        )
        self.mock_client.request_deserialize.return_value = (
            AggregatedJobSnap.model_validate(
                {"target1": [snapshot1], "target2": [snapshot2]}
            )
        )

        total_time = self.job.get_total_time()

        self.assertEqual(total_time, timedelta(days=2))

    def test_get_total_time_running(self):
        snapshot1 = JobSnap(
            start_time="2025-03-10T00:00:00.000000000Z",
            end_time="2025-03-11T00:00:00.000000000Z",
        )
        snapshot2 = JobSnap(
            start_time="2025-03-10T00:00:00.000000000Z",
            # end_time is not set, job is still running
        )
        for end_time in ("", GO_ZERO_TIME):
            with self.subTest(end_time=end_time):
                snapshot2.end_time = end_time
                self.mock_client.request_deserialize.return_value = (
                    AggregatedJobSnap.model_validate(
                        {"target1": [snapshot1], "target2": [snapshot2]}
                    )
                )
                self.assertIsNone(self.job.get_total_time())
