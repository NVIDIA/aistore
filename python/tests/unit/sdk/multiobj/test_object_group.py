#
# SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
import unittest
from unittest.mock import Mock, patch, call

from tests.const import LARGE_FILE_SIZE, ETL_NAME, PREFIX_NAME
from tests.utils import cases

from aistore.sdk import Bucket
from aistore.sdk.const import (
    HTTP_METHOD_DELETE,
    ACT_DELETE_OBJECTS,
    ACT_EVICT_OBJECTS,
    HTTP_METHOD_POST,
    ACT_PREFETCH_OBJECTS,
    QPARAM_TID,
    ACT_COPY_OBJECTS,
    ACT_TRANSFORM_OBJECTS,
    ACT_ARCHIVE_OBJECTS,
    HTTP_METHOD_PUT,
)
from aistore.sdk.provider import Provider
from aistore.sdk.etl.etl_const import DEFAULT_ETL_TIMEOUT
from aistore.sdk.multiobj import ObjectGroup, ObjectRange
from aistore.sdk.types import Namespace, BucketModel, ArchiveMultiObj, Snode
from aistore.sdk.etl import ETLConfig


# pylint: disable=unused-variable,too-many-instance-attributes
# pylint: disable=too-many-public-methods
class TestObjectGroup(unittest.TestCase):
    def setUp(self) -> None:
        self.mock_bck = Mock()
        self.mock_bck.name = "mock-bucket"
        self.mock_bck.provider = "mock-bck-provider"
        self.mock_response_text = "Response Text"
        mock_response = Mock()
        mock_response.text = self.mock_response_text
        self.mock_bck.make_request.return_value = mock_response
        self.mock_bck_model = BucketModel(
            name=self.mock_bck.name, provider=self.mock_bck.provider
        )
        self.mock_bck.as_model.return_value = self.mock_bck_model
        self.mock_client = Mock()
        namespace = Namespace(name="ns-name", uuid="ns-id")
        self.dest_bucket = Bucket(
            client=self.mock_client, name="to-bucket", namespace=namespace
        )

        self.obj_names = ["obj-1", "obj-2"]
        self.object_group = ObjectGroup(self.mock_bck, obj_names=self.obj_names)
        self.expected_value = {}
        self.expected_value["objnames"] = self.obj_names

    def test_object_group_parameters(self):
        for selection in (
            {"obj_names": []},
            {"obj_template": ""},
            {"obj_range": ObjectRange("")},
        ):
            with self.subTest(selection=selection):
                with self.assertRaisesRegex(ValueError, "selection must not be empty"):
                    ObjectGroup(self.mock_bck, **selection)
        with self.assertRaises(TypeError):
            ObjectGroup(self.mock_bck, obj_range="")
        self.mock_bck.make_request.assert_not_called()

        obj_names = ["list", "of", "names"]
        obj_range = ObjectRange(prefix=PREFIX_NAME)
        obj_template = "prefix-{0..3}"
        with self.assertRaises(ValueError):
            ObjectGroup(
                self.mock_bck,
                obj_names=obj_names,
                obj_range=obj_range,
            )
        with self.assertRaises(ValueError):
            ObjectGroup(
                self.mock_bck,
                obj_names=obj_names,
                obj_template=obj_template,
            )
        with self.assertRaises(ValueError):
            ObjectGroup(
                self.mock_bck,
                obj_range=obj_range,
                obj_template=obj_template,
            )

    # pylint: disable=too-many-arguments, too-many-positional-arguments
    def object_group_test_helper(
        self,
        object_group_function,
        http_method,
        action,
        expected_value,
        expect_list=False,
        **kwargs,
    ):
        resp = object_group_function(**kwargs)
        if expect_list:
            # For copy and archive operations that return List[str]
            self.assertEqual([self.mock_response_text], resp)
        else:
            # For delete, evict, prefetch operations that return str
            self.assertEqual(self.mock_response_text, resp)
        self.mock_bck.make_request.assert_called_with(
            http_method,
            action,
            value=expected_value,
        )

    def test_delete_uses_original_names(self):
        self.obj_names.clear()
        self.object_group_test_helper(
            self.object_group.delete,
            HTTP_METHOD_DELETE,
            ACT_DELETE_OBJECTS,
            {"objnames": ["obj-1", "obj-2"]},
        )

    def test_delete(self):
        self.object_group_test_helper(
            self.object_group.delete,
            HTTP_METHOD_DELETE,
            ACT_DELETE_OBJECTS,
            self.expected_value,
        )

    def test_evict(self):
        self.object_group_test_helper(
            self.object_group.evict,
            HTTP_METHOD_DELETE,
            ACT_EVICT_OBJECTS,
            self.expected_value,
        )

    def test_prefetch(self):
        prefetch_expected_val = self.expected_value.copy()
        prefetch_expected_val["coer"] = False
        prefetch_expected_val["latest-ver"] = False
        prefetch_expected_val["num-workers"] = 3
        self.object_group_test_helper(
            self.object_group.prefetch,
            HTTP_METHOD_POST,
            ACT_PREFETCH_OBJECTS,
            prefetch_expected_val,
            num_workers=3,
        )

    def test_prefetch_with_blob_threshold(self):
        prefetch_expected_val = self.expected_value.copy()
        prefetch_expected_val["coer"] = False
        prefetch_expected_val["latest-ver"] = False
        blob_threshold_value = LARGE_FILE_SIZE
        prefetch_expected_val["blob-threshold"] = blob_threshold_value
        prefetch_expected_val["num-workers"] = 3

        self.object_group_test_helper(
            self.object_group.prefetch,
            HTTP_METHOD_POST,
            ACT_PREFETCH_OBJECTS,
            prefetch_expected_val,
            blob_threshold=blob_threshold_value,
            num_workers=3,
        )

    def test_prefetch_with_targets(self):
        prefetch_expected_val = self.expected_value.copy()
        prefetch_expected_val["coer"] = False
        prefetch_expected_val["latest-ver"] = False
        self.mock_bck.qparam = {"provider": "aws"}

        resp = self.object_group.prefetch(
            targets=["t1", Snode(daemon_id="t2", daemon_type="target")]
        )

        self.assertEqual(self.mock_response_text, resp)
        self.mock_bck.make_request.assert_called_with(
            HTTP_METHOD_POST,
            ACT_PREFETCH_OBJECTS,
            value=prefetch_expected_val,
            params={"provider": "aws", QPARAM_TID: ["t1", "t2"]},
        )

    def test_prefetch_targets_str(self):
        for targets in ("t1", ""):
            with self.assertRaises(TypeError):
                self.object_group.prefetch(targets=targets)
        self.mock_bck.make_request.assert_not_called()

    def test_copy(self):
        self.expected_value["prefix"] = ""
        self.expected_value["prepend"] = ""
        self.expected_value["dry_run"] = False
        self.expected_value["force"] = False
        self.expected_value["tobck"] = self.dest_bucket.as_model().model_dump()
        self.expected_value["coer"] = False
        self.expected_value["latest-ver"] = False
        self.expected_value["synchronize"] = False
        # Test default args
        self.object_group_test_helper(
            self.object_group.copy,
            HTTP_METHOD_POST,
            ACT_COPY_OBJECTS,
            self.expected_value,
            expect_list=True,
            to_bck=self.dest_bucket,
        )
        # Test provided optional args
        prepend_val = "new_prefix-"
        self.expected_value["prepend"] = prepend_val
        self.expected_value["force"] = True
        self.expected_value["dry_run"] = True
        self.expected_value["coer"] = True
        self.expected_value["latest-ver"] = False
        self.expected_value["synchronize"] = False
        self.expected_value["num-workers"] = 3

        self.object_group_test_helper(
            self.object_group.copy,
            HTTP_METHOD_POST,
            ACT_COPY_OBJECTS,
            self.expected_value,
            expect_list=True,
            to_bck=self.dest_bucket,
            prepend=prepend_val,
            force=True,
            dry_run=True,
            continue_on_error=True,
            num_workers=3,
        )

    @patch("aistore.sdk.multiobj.object_group.logging")
    def test_copy_dry_run(self, mock_logging):
        """Verify copy dry-run logs the compact object selection."""
        mock_logger = Mock()
        mock_logging.getLogger.return_value = mock_logger

        self.object_group.copy(to_bck=self.dest_bucket, dry_run=True)

        mock_logger.info.assert_called_once()
        self.assertEqual(
            {"objnames": self.obj_names}, mock_logger.info.call_args.args[-1]
        )

    @patch("aistore.sdk.multiobj.object_group.logging")
    def test_range_dry_run_does_not_expand_selection(self, mock_logging):
        """Verify range dry-runs log their template without enumerating names."""
        mock_logger = Mock()
        mock_logging.getLogger.return_value = mock_logger
        obj_range = ObjectRange(prefix="obj-", min_index=0, max_index=1_000_000)
        object_group = ObjectGroup(self.mock_bck, obj_range=obj_range)
        expected_selection = {"template": "obj-{0..1000000..1}"}

        with patch.object(
            ObjectRange,
            "__iter__",
            side_effect=AssertionError("dry-run expanded the object range"),
        ):
            object_group.copy(to_bck=self.dest_bucket, dry_run=True)
            object_group.transform(
                to_bck=self.dest_bucket, etl_name=ETL_NAME, dry_run=True
            )

        self.assertEqual(2, mock_logger.info.call_count)
        for log_call in mock_logger.info.call_args_list:
            self.assertEqual(expected_selection, log_call.args[-1])

    def test_transform(self):
        self.expected_value["prefix"] = ""
        self.expected_value["prepend"] = ""
        self.expected_value["dry_run"] = False
        self.expected_value["force"] = False
        self.expected_value["id"] = ETL_NAME
        self.expected_value["pipeline"] = None
        self.expected_value["request_timeout"] = DEFAULT_ETL_TIMEOUT
        self.expected_value["tobck"] = self.dest_bucket.as_model().model_dump()
        self.expected_value["coer"] = False
        self.expected_value["latest-ver"] = False
        self.expected_value["synchronize"] = False

        # Test default args
        self.object_group_test_helper(
            self.object_group.transform,
            HTTP_METHOD_POST,
            ACT_TRANSFORM_OBJECTS,
            self.expected_value,
            to_bck=self.dest_bucket,
            etl_name=ETL_NAME,
            etl_pipeline=None,
        )
        # Test provided optional args
        timeout = "30s"
        prepend_val = "new_prefix-"
        self.expected_value["coer"] = True
        self.expected_value["prepend"] = prepend_val
        self.expected_value["ext"] = {"wav": "flac"}
        self.expected_value["request_timeout"] = timeout
        self.expected_value["dry_run"] = True
        self.expected_value["force"] = True
        self.expected_value["num-workers"] = 3
        self.object_group_test_helper(
            self.object_group.transform,
            HTTP_METHOD_POST,
            ACT_TRANSFORM_OBJECTS,
            self.expected_value,
            to_bck=self.dest_bucket,
            prepend=prepend_val,
            ext={"wav": "flac"},
            etl_name=ETL_NAME,
            timeout=timeout,
            dry_run=True,
            force=True,
            continue_on_error=True,
            num_workers=3,
        )

    @patch("aistore.sdk.multiobj.object_group.logging")
    def test_transform_dry_run(self, mock_logging):
        """Verify transform dry-run logs the compact object selection."""
        mock_logger = Mock()
        mock_logging.getLogger.return_value = mock_logger

        self.object_group.transform(
            to_bck=self.dest_bucket, etl_name=ETL_NAME, dry_run=True
        )

        mock_logger.info.assert_called_once()
        self.assertEqual(
            {"objnames": self.obj_names}, mock_logger.info.call_args.args[-1]
        )

    def test_inspect(self):
        expected_value = self.expected_value.copy()
        expected_value["prefix"] = ""
        expected_value["prepend"] = ""
        expected_value["dry_run"] = True
        expected_value["force"] = False
        expected_value["id"] = ETL_NAME
        expected_value["pipeline"] = None
        expected_value["request_timeout"] = DEFAULT_ETL_TIMEOUT
        expected_value["coer"] = True
        expected_value["tobck"] = self.mock_bck_model.model_dump()
        expected_value["latest-ver"] = True
        expected_value["synchronize"] = False

        self.object_group_test_helper(
            self.object_group.inspect,
            HTTP_METHOD_POST,
            ACT_TRANSFORM_OBJECTS,
            expected_value,
            etl_name=ETL_NAME,
            latest=True,
        )

    def test_list_names(self):
        self.assertEqual(self.obj_names, self.object_group.list_names())

    def test_archive_default_params(self):
        archive_name = "test-arch"
        expected_value = ArchiveMultiObj(
            object_selection=self.expected_value,
            archive_name=archive_name,
            to_bck=self.mock_bck_model,
        ).as_dict()
        self.object_group_test_helper(
            self.object_group.archive,
            HTTP_METHOD_PUT,
            ACT_ARCHIVE_OBJECTS,
            expected_value=expected_value,
            expect_list=True,
            archive_name=archive_name,
        )

    def test_archive(self):
        archive_name = "test-arch"
        namespace = Namespace(name="ns-name", uuid="ns-id")
        to_bck = Bucket(
            client=self.mock_client,
            name="dest-bck-name",
            namespace=namespace,
            provider=Provider.AMAZON,
        )
        mime = "text"
        include_source = True
        allow_append = True
        continue_on_err = True
        expected_value = ArchiveMultiObj(
            object_selection=self.expected_value,
            archive_name=archive_name,
            to_bck=to_bck.as_model(),
            mime=mime,
            include_source_name=include_source,
            allow_append=allow_append,
            continue_on_err=continue_on_err,
        ).as_dict()
        self.object_group_test_helper(
            self.object_group.archive,
            HTTP_METHOD_PUT,
            ACT_ARCHIVE_OBJECTS,
            expected_value=expected_value,
            expect_list=True,
            archive_name=archive_name,
            to_bck=to_bck,
            mime=mime,
            include_source_name=include_source,
            allow_append=allow_append,
            continue_on_err=continue_on_err,
        )

    def test_list_urls(self):
        expected_obj_calls = []
        # Should create an object reference and get url for every object returned by listing
        for name in self.obj_names:
            expected_obj_calls.append(call(name))
            expected_obj_calls.append(call().get_url(etl=ETLConfig(name=ETL_NAME)))
        list(self.object_group.list_urls(etl=ETLConfig(name=ETL_NAME)))
        self.mock_bck.object.assert_has_calls(expected_obj_calls)

    def test_list_all_objects_iter(self):
        res = self.object_group.list_all_objects_iter(props=None)
        self.assertEqual(len(list(res)), len(self.obj_names))
        self.mock_bck.object.return_value.head.assert_not_called()

        res = self.object_group.list_all_objects_iter(props="checksum")
        self.assertEqual(len(list(res)), len(self.obj_names))
        self.mock_bck.object.return_value.head.assert_has_calls(
            [call("checksum"), call("checksum")]
        )

    def test_list_urls_prefix(self):
        """list_urls documents a prefix, so it has to narrow the group like its sibling."""
        self.assertEqual(
            len(list(self.object_group.list_urls(prefix="obj"))), len(self.obj_names)
        )
        self.assertEqual(len(list(self.object_group.list_urls(prefix="obj-1"))), 1)
        self.assertEqual(len(list(self.object_group.list_urls(prefix="ojb"))), 0)

    def test_prefixes(self):
        objs = list(self.object_group.list_all_objects_iter(prefix="obj"))
        self.assertEqual(len(objs), len(self.obj_names))

        objs = list(self.object_group.list_all_objects_iter(prefix="ojb"))
        self.assertEqual(len(objs), 0)

        objs = list(self.object_group.list_all_objects_iter(prefix="obj-1"))
        self.assertEqual(len(objs), 1)

    # pylint: disable=protected-access
    @cases(("uuid-1", ["uuid-1"]), ("uuid-1,uuid-2", ["uuid-1", "uuid-2"]))
    def test_parse_job_ids(self, case):
        job_ids, expected_result = case
        result = self.object_group._parse_job_ids(job_ids)
        self.assertEqual(result, expected_result)
