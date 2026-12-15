#
# SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

"""Unit tests for the aistore.sdk.obj.object.Object helper class.

This suite validates Object behavior including reader/writer operations, URL
building, custom metadata handling, and promotion/blob-download helpers. It is
intended to exercise the public API surface thoroughly using mocks only—no
network traffic or AIS cluster is required.
"""

import unittest
from unittest.mock import Mock, patch, mock_open
from json import dumps as json_dumps

from requests import Response
from requests.structures import CaseInsensitiveDict
from urllib3 import HTTPResponse
from aistore.sdk.provider import Provider
from aistore.sdk.blob_download_config import BlobDownloadConfig
from aistore.sdk.const import (
    HTTP_METHOD_HEAD,
    HTTP_METHOD_PATCH,
    QPARAM_ARCHPATH,
    QPARAM_ARCHREGX,
    QPARAM_ARCHMODE,
    HEADER_CONTENT_LENGTH,
    QPARAM_ETL_NAME,
    QPARAM_ETL_ARGS,
    QPARAM_ETL_PIPELINE,
    QPARAM_OBJ_APPEND,
    QPARAM_OBJ_APPEND_HANDLE,
    QPARAM_OBJ_TO,
    QPARAM_NEW_CUSTOM,
    HTTP_METHOD_PUT,
    HTTP_METHOD_DELETE,
    HEADER_RANGE,
    HEADER_OBJECT_APPEND_HANDLE,
    HTTP_METHOD_POST,
    ACT_PROMOTE,
    ACT_BLOB_DOWNLOAD,
    URL_PATH_OBJECTS,
    HEADER_OBJECT_BLOB_DOWNLOAD,
    HEADER_OBJECT_BLOB_CHUNK_SIZE,
    HEADER_OBJECT_BLOB_WORKERS,
    HEADER_OBJECT_BLOB_READ_TIMEOUT,
    HEADER_OBJECT_BLOB_THRESHOLD,
    AIS_CUSTOM_MD,
    AIS_VERSION,
    AIS_LOCATION,
    AIS_MIRROR_PATHS,
    AIS_MIRROR_COPIES,
    AIS_PRESENT,
    QPARAM_LATEST,
    QPARAM_PROPS,
    QPARAM_SYNC,
)
from aistore.sdk.obj.object import (
    Object,
    BucketDetails,
)  # pylint: disable=protected-access
from aistore.sdk.obj.object_client import ObjectClient
from aistore.sdk.obj.object_reader import ObjectReader
from aistore.sdk.archive_config import ArchiveMode, ArchiveConfig
from aistore.sdk.etl import ETLConfig
from aistore.sdk.etl.etl import Etl
from aistore.sdk.obj.object_attributes import ObjectAttributes
from aistore.sdk.obj.object_props import ObjectProps
from aistore.sdk.types import (
    ActionMsg,
    BlobMsg,
    PromoteAPIArgs,
    BucketEntry,
)
from tests.const import SMALL_FILE_SIZE, ETL_NAME
from tests.utils import cases

BCK_NAME = "bucket_name"
OBJ_NAME = "object_name"
DEST_BCK_NAME = "dest-bucket"
REQUEST_PATH = f"{URL_PATH_OBJECTS}/{BCK_NAME}/{OBJ_NAME}"


# pylint: disable=unused-variable, too-many-locals, too-many-public-methods, no-value-for-parameter
class TestObject(unittest.TestCase):
    """Comprehensive unit tests for ``aistore.sdk.obj.object.Object``."""

    def setUp(self) -> None:
        self.mock_client = Mock()
        self.bck_qparams = {"propkey": "propval"}
        self.bucket_details = BucketDetails(
            BCK_NAME, "ais", self.bck_qparams, f"ais/@#/{BCK_NAME}/"
        )
        self.mock_writer = Mock()
        self.expected_params = self.bck_qparams
        self.mock_client.request.return_value = Mock(headers=CaseInsensitiveDict())
        self.object = Object(self.mock_client, self.bucket_details, OBJ_NAME)

    def test_properties(self):
        self.assertEqual(BCK_NAME, self.object.bucket_name)
        self.assertEqual("ais", self.object.bucket_provider)
        self.assertEqual(self.bck_qparams, self.object.query_params)
        self.assertEqual(OBJ_NAME, self.object.name)
        self.assertIsNone(self.object.props_cached)
        self.assertIsInstance(self.object.props, ObjectProps)

    def test_props_with_repeated_custom_metadata(self):
        response = self.mock_client.request.return_value
        response.raw = HTTPResponse(headers={AIS_VERSION: "original"})
        response.raw.headers.add(AIS_CUSTOM_MD, "places=Portland, Oregon")
        response.raw.headers.add(AIS_CUSTOM_MD, "note=a, b=c")
        response.headers = CaseInsensitiveDict(response.raw.headers)
        response.headers[AIS_VERSION] = "updated"
        response.headers[HEADER_CONTENT_LENGTH] = 5

        props = self.object.props
        self.assertEqual(
            props.custom_metadata, {"places": "Portland, Oregon", "note": "a, b=c"}
        )
        self.assertEqual(props.obj_version, "updated")
        self.assertEqual(props.size, 5)

        response.headers[AIS_CUSTOM_MD] = "tag=replaced"
        self.assertEqual(self.object.props.custom_metadata, {"tag": "replaced"})

    def test_head(self):
        self.assertFalse(hasattr(self.object, "head_v2"))
        attributes = self.object.head()

        self.mock_client.request.assert_called_with(
            HTTP_METHOD_HEAD,
            path=REQUEST_PATH,
            params={**self.expected_params, QPARAM_PROPS: "name,size"},
        )
        self.assertIs(attributes, self.object.props_cached)
        self.assertEqual(BCK_NAME, attributes.bucket_name)
        self.assertEqual("ais", attributes.bucket_provider)
        self.assertEqual(OBJ_NAME, attributes.name)

    def test_get_default_params(self):
        self.get_exec_assert()

    @cases(
        {"config": None, "headers": {}},
        {
            "config": BlobDownloadConfig(),
            "headers": {HEADER_OBJECT_BLOB_DOWNLOAD: "true"},
        },
        {
            "config": BlobDownloadConfig("1MiB", "4"),
            "headers": {
                HEADER_OBJECT_BLOB_DOWNLOAD: "true",
                HEADER_OBJECT_BLOB_CHUNK_SIZE: "1MiB",
                HEADER_OBJECT_BLOB_WORKERS: "4",
            },
        },
        {
            "config": BlobDownloadConfig(threshold=0),
            "headers": {HEADER_OBJECT_BLOB_THRESHOLD: "0"},
        },
        {
            "config": BlobDownloadConfig(threshold=128 * 1024),
            "headers": {HEADER_OBJECT_BLOB_THRESHOLD: "131072"},
        },
        {
            "config": BlobDownloadConfig(
                threshold=128 * 1024,
                chunk_size="1MiB",
                num_workers="4",
                read_timeout="30s",
            ),
            "headers": {
                HEADER_OBJECT_BLOB_CHUNK_SIZE: "1MiB",
                HEADER_OBJECT_BLOB_WORKERS: "4",
                HEADER_OBJECT_BLOB_READ_TIMEOUT: "30s",
                HEADER_OBJECT_BLOB_THRESHOLD: "131072",
            },
        },
    )
    def test_get_blob_download_config(self, case):
        self.get_exec_assert(
            blob_download_config=case["config"],
            expected_headers=case["headers"],
        )

    @cases(-1, 1.5, "1024", True, False)
    def test_blob_download_config_threshold_invalid(self, threshold):
        with self.assertRaisesRegex(ValueError, "non-negative integer"):
            BlobDownloadConfig(threshold=threshold)

    @cases(
        {"blob_config": BlobDownloadConfig(chunk_size="4mb", num_workers="10")},
        {"byte_range": "bytes=100-200", "byte_range_tuple": (100, 200)},
        {"byte_range": "bytes=500-", "byte_range_tuple": (500, None)},
        {"byte_range": "bytes=-300", "byte_range_tuple": (None, 300)},
    )
    def test_get(self, case):
        archpath_param = "archpath"
        self.expected_params[QPARAM_ARCHPATH] = archpath_param
        self.expected_params[QPARAM_ARCHREGX] = ""
        self.expected_params[QPARAM_ARCHMODE] = None
        self.expected_params[QPARAM_ETL_NAME] = ETL_NAME
        self.expected_params[QPARAM_ETL_ARGS] = '{"key":"value"}'

        archive_config = ArchiveConfig(archpath=archpath_param)

        blob_config = case.get("blob_config", None)
        byte_range = case.get("byte_range", None)
        byte_range_tuple = case.get("byte_range_tuple", (None, None))

        expected_headers = self.get_expected_headers({}, blob_config, byte_range)

        self.get_exec_assert(
            archive_config=archive_config,
            chunk_size=3,
            etl=ETLConfig(ETL_NAME, {"key": "value"}),
            writer=self.mock_writer,
            blob_download_config=blob_config,
            byte_range=byte_range,
            expected_byte_range_tuple=byte_range_tuple,
            expected_headers=expected_headers,
        )

    def test_get_archregex(self):
        regex = "regex"
        mode = ArchiveMode.PREFIX
        self.expected_params[QPARAM_ARCHPATH] = ""
        self.expected_params[QPARAM_ARCHREGX] = regex
        self.expected_params[QPARAM_ARCHMODE] = mode.value
        archive_config = ArchiveConfig(regex=regex, mode=mode)
        self.get_exec_assert(archive_config=archive_config)

    @cases(
        ({}, True),
        ({"archive_config": ArchiveConfig()}, True),
        ({"archive_config": ArchiveConfig(archpath="dir/file.txt")}, False),
        (
            {"archive_config": ArchiveConfig(regex="log", mode=ArchiveMode.SUFFIX)},
            False,
        ),
        ({"etl": ETLConfig(ETL_NAME)}, False),
        ({"byte_range": "bytes=-500"}, False),
    )
    def test_get_reader_offset_support(self, case):
        """A reader refuses an offset for the request shapes a target will not serve."""
        kwargs, expected = case

        reader = self.object.get_reader(**kwargs)

        # pylint: disable-next=protected-access
        client = reader._object_client
        with patch.object(ObjectClient, "head", return_value=Mock(present=True)):
            self.assertEqual(expected, client.can_get_at_offset())

    def test_get_direct(self):
        self.get_exec_assert(
            direct=True, expected_uname=f"{self.bucket_details.path}{OBJ_NAME}"
        )

    def test_get_parallel_uses_proxy(self):
        self.get_exec_assert(num_workers=4)

    @patch("aistore.sdk.obj.object.ObjectReader")
    @patch("aistore.sdk.obj.object.ObjectClient")
    def get_exec_assert(self, mock_obj_client, mock_obj_reader, **kwargs):
        mock_obj_client_instance = Mock(spec=ObjectClient)
        mock_obj_client.return_value = mock_obj_client_instance
        mock_obj_reader.return_value = Mock(spec=ObjectReader)

        expected_headers = kwargs.pop("expected_headers", {})
        expected_byte_range_tuple = kwargs.pop(
            "expected_byte_range_tuple", (None, None)
        )
        expected_chunk_size = kwargs.get("chunk_size", None)
        expected_num_workers = kwargs.get("num_workers", None)
        expected_uname = kwargs.pop("expected_uname", None)

        res = self.object.get_reader(**kwargs)

        self.assertIsInstance(res, ObjectReader)

        mock_obj_client.assert_called_with(
            request_client=self.mock_client,
            path=REQUEST_PATH,
            params=self.expected_params,
            headers=expected_headers,
            byte_range=expected_byte_range_tuple,
            uname=expected_uname,
        )

        mock_obj_reader.assert_called_with(
            object_client=mock_obj_client_instance,
            chunk_size=expected_chunk_size,
            num_workers=expected_num_workers,
        )
        if "writer" in kwargs:
            self.mock_writer.writelines.assert_called_with(res)

    @staticmethod
    def get_expected_headers(initial_headers, blob_config=None, byte_range=None):
        expected_headers = initial_headers.copy()
        if blob_config:
            blob_chunk_size = blob_config.chunk_size
            blob_workers = blob_config.num_workers
            if blob_chunk_size or blob_workers:
                expected_headers[HEADER_OBJECT_BLOB_DOWNLOAD] = "true"
            if blob_chunk_size:
                expected_headers[HEADER_OBJECT_BLOB_CHUNK_SIZE] = blob_chunk_size
            if blob_workers:
                expected_headers[HEADER_OBJECT_BLOB_WORKERS] = blob_workers
        if byte_range:
            expected_headers[HEADER_RANGE] = byte_range

        return expected_headers

    def test_get_url(self):
        expected_res = "full url"
        archpath = "arch"
        self.mock_client.get_full_url.return_value = expected_res
        self.expected_params[QPARAM_ARCHPATH] = archpath
        self.expected_params[QPARAM_ETL_NAME] = ETL_NAME

        res = self.object.get_url(archpath=archpath, etl=ETLConfig(ETL_NAME))

        self.assertEqual(expected_res, res)
        self.mock_client.get_full_url.assert_called_with(
            REQUEST_PATH, self.expected_params
        )

    @patch("pathlib.Path.is_file")
    @patch("pathlib.Path.exists")
    def test_put_file(self, mock_exists, mock_is_file):
        mock_exists.return_value = True
        mock_is_file.return_value = True
        path = "any/filepath"
        mock_file = mock_open(read_data=b"file content")
        with patch("builtins.open", mock_file):
            self.object.get_writer().put_file(path)

        self.mock_client.request.assert_called_with(
            HTTP_METHOD_PUT,
            path=REQUEST_PATH,
            params=self.expected_params,
            data=mock_file.return_value,
        )

    def test_put_content(self):
        content = b"user-supplied-bytes"
        self.object.get_writer().put_content(content)
        self.mock_client.request.assert_called_with(
            HTTP_METHOD_PUT,
            path=REQUEST_PATH,
            params=self.expected_params,
            data=content,
        )

    def test_append_content(self):
        content = b"content-to-append"
        expected_handle = "TEST_HANDLE"
        self.expected_params[QPARAM_OBJ_APPEND] = "append"
        self.expected_params[QPARAM_OBJ_APPEND_HANDLE] = ""
        resp_headers = CaseInsensitiveDict(
            {HEADER_OBJECT_APPEND_HANDLE: expected_handle}
        )
        mock_response = Mock(Response)
        mock_response.headers = resp_headers
        self.mock_client.request.return_value = mock_response

        next_handle = self.object.get_writer().append_content(content)
        self.mock_client.request.assert_called_once_with(
            HTTP_METHOD_PUT,
            path=REQUEST_PATH,
            params=self.expected_params,
            data=content,
        )
        self.assertEqual(next_handle, expected_handle)

    def test_append_flush(self):
        expected_handle = ""
        prev_handle = "prev_handle"
        self.expected_params[QPARAM_OBJ_APPEND] = "flush"
        self.expected_params[QPARAM_OBJ_APPEND_HANDLE] = prev_handle
        resp_headers = CaseInsensitiveDict({})
        mock_response = Mock(Response)
        mock_response.headers = resp_headers
        self.mock_client.request.return_value = mock_response

        next_handle = self.object.get_writer().append_content(b"", prev_handle, True)
        self.mock_client.request.assert_called_once_with(
            HTTP_METHOD_PUT,
            path=REQUEST_PATH,
            params=self.expected_params,
            data=b"",
        )
        self.assertEqual(next_handle, expected_handle)

    def test_set_custom_props(self):
        custom_metadata = {"key1": "value1", "key2": "value2"}
        expected_json_val = ActionMsg(action="", value=custom_metadata).model_dump()

        self.object.get_writer().set_custom_props(custom_metadata)

        self.mock_client.request.assert_called_with(
            HTTP_METHOD_PATCH,
            path=REQUEST_PATH,
            params=self.expected_params,
            json=expected_json_val,
        )

    def test_set_custom_props_with_replace_existing(self):
        custom_metadata = {"key1": "value1", "key2": "value2"}
        self.expected_params[QPARAM_NEW_CUSTOM] = "true"
        expected_json_val = ActionMsg(action="", value=custom_metadata).model_dump()

        self.object.get_writer().set_custom_props(
            custom_metadata, replace_existing=True
        )

        self.mock_client.request.assert_called_with(
            HTTP_METHOD_PATCH,
            path=REQUEST_PATH,
            params=self.expected_params,
            json=expected_json_val,
        )

    def test_promote_default_args(self):
        filename = "promoted file"
        expected_value = PromoteAPIArgs(source_path=filename, object_name=OBJ_NAME)
        self.promote_exec_assert(filename, expected_value)

    def test_promote(self):
        filename = "promoted file"
        target_id = "target node"
        recursive = True
        overwrite_dest = True
        delete_source = True
        src_not_file_share = True
        expected_value = PromoteAPIArgs(
            source_path=filename,
            object_name=OBJ_NAME,
            target_id=target_id,
            recursive=recursive,
            overwrite_dest=overwrite_dest,
            delete_source=delete_source,
            src_not_file_share=src_not_file_share,
        )
        self.promote_exec_assert(
            filename,
            expected_value,
            target_id=target_id,
            recursive=recursive,
            overwrite_dest=overwrite_dest,
            delete_source=delete_source,
            src_not_file_share=src_not_file_share,
        )

    def promote_exec_assert(self, filename, expected_value, **kwargs):
        request_path = f"{URL_PATH_OBJECTS}/{BCK_NAME}"
        expected_json = ActionMsg(
            action=ACT_PROMOTE, name=filename, value=expected_value.as_dict()
        ).model_dump()
        self.object.promote(filename, **kwargs)
        self.mock_client.request.assert_called_with(
            HTTP_METHOD_POST,
            path=request_path,
            params=self.expected_params,
            json=expected_json,
        )

    def test_delete(self):
        self.object.delete()
        self.mock_client.request.assert_called_with(
            HTTP_METHOD_DELETE, path=REQUEST_PATH, params=self.expected_params
        )

    def test_blob_download_default_args(self):
        request_path = f"{URL_PATH_OBJECTS}/{BCK_NAME}"
        expected_blob_msg = BlobMsg(
            chunk_size=None,
            num_workers=None,
            latest=False,
        ).as_dict()
        expected_json = ActionMsg(
            action=ACT_BLOB_DOWNLOAD, name=OBJ_NAME, value=expected_blob_msg
        ).model_dump()
        self.object.blob_download()
        self.mock_client.request.assert_called_with(
            HTTP_METHOD_POST,
            path=request_path,
            params=self.expected_params,
            json=expected_json,
        )

    def test_blob_download(self):
        request_path = f"{URL_PATH_OBJECTS}/{BCK_NAME}"
        chunk_size = SMALL_FILE_SIZE
        num_workers = 10
        latest = True
        expected_blob_msg = BlobMsg(
            chunk_size=chunk_size,
            num_workers=num_workers,
            latest=latest,
        ).as_dict()
        expected_json = ActionMsg(
            action=ACT_BLOB_DOWNLOAD, name=OBJ_NAME, value=expected_blob_msg
        ).model_dump()
        self.object.blob_download(
            num_workers=num_workers, chunk_size=chunk_size, latest=latest
        )
        self.mock_client.request.assert_called_with(
            HTTP_METHOD_POST,
            path=request_path,
            params=self.expected_params,
            json=expected_json,
        )

    def test_object_props(self):

        headers = CaseInsensitiveDict(
            {
                "Ais-Atime": "1722021816727999173",
                "Ais-Checksum-Type": "xxhash",
                "Ais-Checksum-Value": "ecc0a7bf787e089e",
                "Ais-Location": "t[LSJt8081]:mp[/tmp/ais/mp1/1, [sda sdb]]",
                "Ais-Mirror-Copies": "1",
                "Ais-Mirror-Paths": "[/tmp/ais/mp1/1]",
                "Ais-Present": "true",
                "Ais-Version": "1",
                "Content-Length": "158",
                "Date": "Wed, 31 Jul 2024 16:55:14 GMT",
            }
        )

        self.mock_client.request.return_value = Mock(headers=headers)

        self.assertEqual(self.object.props_cached, None)

        props: ObjectProps = self.object.props

        self.mock_client.request.assert_called_with(
            HTTP_METHOD_HEAD,
            path=REQUEST_PATH,
            params={
                **self.expected_params,
                QPARAM_PROPS: "checksum,atime,version,copies,custom,location",
            },
        )

        self.assertEqual(props.bucket_name, BCK_NAME)
        self.assertEqual(props.bucket_provider, "ais")
        self.assertEqual(props.name, OBJ_NAME)
        self.assertEqual(props.location, headers[AIS_LOCATION])
        self.assertEqual(
            props.mirror_paths, headers[AIS_MIRROR_PATHS].strip("[]").split(",")
        )
        self.assertEqual(props.mirror_copies, int(headers[AIS_MIRROR_COPIES]))
        self.assertEqual(props.present, headers[AIS_PRESENT] == "true")

    def test_generate_object_props(self):
        entry = BucketEntry(
            n="NAME", cs="CHECKSUM", a="ATIME", v="VERSION", t="LOCATION", s=5, c=6
        )

        props: ObjectProps = entry.generate_object_props()

        self.assertEqual(props.checksum_value, entry.cs)
        self.assertEqual(props.name, entry.n)
        self.assertEqual(props.location, entry.t)
        self.assertEqual(props.mirror_copies, entry.c)
        self.assertEqual(props.obj_version, entry.v)
        self.assertEqual(props.size, entry.s)
        self.assertEqual(props.access_time, entry.a)

    def test_get_semantic_url(self):
        """Verify get_semantic_url without touching protected members."""

        temp_details = BucketDetails(
            BCK_NAME,
            Provider.AIS,
            self.bck_qparams,
            f"ais/@#/{BCK_NAME}/",
        )
        temp_obj = Object(self.mock_client, temp_details, OBJ_NAME)

        expected = f"{Provider.AIS.value}://{BCK_NAME}/{OBJ_NAME}"
        self.assertEqual(temp_obj.get_semantic_url(), expected)

    def test_get_url_with_etl_args(self):
        """Ensure get_url adds both etl_name and etl_args params when args provided."""
        expected_res = "full url with etl args"
        self.mock_client.get_full_url.return_value = expected_res

        etl_cfg = ETLConfig(ETL_NAME, {"x": "y"})

        expected_params = self.bck_qparams.copy()
        expected_params[QPARAM_ETL_NAME] = ETL_NAME
        # The cluster reads this as JSON, and it is what get_reader sends for
        # the same config; see test_get_reader_with_etl_args.
        expected_params[QPARAM_ETL_ARGS] = '{"x":"y"}'

        res = self.object.get_url(etl=etl_cfg)

        self.assertEqual(res, expected_res)
        self.mock_client.get_full_url.assert_called_with(REQUEST_PATH, expected_params)

    def test_get_url_with_etl_pipeline(self):
        """A pipeline keeps its name and its later stages in the URL."""
        expected_res = "full url with etl pipeline"
        self.mock_client.get_full_url.return_value = expected_res

        pipeline = Etl(Mock(), "stage1") >> Etl(Mock(), "stage2")

        expected_params = self.bck_qparams.copy()
        expected_params[QPARAM_ETL_NAME] = "stage1"
        expected_params[QPARAM_ETL_PIPELINE] = "stage2"

        res = self.object.get_url(etl=ETLConfig(name=pipeline))

        self.assertEqual(res, expected_res)
        self.mock_client.get_full_url.assert_called_with(REQUEST_PATH, expected_params)

    def test_get_url_agrees_with_get_reader_params(self):
        """Whatever a config means, both paths have to put the same thing on the wire."""
        pipeline = Etl(Mock(), "stage1") >> Etl(Mock(), "stage2")
        for etl_cfg in (
            ETLConfig(ETL_NAME),
            ETLConfig(ETL_NAME, {"x": "y"}),
            ETLConfig(ETL_NAME, "plain-args"),
            ETLConfig(name=pipeline),
        ):
            with self.subTest(etl=etl_cfg):
                self.mock_client.get_full_url.reset_mock()
                self.object.get_url(etl=etl_cfg)
                from_get_url = self.mock_client.get_full_url.call_args.args[1]

                expected = self.bck_qparams.copy()
                etl_cfg.update_qparams(expected)

                self.assertEqual(from_get_url, expected)

    def test_get_reader_byte_range_and_blob_conflict(self):
        """Ensure get_reader raises ValueError when both byte_range and blob_download_config are provided."""
        blob_cfg = BlobDownloadConfig(chunk_size="1mb")
        with self.assertRaises(ValueError):
            self.object.get_reader(
                blob_download_config=blob_cfg, byte_range="bytes=0-100"
            )

    def test_get_reader_num_workers_and_blob_conflict(self):
        with self.assertRaisesRegex(ValueError, "BlobDownloadConfig.num_workers"):
            self.object.get_reader(
                blob_download_config=BlobDownloadConfig(threshold=128 * 1024),
                num_workers=2,
            )

    def test_get_reader_num_workers_and_archive_conflict(self):
        """A parallel read of an archive entry would range over the shard instead.

        get_reader already refuses num_workers with etl for the same reason.
        can_get_at_offset() puts the two in one category, and the target asserts
        a range request is not an archive request.
        """
        # A sized HEAD, so that without the guard the parallel provider is built
        # rather than refusing an object it reads as empty.
        attrs = ObjectAttributes(
            CaseInsensitiveDict({HEADER_CONTENT_LENGTH: str(16 * 1024)})
        )
        for archive_config in (
            ArchiveConfig(archpath="inner/file.txt"),
            ArchiveConfig(regex="inner/.*", mode=ArchiveMode.PREFIX),
        ):
            with self.subTest(archive_config=archive_config):
                with patch.object(ObjectClient, "head", return_value=attrs):
                    with self.assertRaisesRegex(ValueError, "archive_config"):
                        self.object.get_reader(
                            archive_config=archive_config, num_workers=4
                        )

    def test_get_reader_latest_param(self):
        """Ensure get_reader sets ?latest=true when latest flag is provided."""
        with patch("aistore.sdk.obj.object.ObjectClient") as mock_client_cls:
            mock_client = Mock()
            mock_client_cls.return_value = mock_client

            with patch("aistore.sdk.obj.object.ObjectReader") as mock_reader_cls:
                mock_reader = Mock()
                mock_reader_cls.return_value = mock_reader

                self.object.get_reader(latest=True)
                args, kwargs = mock_client_cls.call_args
                params_passed = kwargs.get("params", {})
                self.assertIn(QPARAM_LATEST, params_passed)
                self.assertEqual(params_passed[QPARAM_LATEST], "true")

    def test_copy_same_name(self):
        """Test copying object with same name to another bucket."""
        dest_bucket_details = BucketDetails(
            DEST_BCK_NAME, Provider.AIS, {"provider": "ais"}, f"ais/@#/{DEST_BCK_NAME}/"
        )
        dest_object = Object(self.mock_client, dest_bucket_details, OBJ_NAME)

        mock_response = Mock()
        mock_response.status_code = 200
        self.mock_client.request.return_value = mock_response

        response = self.object.copy(dest_object)

        self.assertEqual(response, mock_response)
        expected_params = self.bck_qparams.copy()
        expected_params[QPARAM_OBJ_TO] = f"ais/@#/{DEST_BCK_NAME}/{OBJ_NAME}"
        expected_params[QPARAM_LATEST] = "false"
        expected_params[QPARAM_SYNC] = "false"

        self.mock_client.request.assert_called_once_with(
            HTTP_METHOD_PUT,
            path=REQUEST_PATH,
            params=expected_params,
        )

    def test_copy_different_name(self):
        """Test copying object with different name to another bucket."""
        new_name = "copied-object.txt"
        dest_bucket_details = BucketDetails(
            DEST_BCK_NAME, Provider.AIS, {"provider": "ais"}, f"ais/@#/{DEST_BCK_NAME}/"
        )
        dest_object = Object(self.mock_client, dest_bucket_details, new_name)

        mock_response = Mock()
        mock_response.status_code = 200
        self.mock_client.request.return_value = mock_response

        response = self.object.copy(dest_object)

        self.assertEqual(response, mock_response)
        expected_params = self.bck_qparams.copy()
        expected_params[QPARAM_OBJ_TO] = f"ais/@#/{DEST_BCK_NAME}/{new_name}"
        expected_params[QPARAM_LATEST] = "false"
        expected_params[QPARAM_SYNC] = "false"

        self.mock_client.request.assert_called_once_with(
            HTTP_METHOD_PUT,
            path=REQUEST_PATH,
            params=expected_params,
        )

    def test_copy_with_etl(self):
        """Test copying object with ETL transformation."""
        dest_bucket_details = BucketDetails(
            DEST_BCK_NAME, Provider.AIS, {"provider": "ais"}, f"ais/@#/{DEST_BCK_NAME}/"
        )
        dest_object = Object(self.mock_client, dest_bucket_details, OBJ_NAME)

        mock_response = Mock()
        mock_response.status_code = 200
        self.mock_client.request.return_value = mock_response

        etl_config = ETLConfig(name=ETL_NAME)

        response = self.object.copy(dest_object, etl=etl_config)

        self.assertEqual(response, mock_response)
        expected_params = self.bck_qparams.copy()
        expected_params[QPARAM_OBJ_TO] = f"ais/@#/{DEST_BCK_NAME}/{OBJ_NAME}"
        expected_params[QPARAM_ETL_NAME] = ETL_NAME
        expected_params[QPARAM_LATEST] = "false"
        expected_params[QPARAM_SYNC] = "false"

        self.mock_client.request.assert_called_once_with(
            HTTP_METHOD_PUT,
            path=REQUEST_PATH,
            params=expected_params,
        )

    def test_copy_with_etl_args(self):
        """Test copying object with ETL transformation and etl_args."""
        dest_bucket_details = BucketDetails(
            DEST_BCK_NAME, Provider.AIS, {"provider": "ais"}, f"ais/@#/{DEST_BCK_NAME}/"
        )
        dest_object = Object(self.mock_client, dest_bucket_details, OBJ_NAME)

        mock_response = Mock()
        mock_response.status_code = 200
        self.mock_client.request.return_value = mock_response

        etl_config = ETLConfig(name=ETL_NAME, args={"seed": "42", "mode": "test"})

        response = self.object.copy(dest_object, etl=etl_config)

        self.assertEqual(response, mock_response)
        expected_params = self.bck_qparams.copy()
        expected_params[QPARAM_OBJ_TO] = f"ais/@#/{DEST_BCK_NAME}/{OBJ_NAME}"
        expected_params[QPARAM_ETL_NAME] = ETL_NAME
        expected_params[QPARAM_ETL_ARGS] = json_dumps(
            etl_config.args, separators=(",", ":")
        )
        expected_params[QPARAM_LATEST] = "false"
        expected_params[QPARAM_SYNC] = "false"

        self.mock_client.request.assert_called_once_with(
            HTTP_METHOD_PUT,
            path=REQUEST_PATH,
            params=expected_params,
        )
