#
# SPDX-FileCopyrightText: Copyright (c) 2022-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import time
from typing import Dict, List, Iterable, Union, Optional
import requests
from requests.structures import CaseInsensitiveDict

from aistore.sdk.ais_source import AISSource
from aistore.sdk.etl.etl_const import DEFAULT_ETL_TIMEOUT
from aistore.sdk.obj.object_iterator import ObjectIterator
from aistore.sdk.etl import ETLConfig
from aistore.sdk.const import (
    ACT_COPY_BCK,
    ACT_CREATE_BCK,
    ACT_CREATE_NBI,
    ACT_DESTROY_BCK,
    ACT_DESTROY_NBI,
    ACT_ETL_BCK,
    ACT_EVICT_REMOTE_BCK,
    ACT_LIST,
    ACT_MOVE_BCK,
    ACT_SHOW_NBI,
    ACT_SUMMARY_BCK,
    HEADER_ACCEPT,
    HEADER_BUCKET_PROPS,
    HEADER_BUCKET_SUMM,
    HEADER_INV_NAME,
    HEADER_XACTION_ID,
    HTTP_METHOD_DELETE,
    HTTP_METHOD_GET,
    HTTP_METHOD_HEAD,
    HTTP_METHOD_POST,
    MSGPACK_CONTENT_TYPE,
    QPARAM_BCK_TO,
    QPARAM_BSUMM_REMOTE,
    QPARAM_FLT_PRESENCE,
    QPARAM_KEEP_REMOTE,
    QPARAM_NAMESPACE,
    QPARAM_PROVIDER,
    QPARAM_UUID,
    URL_PATH_BUCKETS,
    STATUS_ACCEPTED,
    STATUS_OK,
    STATUS_PARTIAL_CONTENT,
    DEFAULT_JOB_POLL_TIME,
)
from aistore.sdk.enums import FLTPresence
from aistore.sdk.provider import Provider
from aistore.sdk.dataset.dataset_config import DatasetConfig

from aistore.sdk.errors import (
    InvalidBckProvider,
    ErrBckAlreadyExists,
    ErrBckNotFound,
    ErrRemoteBckNotFound,
    UnexpectedHTTPStatusCode,
)
from aistore.sdk.multiobj import ObjectGroup, ObjectRange
from aistore.sdk.request_client import RequestClient
from aistore.sdk.obj.object import Object, BucketDetails
from aistore.sdk.types import (
    ActionMsg,
    BucketEntry,
    BucketList,
    BucketModel,
    BsummCtrlMsg,
    Namespace,
    CopyBckMsg,
    TransformBckMsg,
    TCBckMsg,
    ListObjectsMsg,
    CreateNBIMsg,
    NBIInfo,
)
from aistore.sdk.list_object_flag import ListObjectFlag
from aistore.sdk.utils import validate_directory, get_file_size
from aistore.sdk.obj.object_props import ObjectProps


# pylint: disable=too-many-public-methods,too-many-lines
class Bucket(AISSource):
    """
    A class representing a bucket that contains user data.

    Args:
        client (RequestClient): Client for interfacing with AIS cluster
        name (str): name of bucket
        provider (str or Provider, optional): Provider of bucket (one of "ais", "aws", "gcp", ...), defaults to "ais"
        namespace (Namespace, optional): Namespace of bucket, defaults to None
    """

    def __init__(
        self,
        name: str,
        client: RequestClient,
        provider: Union[Provider, str] = Provider.AIS,
        namespace: Optional[Namespace] = None,
    ):
        self._client = client
        self._name = name
        self._provider = Provider.parse(provider)
        self._namespace = namespace
        self._qparam = {QPARAM_PROVIDER: self.provider.value}
        if self._namespace:
            self._qparam[QPARAM_NAMESPACE] = self._namespace.get_path()

    @property
    def client(self) -> RequestClient:
        """The client used by this bucket."""
        return self._client

    @client.setter
    def client(self, client):
        """Update the client used by this bucket."""
        self._client = client

    @property
    def qparam(self) -> Dict:
        """Default query parameters to use with API calls from this bucket."""
        return self._qparam

    @property
    def provider(self) -> Provider:
        """The provider for this bucket."""
        return self._provider

    @property
    def name(self) -> str:
        """The name of this bucket."""
        return self._name

    @property
    def namespace(self) -> Optional[Namespace]:
        """The namespace for this bucket."""
        return self._namespace

    def list_urls(
        self, prefix: str = "", etl: Optional[ETLConfig] = None
    ) -> Iterable[str]:
        """
        Generates full URLs for all objects in the bucket that match the specified prefix.

        Args:
            prefix (str, optional): A string prefix to filter objects. Only objects with names starting
                with this prefix will be included. Defaults to an empty string (no filtering).
            etl (Optional[ETLConfig], optional): An optional ETL configuration. If provided, the URLs
                will include ETL processing parameters. Defaults to None.

        Yields:
            str: Full URLs of all objects matching the prefix.
        """
        for entry in self.list_objects_iter(prefix=prefix, props="name"):
            yield self.object(entry.name).get_url(etl=etl)

    def list_all_objects_iter(
        self, prefix: str = "", props: str = "name,size", start_after: str = ""
    ) -> Iterable[Object]:
        """
        Implementation of the abstract method from AISSource that provides an iterator
        of all the objects in this bucket matching the specified prefix.

        Args:
            prefix (str, optional): Limit objects selected by a given string prefix
            props (str, optional): Comma-separated list of object properties to return. Default value is "name,size".
                Properties: "name", "size", "atime", "version", "checksum", "target_url", "copies".
            start_after (str, optional): List objects whose names are strictly greater than this
                value (exclusive marker). Supported for native AIS buckets. AIStore v5.3 and later also support
                general-purpose S3 and Google Cloud Storage buckets.

        Returns:
            Iterable[Object]: Objects matching the prefix with the specified properties.

        Raises:
            aistore.sdk.errors.AISError: AIStore rejects the request. Unsupported `start_after`
                is reported when iteration requests the first page.
        """
        return (
            self.object(entry.name, entry.generate_object_props())
            for entry in self.list_objects_iter(
                prefix=prefix, props=props, start_after=start_after
            )
        )

    def create(self, exist_ok=False):
        """
        Creates a bucket in AIStore cluster.
        Can only create a bucket for AIS provider on localized cluster. Remote cloud buckets do not support creation.

        Args:
            exist_ok (bool, optional): Ignore error if the cluster already contains this bucket

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            aistore.sdk.errors.InvalidBckProvider: Invalid bucket provider for requested operation
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """
        self._verify_ais_bucket()
        try:
            self.make_request(HTTP_METHOD_POST, ACT_CREATE_BCK)
        except ErrBckAlreadyExists as err:
            if not exist_ok:
                raise err
        return self

    def delete(self, missing_ok=False):
        """
        Destroys bucket in AIStore cluster.
        In all cases removes both the bucket's content _and_ the bucket's metadata from the cluster.
        Note: AIS will _not_ call the remote backend provider to delete the corresponding Cloud bucket
        (iff the bucket in question is, in fact, a Cloud bucket).

        Args:
            missing_ok (bool, optional): Ignore error if bucket does not exist

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            aistore.sdk.errors.InvalidBckProvider: Invalid bucket provider for requested operation
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """
        self._verify_ais_bucket()
        try:
            self.make_request(HTTP_METHOD_DELETE, ACT_DESTROY_BCK)
        except (ErrBckNotFound, ErrRemoteBckNotFound) as err:
            # A bucket in a remote cluster's namespace reports the remote form,
            # and ErrRemoteBckNotFound is not a subclass of ErrBckNotFound.
            if not missing_ok:
                raise err

    def rename(self, to_bck_name: str) -> str:
        """
        Renames bucket in AIStore cluster.
        Only works on AIS buckets. Returns job ID that can be used later to check the status of the asynchronous
            operation.

        Args:
            to_bck_name (str): New bucket name for bucket to be renamed as

        Returns:
            Job ID (as str) that can be used to check the status of the operation

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            aistore.sdk.errors.InvalidBckProvider: Invalid bucket provider for requested operation
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """
        self._verify_ais_bucket()
        params = self.qparam.copy()
        params[QPARAM_BCK_TO] = BucketModel(
            name=to_bck_name, namespace=self.namespace, provider=self.provider.value
        ).get_path()
        resp = self.make_request(HTTP_METHOD_POST, ACT_MOVE_BCK, params=params)
        self._name = to_bck_name
        return resp.text

    def evict(self, keep_md: bool = False):
        """
        Evicts bucket in AIStore cluster.
        NOTE: only Cloud buckets can be evicted.

        Args:
            keep_md (bool, optional): If true, evicts objects but keeps the bucket's metadata (i.e., the bucket's name
                and its properties)

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            aistore.sdk.errors.InvalidBckProvider: Invalid bucket provider for requested operation
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """
        self.verify_cloud_bucket()
        params = self.qparam.copy()
        params[QPARAM_KEEP_REMOTE] = str(keep_md)
        self.make_request(HTTP_METHOD_DELETE, ACT_EVICT_REMOTE_BCK, params=params)

    def head(self) -> CaseInsensitiveDict:
        """
        Requests bucket properties.

        Returns:
            Response header with the bucket properties

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """
        return self.client.request(
            HTTP_METHOD_HEAD,
            path=f"{URL_PATH_BUCKETS}/{self.name}",
            params=self.qparam,
        ).headers

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def summary(
        self,
        uuid: str = "",
        prefix: str = "",
        cached: bool = True,
        present: bool = True,
    ):
        """
        Returns bucket summary (starts xaction job and polls for results).

        Args:
            uuid (str): Identifier for the bucket summary. Defaults to an empty string.
            prefix (str): Prefix for objects to be included in the bucket summary.
                          Defaults to an empty string (all objects).
            cached (bool): If True, summary entails cached entities. Defaults to True.
            present (bool): If True, summary entails present entities. Defaults to True.

        Raises:
            UnexpectedHTTPStatusCode: If the response status code is not as expected
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
            aistore.sdk.errors.AISError: All other types of errors with AIStore
        """
        bsumm_ctrl_msg = BsummCtrlMsg(
            uuid=uuid, prefix=prefix, cached=cached, present=present
        )

        # Start the job and get the job ID
        resp = self.make_request(
            HTTP_METHOD_GET,
            ACT_SUMMARY_BCK,
            params=self.qparam,
            value=bsumm_ctrl_msg.model_dump(),
        )

        # Initial response status code should be 202
        if resp.status_code == STATUS_OK:
            raise UnexpectedHTTPStatusCode([STATUS_ACCEPTED], resp.status_code)

        job_id = resp.text.strip('"')

        # Update the uuid in the control message
        bsumm_ctrl_msg.uuid = job_id

        # Sleep and request frequency in sec (starts at 0.2s)
        sleep_time = DEFAULT_JOB_POLL_TIME

        # Poll async task for http.StatusOK completion
        while True:
            resp = self.make_request(
                HTTP_METHOD_GET,
                ACT_SUMMARY_BCK,
                params=self.qparam,
                value=bsumm_ctrl_msg.model_dump(),
            )

            # If task completed successfully, break the loop
            if resp.status_code == STATUS_OK:
                break
            # If status code received is neither STATUS_ACCEPTED nor STATUS_PARTIAL_CONTENT, raise an exception
            if resp.status_code not in (STATUS_ACCEPTED, STATUS_PARTIAL_CONTENT):
                raise UnexpectedHTTPStatusCode(
                    [STATUS_OK, STATUS_ACCEPTED, STATUS_PARTIAL_CONTENT],
                    resp.status_code,
                )

            # If task is still running, wait for some time and try again
            time.sleep(sleep_time)
            if resp.status_code != STATUS_PARTIAL_CONTENT:
                sleep_time = min(
                    10, sleep_time * 1.5
                )  # Increase sleep_time by 50%, but don't exceed 10 seconds

        return json.loads(resp.content.decode("utf-8"))[0]

    def info(
        self,
        flt_presence: int = FLTPresence.FLT_EXISTS,
        bsumm_remote: bool = True,
        prefix: str = "",
    ):
        """
        Returns bucket summary and information/properties.

        Args:
            flt_presence (FLTPresence): Describes the presence of buckets and objects with respect to their existence
                                or non-existence in the AIS cluster using the enum FLTPresence. Defaults to
                                value FLT_EXISTS and values are:
                                FLT_EXISTS - object or bucket exists inside and/or outside cluster
                                FLT_EXISTS_NO_PROPS - same as FLT_EXISTS but no need to return summary
                                FLT_PRESENT - bucket is present or object is present and properly
                                located
                                FLT_PRESENT_NO_PROPS - same as FLT_PRESENT but no need to return summary
                                FLT_PRESENT_CLUSTER - objects present anywhere/how in
                                the cluster as replica, ec-slices, misplaced
                                FLT_EXISTS_OUTSIDE - not present; exists outside cluster
            bsumm_remote (bool): If True, returned bucket info will include remote objects as well
            prefix (str): Only include objects with the given prefix in the bucket

        Raises:
            UnexpectedHTTPStatusCode: If the response status code is not as expected
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
            ValueError: `flt_presence` is not one of the expected values
            aistore.sdk.errors.AISError: All other types of errors with AIStore
        """
        try:
            flt_presence = int(FLTPresence(flt_presence))
        except Exception as err:
            raise ValueError(
                "`flt_presence` must be in values of enum FLTPresence"
            ) from err

        params = self.qparam.copy()
        params.update({QPARAM_FLT_PRESENCE: flt_presence})
        params[QPARAM_BSUMM_REMOTE] = bsumm_remote

        path = f"{URL_PATH_BUCKETS}/{self.name}"
        if prefix:
            path += f"/{prefix}"

        response = self.client.request(
            HTTP_METHOD_HEAD,
            path=path,
            params=params,
        )

        bucket_props = response.headers.get(HEADER_BUCKET_PROPS, "{}")
        uuid = response.headers.get(HEADER_XACTION_ID, "").strip('"')
        params[QPARAM_UUID] = uuid

        result = {}

        # Initial response status code should be 202
        if response.status_code != int(STATUS_ACCEPTED):
            raise UnexpectedHTTPStatusCode([STATUS_ACCEPTED], response.status_code)

        # Sleep and request frequency in sec (starts at 2 s)
        sleep_time = 2
        time.sleep(sleep_time)
        i = 0

        # Poll async task for http.StatusOK completion
        while True:
            response = self.client.request(
                HTTP_METHOD_HEAD,
                path=f"{URL_PATH_BUCKETS}/{self.name}",
                params=params,
            )

            bucket_summ = response.headers.get(HEADER_BUCKET_SUMM, "")

            if bucket_summ != "":
                result = json.loads(bucket_summ)

            # If task completed successfully, break the loop
            if response.status_code == STATUS_OK:
                break

            time.sleep(sleep_time)
            i += 1

            if i == 8 and response.status_code != STATUS_PARTIAL_CONTENT:
                sleep_time *= 2
            elif i == 16 and response.status_code != STATUS_PARTIAL_CONTENT:
                sleep_time *= 2

        return bucket_props, result

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def copy(
        self,
        to_bck: Bucket,
        prefix_filter: str = "",
        prepend: str = "",
        ext: Optional[Dict[str, str]] = None,
        dry_run: bool = False,
        force: bool = False,
        latest: bool = False,
        sync: bool = False,
        num_workers: Optional[int] = 0,
    ) -> str:
        """
        Returns job ID that can be used later to check the status of the asynchronous operation.

        Args:
            to_bck (Bucket): Destination bucket
            prefix_filter (str, optional): Only copy objects with names starting with this prefix
            prepend (str, optional): Value to prepend to the name of copied objects
            ext (Dict[str, str], optional): Dict mapping each extension to the extension that will replace it
                (e.g. {"jpg": "txt"})
            dry_run (bool, optional): Determines if the copy should actually
                happen or not
            force (bool, optional): Override existing destination bucket
            latest (bool, optional): GET the latest object version from the associated remote bucket
            sync (bool, optional): synchronize destination bucket with its remote (e.g., Cloud or remote AIS) source
            num_workers (int, optional): Number of concurrent workers for the copy job per target
                - 0 (default): number of mountpaths
                - -1: single thread, serial execution

        Returns:
            Job ID (as str) that can be used to check the status of the operation

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """
        value = TCBckMsg(
            ext=ext,
            num_workers=num_workers,
            copy_msg=CopyBckMsg(
                prefix=prefix_filter,
                prepend=prepend,
                force=force,
                dry_run=dry_run,
                latest=latest,
                sync=sync,
            ),
        ).as_dict()

        params = self.qparam.copy()
        params[QPARAM_BCK_TO] = to_bck.get_path()
        return self.make_request(
            HTTP_METHOD_POST, ACT_COPY_BCK, value=value, params=params
        ).text

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def list_objects(
        self,
        prefix: str = "",
        props: str = "",
        page_size: int = 0,
        uuid: str = "",
        continuation_token: str = "",
        flags: Optional[List[ListObjectFlag]] = None,
        target: str = "",
        inventory_name: str = "",
        start_after: str = "",
    ) -> BucketList:
        """
        Returns a structure that contains a page of objects, job ID, and continuation token (to read the next page, if
            available).

        Args:
            prefix (str, optional): Return only objects that start with the prefix
            props (str, optional): Comma-separated list of object properties to return. Default value is "name,size".
                Properties: "name", "size", "atime", "version", "checksum", "cached", "target_url", "status", "copies",
                "ec", "custom", "node".
            page_size (int, optional): Return at most "page_size" objects.
                The maximum number of objects in response depends on the bucket backend. E.g, AWS bucket cannot return
                    more than 5,000 objects in a single page.
                NOTE: If "page_size" is greater than a backend maximum, the backend maximum objects are returned.
                Defaults to "0" - return maximum number of objects.
            uuid (str, optional): Job ID, required to get the next page of objects
            continuation_token (str, optional): Marks the object to start reading the next page
            flags (List[ListObjectFlag], optional): Optional list of ListObjectFlag enums to include
                as flags in the request.
                `ListObjectFlag.IN_ARCH_ONLY` requires AIStore v5.3 or later and cannot be combined
                with `inventory_name` or `ListObjectFlag.NBI`.
            target (str, optional): Only list objects on this specific target node.
            inventory_name (str, optional): Name of a native bucket inventory (NBI) to list from.
                Lists objects from the named inventory snapshot instead of querying the remote
                backend. Requires a previously created inventory (see `create_inventory`).
                Alternatively, to list without specifying a name pass
                `flags=[ListObjectFlag.NBI]` (valid only when exactly one inventory exists).
            start_after (str, optional): List objects whose names are strictly greater than this
                value (exclusive marker). Useful for sharding a flat bucket across parallel
                listers. Applied to the first page only; subsequent pages continue via the
                server-issued continuation token. Supported for native AIS buckets. AIStore v5.3 and later
                also support general-purpose S3 buckets, Google Cloud Storage buckets, and inventory listings.
                Cannot be combined with `ListObjectFlag.DIFF`.

        Returns:
            BucketList: the page of objects in the bucket and the continuation token to get the next page
            Empty continuation token marks the final page of the object list

        Raises:
            aistore.sdk.errors.AISError: AIStore rejects the request, including unsupported
                use of `start_after`.
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """
        flags = list(flags) if flags else []
        headers = {HEADER_ACCEPT: MSGPACK_CONTENT_TYPE}

        if inventory_name:
            flags.append(ListObjectFlag.NBI)
            headers[HEADER_INV_NAME] = inventory_name

        value = ListObjectsMsg(
            prefix=prefix,
            page_size=page_size,
            uuid=uuid,
            props=props,
            continuation_token=continuation_token,
            flags=flags,
            target=target,
            start_after=start_after,
        ).as_dict()
        action = ActionMsg(action=ACT_LIST, value=value).model_dump()

        bucket_list = self.client.request_deserialize(
            HTTP_METHOD_GET,
            path=f"{URL_PATH_BUCKETS}/{self.name}",
            headers=headers,
            res_model=BucketList,
            json=action,
            params=self.qparam,
        )

        for entry in bucket_list.entries:
            entry.object = self.object(entry.name)
        return bucket_list

    def list_objects_iter(
        self,
        prefix: str = "",
        props: str = "",
        page_size: int = 0,
        flags: Optional[List[ListObjectFlag]] = None,
        target: str = "",
        inventory_name: str = "",
        start_after: str = "",
    ) -> ObjectIterator:
        """
        Returns an iterator for all objects in bucket

        Args:
            prefix (str, optional): Return only objects that start with the prefix
            props (str, optional): Comma-separated list of object properties to return. Default value is "name,size".
                Properties: "name", "size", "atime", "version", "checksum", "cached", "target_url", "status", "copies",
                "ec", "custom", "node".
            page_size (int, optional): return at most "page_size" objects
                The maximum number of objects in response depends on the bucket backend. E.g, AWS bucket cannot return
                    more than 5,000 objects in a single page.
                NOTE: If "page_size" is greater than a backend maximum, the backend maximum objects are returned.
                Defaults to "0" - return maximum number objects
            flags (List[ListObjectFlag], optional): Optional list of ListObjectFlag enums to include as flags in the
             request. `ListObjectFlag.IN_ARCH_ONLY` requires AIStore v5.3 or later and cannot be
             combined with `inventory_name` or `ListObjectFlag.NBI`.
            target (str, optional): Only list objects on this specific target node
            inventory_name (str, optional): Name of a native bucket inventory (NBI) to list from.
                See `list_objects` for details.
            start_after (str, optional): List objects whose names are strictly greater than this
                value (exclusive marker). Applied to the first page only.
                Supported for native AIS buckets. AIStore v5.3 and later also support general-purpose S3
                buckets, Google Cloud Storage buckets, and inventory listings.
                Cannot be combined with `ListObjectFlag.DIFF`.

        Returns:
            ObjectIterator: object iterator

        Raises:
            aistore.sdk.errors.AISError: AIStore rejects the request. Unsupported `start_after`
                is reported when iteration requests the first page.
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """

        def fetch_objects(uuid, token):
            return self.list_objects(
                prefix,
                props,
                page_size,
                uuid=uuid,
                continuation_token=token,
                flags=flags,
                target=target,
                inventory_name=inventory_name,
                # `start_after` seeds the first page only; later pages resume via the token.
                start_after=start_after if token == "" else "",
            )

        return ObjectIterator(fetch_objects)

    def list_all_objects(
        self,
        prefix: str = "",
        props: str = "",
        page_size: int = 0,
        flags: Optional[List[ListObjectFlag]] = None,
        target: str = "",
        inventory_name: str = "",
        start_after: str = "",
    ) -> List[BucketEntry]:
        """
        Returns a list of all objects in bucket

        Args:
            prefix (str, optional): return only objects that start with the prefix
            props (str, optional): comma-separated list of object properties to return. Default value is "name,size".
                Properties: "name", "size", "atime", "version", "checksum", "cached", "target_url", "status", "copies",
                "ec", "custom", "node".
            page_size (int, optional): return at most "page_size" objects
                The maximum number of objects in response depends on the bucket backend. E.g, AWS bucket cannot return
                    more than 5,000 objects in a single page.
                NOTE: If "page_size" is greater than a backend maximum, the backend maximum objects are returned.
                Defaults to "0" - return maximum number objects
            flags (List[ListObjectFlag], optional): Optional list of ListObjectFlag enums to include as flags in the
             request. `ListObjectFlag.IN_ARCH_ONLY` requires AIStore v5.3 or later and cannot be
             combined with `inventory_name` or `ListObjectFlag.NBI`.
            target (str, optional): Only list objects on this specific target node
            inventory_name (str, optional): Name of a native bucket inventory (NBI) to list from.
                See `list_objects` for details.
            start_after (str, optional): List objects whose names are strictly greater than this
                value (exclusive marker). Applied to the first page only.
                Supported for native AIS buckets. AIStore v5.3 and later also support general-purpose S3
                buckets, Google Cloud Storage buckets, and inventory listings.
                Cannot be combined with `ListObjectFlag.DIFF`.

        Returns:
            List[BucketEntry]: list of objects in bucket

        Raises:
            aistore.sdk.errors.AISError: AIStore rejects the request, including unsupported
                use of `start_after`.
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore
        """
        uuid = ""
        continuation_token = ""
        obj_list = []

        while True:
            resp = self.list_objects(
                prefix=prefix,
                props=props,
                page_size=page_size,
                uuid=uuid,
                continuation_token=continuation_token,
                flags=flags,
                target=target,
                inventory_name=inventory_name,
                # `start_after` seeds the first page only; later pages resume via the token.
                start_after=start_after if continuation_token == "" else "",
            )
            obj_list.extend(resp.entries)
            if resp.continuation_token == "":
                break
            continuation_token = resp.continuation_token
            uuid = resp.uuid
        return obj_list

    # ======================== Native Bucket Inventory (NBI) ========================

    def create_inventory(
        self,
        name: str = "",
        prefix: str = "",
        props: str = "",
        names_per_chunk: int = 0,
        force: bool = False,
    ) -> str:
        """
        Create a native bucket inventory (NBI) — a pre-computed snapshot of the
        bucket's object listing stored as chunked inventory files.

        Args:
            name (str, optional): Inventory name (must be unique per bucket).
                Auto-generated if empty.
            prefix (str, optional): Only inventory objects matching this prefix.
            props (str, optional): Comma-separated object properties to include.
                Default: "name,size,cached" (see Go `createNBIHandler`).
            names_per_chunk (int, optional): Number of object names per inventory
                chunk. 0 means use the server default.
                See Go `api/apc/nbi.go`: `MinInvNamesPerChunk` (2),
                `DfltInvNamesPerChunk` (20K), `MaxInvNamesPerChunk` (640K).
            force (bool, optional): If True, remove any existing inventories
                for this bucket before creating a new one.

        Returns:
            str: Job ID (xaction ID) for monitoring the inventory creation.
        """
        msg = CreateNBIMsg(
            name=name,
            prefix=prefix,
            props=props,
            names_per_chunk=names_per_chunk,
            force=force,
        )
        resp = self.make_request(
            HTTP_METHOD_POST,
            action=ACT_CREATE_NBI,
            value=msg.as_dict(),
        )
        return resp.text

    def destroy_inventory(self, name: str = "") -> None:
        """
        Destroy a native bucket inventory. If no name is specified,
        destroys all inventories for this bucket.

        Args:
            name (str, optional): Inventory name to destroy. If empty,
                all inventories for this bucket are destroyed.
        """
        self.make_request(
            HTTP_METHOD_DELETE,
            action=ACT_DESTROY_NBI,
            name=name,
        )

    def show_inventory(self, name: str = "") -> Dict[str, NBIInfo]:
        """
        Show native bucket inventory metadata.

        Args:
            name (str, optional): Inventory name to query. If empty,
                returns all inventories for this bucket.

        Returns:
            Dict[str, NBIInfo]: Mapping of inventory object name to its metadata.
        """
        resp = self.make_request(
            HTTP_METHOD_GET,
            action=ACT_SHOW_NBI,
            name=name,
        )
        data = resp.json()
        return {k: NBIInfo(**v) for k, v in data.items()}

    def list_archive(
        self,
        archive_obj_name: str,
        include_archive_obj: bool = False,
        props: str = "",
        page_size: int = 0,
    ) -> List[BucketEntry]:
        """
        List files contained in an archived object (*.tar, *.zip, *.tgz, etc.).

        This is a convenience wrapper around `list_all_objects` that
        automatically enables the `ARCH_DIR` list-flag so the cluster opens
        the shard and returns its directory.

        Args:
            archive_obj_name (str): Object key of the shard inside this bucket
                (e.g. `"my-archive.tar"`). Can include a prefix path.
            include_archive_obj (bool, optional): If `True` the returned
                list includes the parent archive object itself. When
                `False` (default) only the entries *inside* the shard are
                returned.
            props (str, optional): Comma-separated list of object properties to
                request. Defaults to `""` (no properties).
            page_size (int, optional): Same meaning as in
                `list_all_objects` – how many names per internal page.

        Returns:
            List[BucketEntry]: Entries representing the shard (optionally) and
                every file stored inside it.
        """
        entries = self.list_all_objects(
            prefix=archive_obj_name,
            props=props,
            page_size=page_size,
            flags=[ListObjectFlag.ARCH_DIR],
        )

        inside = archive_obj_name + "/"
        return [
            e
            for e in entries
            if e.name.startswith(inside)
            or (include_archive_obj and e.name == archive_obj_name)
        ]

    # pylint: disable=too-many-arguments,too-many-positional-arguments,too-many-locals
    def transform(
        self,
        etl_name: str,
        to_bck: Bucket,
        timeout: str = DEFAULT_ETL_TIMEOUT,
        prefix_filter: str = "",
        prepend: str = "",
        ext: Optional[Dict[str, str]] = None,
        force: bool = False,
        dry_run: bool = False,
        latest: bool = False,
        sync: bool = False,
        num_workers: Optional[int] = 0,
        cont_on_err: bool = False,
        etl_pipeline: Optional[List[str]] = None,
    ) -> str:
        """
        Visits all selected objects in the source bucket and for each object, puts the transformed
        result to the destination bucket

        Args:
            etl_name (str): name of etl to be used for transformations
            to_bck (str): destination bucket for transformations
            timeout (str, optional): Timeout of the ETL job (e.g. 5m for 5 minutes)
            prefix_filter (str, optional): Only transform objects with names starting with this prefix
            prepend (str, optional): Value to prepend to the name of resulting transformed objects
            ext (Dict[str, str], optional): Dict mapping each extension to the extension that will replace it
                (e.g. {"jpg": "txt"})
            dry_run (bool, optional): determines if the copy should actually happen or not
            force (bool, optional): override existing destination bucket
            latest (bool, optional): GET the latest object version from the associated remote bucket
            sync (bool, optional): synchronize destination bucket with its remote (e.g., Cloud or remote AIS) source
            num_workers (int, optional): Number of concurrent workers for the transformation job per target
                - 0 (default): number of mountpaths
                - -1: single thread, serial execution
            cont_on_err: (bool): If True, continue processing objects even if some of them fail
            etl_pipeline (List[str], optional): List of ETL names to be used for the transformation pipeline

        Returns:
            Job ID (as str) that can be used to check the status of the operation
        """
        value = TCBckMsg(
            ext=ext,
            num_workers=num_workers,
            cont_on_err=cont_on_err,
            transform_msg=TransformBckMsg(
                etl_name=etl_name, timeout=timeout, etl_pipeline=etl_pipeline
            ),
            copy_msg=CopyBckMsg(
                prefix=prefix_filter,
                prepend=prepend,
                force=force,
                dry_run=dry_run,
                latest=latest,
                sync=sync,
            ),
        ).as_dict()

        params = self.qparam.copy()
        params[QPARAM_BCK_TO] = to_bck.get_path()
        return self.make_request(
            HTTP_METHOD_POST, ACT_ETL_BCK, value=value, params=params
        ).text

    def inspect(
        self,
        etl_name: str,
        timeout: str = DEFAULT_ETL_TIMEOUT,
        prefix_filter: str = "",
        latest: bool = False,
        num_workers: Optional[int] = None,
        etl_pipeline: Optional[List[str]] = None,
    ) -> str:
        """
        Inspect each object with the specified ETL transformation for validation
        or other custom checks.

        Args:
            etl_name (str): Name of the ETL to run.
            timeout (str, optional): ETL request timeout.
            prefix_filter (str, optional): Only inspect objects with this prefix.
            latest (bool, optional): Use the latest remote object version.
            num_workers (Optional[int], optional): Number of workers per target.
            etl_pipeline (Optional[List[str]], optional): Ordered ETL pipeline.

        Returns:
            Job ID (as str) that can be used to check the status of the operation.
        """
        return self.transform(
            etl_name=etl_name,
            to_bck=self,
            timeout=timeout,
            prefix_filter=prefix_filter,
            latest=latest,
            dry_run=True,
            num_workers=num_workers,
            cont_on_err=True,
            etl_pipeline=etl_pipeline,
        )

    def put_files(
        self,
        path: Union[str, Path],
        prefix_filter: str = "",
        pattern: str = "*",
        basename: bool = False,
        prepend: Optional[str] = None,
        recursive: bool = False,
        dry_run: bool = False,
        verbose: bool = True,
    ) -> List[str]:
        """
        Puts files found in a given filepath as objects to a bucket in AIS storage.

        Args:
            path (str or Path): Local filepath, can be relative or absolute
            prefix_filter (str, optional): Only put files with names starting with this prefix
            pattern (str, optional): Shell-style wildcard pattern to filter files
            basename (bool, optional): Whether to use the file names only as object names and omit the path information
            prepend (str, optional): Optional string to use as a prefix in the object name for all objects uploaded
                No delimiter ("/", "-", etc.) is automatically applied between the prepend value and the object name
            recursive (bool, optional): Whether to recurse through the provided path directories
            dry_run (bool, optional): Option to only show expected behavior without an actual put operation
            verbose (bool, optional): Whether to print upload info to standard output

        Returns:
            List of object names put to a bucket in AIS

        Raises:
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.ReadTimeout: Timed out waiting response from AIStore
            ValueError: The path provided is not a valid directory
        """
        validate_directory(path)
        file_iterator = (
            Path(path).rglob(pattern) if recursive else Path(path).glob(pattern)
        )
        obj_names = []
        dry_run_prefix = "Dry-run enabled. Proposed action:" if dry_run else ""

        logger = logging.getLogger(f"{__name__}.put_files")
        log_uploads = verbose and logger.isEnabledFor(logging.INFO)
        for file in file_iterator:
            if not file.is_file() or not str(file.name).startswith(prefix_filter):
                continue
            obj_name = self._get_uploaded_obj_name(file, path, basename, prepend)
            if not dry_run:
                self.object(obj_name).get_writer().put_file(str(file))
            if log_uploads:
                logger.info(
                    "%s File '%s' uploaded as object '%s' with size %s",
                    dry_run_prefix,
                    file,
                    obj_name,
                    get_file_size(file),
                )
            obj_names.append(obj_name)
        if log_uploads:
            logger.info(
                "%s Specified files from %s uploaded to bucket %s",
                dry_run_prefix,
                path,
                f"{self.provider}://{self.name}",
            )
        return obj_names

    @staticmethod
    def _get_uploaded_obj_name(file, root_path, basename, prepend):
        obj_name = str(file.relative_to(root_path)) if not basename else file.name
        if prepend:
            return prepend + obj_name
        return obj_name

    def object(
        self,
        obj_name: str,
        props: Optional[ObjectProps] = None,
    ) -> Object:
        """
        Factory constructor for an object in this bucket.
        Does not make any HTTP request, only instantiates an object in a bucket owned by the client.

        Args:
            obj_name (str): Name of object
            props (ObjectProps, optional): Properties of the object, optionally pre-initialized.

        Returns:
            The object created.
        """
        details = BucketDetails(self.name, self.provider, self.qparam, self.get_path())
        return Object(
            client=self.client,
            bck_details=details,
            name=obj_name,
            props=props,
        )

    def objects(
        self,
        obj_names: Optional[List[str]] = None,
        obj_range: Optional[ObjectRange] = None,
        obj_template: Optional[str] = None,
    ) -> ObjectGroup:
        """
        Factory constructor for multiple objects belonging to this bucket.

        Args:
            obj_names (List[str]): Non-empty object names. The group copies the list.
            obj_range (ObjectRange): Range of objects to include in the group
            obj_template (str): String template defining objects to include in the group

        Returns:
            The ObjectGroup created

        Raises:
            ValueError: The selection is empty, contains invalid names or combines multiple selectors.
            TypeError: The supplied obj_range is not an ObjectRange.
        """
        return ObjectGroup(
            bck=self,
            obj_names=obj_names,
            obj_range=obj_range,
            obj_template=obj_template,
        )

    def make_request(
        self,
        method: str,
        action: str,
        value: Optional[Dict] = None,
        params: Optional[Dict] = None,
        name: str = "",
    ) -> requests.Response:
        """
        Use the bucket's client to make a request to the bucket endpoint on the AIS server

        Args:
            method (str): HTTP method to use, e.g. POST/GET/DELETE
            action (str): Action string used to create an ActionMsg to pass to the server
            value (dict, optional): Additional value parameter to pass in the ActionMsg
            params (dict, optional): Optional parameters to pass in the request
            name (str, optional): Name parameter to pass in the ActionMsg

        Returns:
            Response from the server

        """
        if self._client is None:
            raise ValueError(
                "Bucket requires a client to use functions. Try defining a client and accessing this bucket with "
                "client.bucket()"
            )
        json_val = ActionMsg(action=action, value=value, name=name).model_dump()
        return self._client.request(
            method,
            path=f"{URL_PATH_BUCKETS}/{self.name}",
            json=json_val,
            params=params if params else self.qparam,
        )

    def _verify_ais_bucket(self):
        """
        Verify the bucket provider is AIS
        """
        if self.provider.is_remote():
            raise InvalidBckProvider(self.provider)

    def verify_cloud_bucket(self):
        """
        Verify the bucket provider is a cloud provider
        """
        if not self.provider.is_remote():
            raise InvalidBckProvider(self.provider)

    def get_path(self) -> str:
        """
        Get the path representation of this bucket
        """
        return self.as_model().get_path()

    def as_model(self) -> BucketModel:
        """
        Return a data-model of the bucket

        Returns:
            BucketModel representation
        """
        return BucketModel(
            name=self.name, namespace=self.namespace, provider=self.provider.value
        )

    def write_dataset(
        self,
        config: DatasetConfig,
        skip_missing: bool = True,
        **kwargs,
    ):
        """
        Write a dataset to a bucket in AIS in webdataset format using wds.ShardWriter. Logs the missing attributes

        Args:
            config (DatasetConfig): Configuration dict specifying how to process
                and store each part of the dataset item
            skip_missing (bool, optional): Skip samples that are missing one or more attributes, defaults to True
            **kwargs (optional): Optional keyword arguments to pass to the ShardWriter
        """

        # Add the upload shard logic to the original post-processing function
        original_post = kwargs.get("post", lambda path: None)

        def combined_post_processing(shard_path):
            original_post(shard_path)
            self.object(shard_path).get_writer().put_file(shard_path)
            os.unlink(shard_path)

        kwargs["post"] = combined_post_processing
        config.write_shards(skip_missing=skip_missing, **kwargs)
