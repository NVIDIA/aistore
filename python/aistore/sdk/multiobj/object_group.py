#
# SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
import logging
from typing import Dict, List, Iterable, Optional, Union

from aistore.sdk.ais_source import AISSource
from aistore.sdk.const import (
    HTTP_METHOD_DELETE,
    HTTP_METHOD_POST,
    HTTP_METHOD_PUT,
    ACT_DELETE_OBJECTS,
    ACT_PREFETCH_OBJECTS,
    QPARAM_TID,
    ACT_EVICT_OBJECTS,
    ACT_COPY_OBJECTS,
    ACT_TRANSFORM_OBJECTS,
    ACT_ARCHIVE_OBJECTS,
)
from aistore.sdk.etl.etl_const import DEFAULT_ETL_TIMEOUT
from aistore.sdk.obj.object import Object
from aistore.sdk.multiobj.object_names import ObjectNames
from aistore.sdk.multiobj.object_range import ObjectRange
from aistore.sdk.multiobj.object_template import ObjectTemplate
from aistore.sdk.types import (
    TCMultiObj,
    CopyBckMsg,
    TransformBckMsg,
    TCBckMsg,
    ArchiveMultiObj,
    PrefetchMsg,
    Snode,
)
from aistore.sdk.request_client import RequestClient
from aistore.sdk.etl import ETLConfig


class ObjectGroup(AISSource):
    """
    A class representing multiple objects within the same bucket. Only one of obj_names, obj_range, or obj_template
     should be provided.

    Args:
        bck (Bucket): Bucket the objects belong to
        obj_names (list[str], optional): Non-empty object names. The group copies the list.
        obj_range (ObjectRange, optional): Range defining which object names in the bucket should be included
        obj_template (str, optional): String argument to pass as template value directly to api

    Raises:
        ValueError: The selection is empty, contains invalid names or combines multiple selectors.
        TypeError: The supplied obj_range is not an ObjectRange.
    """

    def __init__(
        self,
        bck: "Bucket",
        obj_names: Optional[List] = None,
        obj_range: Optional[ObjectRange] = None,
        obj_template: Optional[str] = None,
    ):
        self.bck = bck
        num_args = sum(
            1 if x is not None else 0 for x in [obj_names, obj_range, obj_template]
        )
        if num_args != 1:
            raise ValueError(
                "ObjectGroup accepts one and only one of: obj_names, obj_range, or obj_template"
            )
        if obj_range is not None:
            if not isinstance(obj_range, ObjectRange):
                raise TypeError("obj_range must be of type ObjectRange")
            if not str(obj_range):
                raise ValueError("Object selection must not be empty")
            self._obj_collection = obj_range
        elif obj_names is not None:
            self._obj_collection = ObjectNames(obj_names)
        else:
            if not obj_template:
                raise ValueError("Object selection must not be empty")
            self._obj_collection = ObjectTemplate(obj_template)

    @property
    def client(self) -> RequestClient:
        """The client bound to the bucket used by the ObjectGroup."""
        return self.bck.client

    @client.setter
    def client(self, client):
        """Update the client bound to the bucket used by the ObjectGroup."""
        self.bck.client = client

    def _parse_job_ids(self, response_text: str) -> List[str]:
        """
        Parse job ID response that may contain comma-separated UUIDs.
        Used only for copy and archive operations which can return multiple UUIDs.

        Args:
            response_text (str): Raw response text

        Returns:
            List[str]: List of individual job IDs
        """
        return response_text.split(",") if response_text else []

    def list_urls(
        self, prefix: str = "", etl: Optional[ETLConfig] = None
    ) -> Iterable[str]:
        """
        Implementation of the abstract method from AISSource that provides an iterator
        of full URLs to every object in this bucket matching the specified prefix
        Args:
            prefix (str, optional): Limit objects selected by a given string prefix
            etl (ETLConfig, optional): An optional ETL configuration. If provided, the URLs
                will include ETL processing parameters. Defaults to None.

        Yields:
            str: Full URLs of objects in the group matching the specified prefix.
        """
        for obj_name in self._obj_collection:
            # Same rule list_all_objects_iter applies below
            if not obj_name.startswith(prefix):
                continue

            yield self.bck.object(obj_name).get_url(etl=etl)

    def list_all_objects_iter(
        self, prefix: str = "", props: Optional[str] = "name,size"
    ) -> Iterable[Object]:
        """
        Implementation of the abstract method from AISSource that provides an iterator
        of all the objects in this bucket matching the specified prefix.

        Args:
            prefix (str, optional): Limit objects selected by a given string prefix
            props (str, optional): Comma-separated properties to retrieve.
                Pass None to skip the HEAD request.

        Yields:
            Object: Objects in the group matching the specified prefix.
        """
        for obj_name in self._obj_collection:
            # If object does not start the prefix, skip it
            if not obj_name.startswith(prefix):
                continue

            obj = self.bck.object(obj_name)

            if props is not None:
                obj.head(props)

            yield obj

    def delete(self):
        """
        Deletes a list or range of objects in a bucket

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore

        Returns:
            Job ID (as str) that can be used to check the status of the operation

        """

        return self.bck.make_request(
            HTTP_METHOD_DELETE,
            ACT_DELETE_OBJECTS,
            value=self._obj_collection.get_value(),
        ).text

    def evict(self):
        """
        Evicts a list or range of objects in a bucket so that they are no longer cached in AIS
        NOTE: only Cloud buckets can be evicted.

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore

        Returns:
            Job ID (as str) that can be used to check the status of the operation

        """
        self.bck.verify_cloud_bucket()
        return self.bck.make_request(
            HTTP_METHOD_DELETE,
            ACT_EVICT_OBJECTS,
            value=self._obj_collection.get_value(),
        ).text

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def prefetch(
        self,
        blob_threshold: Optional[int] = None,
        num_workers: Optional[int] = None,
        latest: bool = False,
        continue_on_error: bool = False,
        targets: Optional[List[Union[str, Snode]]] = None,
    ):
        """
        Prefetches a list or range of objects in a bucket so that they are cached in AIS
        NOTE: only Cloud buckets can be prefetched.

        Args:
            latest (bool, optional): GET the latest object version from the associated remote bucket
            continue_on_error (bool, optional): Whether to continue if there is an error prefetching a single object
            blob_threshold (int, optional): Utilize built-in blob-downloader for remote objects
                at or above the specified (threshold) size in bytes. Minimum 1 MiB (smaller
                positive values are raised to 1 MiB); negative values are rejected
            num_workers (int, optional): Number of concurrent workers (readers). Defaults to the number of target
                mountpaths if omitted or zero. A value of -1 indicates no workers at all (i.e., single-threaded
                execution). Any positive value will be adjusted not to exceed the number of target CPUs.
            targets (List[Union[str, Snode]], optional): Run only on these active targets, each fetching only
                the objects it owns; objects owned by other targets are skipped. Accepts target IDs or
                `Snode` entries of the cluster map. If omitted or empty, runs on all active targets.
                The cluster rejects duplicates, unknown nodes, proxies, and targets in maintenance.
                Requires AIStore v5.3 or later; older clusters ignore it and run on all targets.

        Raises:
            TypeError: If targets is a single str and not a list
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore

        Returns:
            Job ID (as str) that can be used to check the status of the operation

        Example:
            # Prefetch a list of objects
            job_id = bucket.objects(obj_names=["a.jpg", "b.jpg"]).prefetch()

            # Prefetch a range of shards, combining options
            shards = bucket.objects(obj_template="shard-{000..999}.tar")
            job_id = shards.prefetch(latest=True, num_workers=16, blob_threshold=64 * 1024 * 1024)

            # Prefetch the same range on two active targets only: cluster-map nodes or target IDs
            smap = client.cluster().get_info()
            targets = [tsi for tsi in smap.tmap.values() if not tsi.in_maint_or_decomm()]
            job_id = shards.prefetch(targets=targets[:2])
            job_id = shards.prefetch(targets=[tsi.daemon_id for tsi in targets[:2]])

            # Wait for the job to finish
            client.job(job_id).wait()

        """
        if isinstance(targets, str):
            raise TypeError("targets must be a list of target IDs or Snode entries")
        self.bck.verify_cloud_bucket()

        value = PrefetchMsg(
            object_selection=self._obj_collection.get_value(),
            continue_on_err=continue_on_error,
            latest=latest,
            blob_threshold=blob_threshold,
            num_workers=num_workers,
        ).as_dict()

        kwargs = {}
        if targets:
            target_ids = [
                target.daemon_id if isinstance(target, Snode) else target
                for target in targets
            ]
            kwargs["params"] = {**self.bck.qparam, QPARAM_TID: target_ids}
        return self.bck.make_request(
            HTTP_METHOD_POST,
            ACT_PREFETCH_OBJECTS,
            value=value,
            **kwargs,
        ).text

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def copy(
        self,
        to_bck: "Bucket",
        prepend: str = "",
        continue_on_error: bool = False,
        dry_run: bool = False,
        force: bool = False,
        latest: bool = False,
        sync: bool = False,
        num_workers: int = None,
    ) -> List[str]:
        """
        Copies a list or range of objects in a bucket

        Args:
            to_bck (Bucket): Destination bucket
            prepend (str, optional): Value to prepend to the name of copied objects
            continue_on_error (bool, optional): Whether to continue if there is an error copying a single object
            dry_run (bool, optional): Skip performing the copy and just log the intended actions
            force (bool, optional): Force this job to run over others in case it conflicts
                (see "limited coexistence" and xact/xreg/xreg.go)
            latest (bool, optional): GET the latest object version from the associated remote bucket
            sync (bool, optional): synchronize destination bucket with its remote (e.g., Cloud or remote AIS) source
            num_workers (int, optional): Number of concurrent workers (readers). Defaults to the number of target
                mountpaths if omitted or zero. A value of -1 indicates no workers at all (i.e., single-threaded
                execution). Any positive value will be adjusted not to exceed the number of target CPUs.

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore

        Returns:
            List[str]: List of job IDs that can be used to check the status of the operation

        """
        object_selection = self._obj_collection.get_value()
        if dry_run:
            logger = logging.getLogger(f"{__name__}.copy")
            logger.info(
                "Copy dry-run. Running with dry_run=False will copy the following objects from bucket '%s' to '%s': %s",
                f"{self.bck.get_path()}",
                f"{to_bck.get_path()}",
                object_selection,
            )
        copy_msg = CopyBckMsg(
            prepend=prepend, dry_run=dry_run, force=force, latest=latest, sync=sync
        )

        value = TCMultiObj(
            to_bck=to_bck.as_model(),
            tc_msg=TCBckMsg(copy_msg=copy_msg),
            object_selection=object_selection,
            continue_on_err=continue_on_error,
            num_workers=num_workers,
        ).as_dict()

        response = self.bck.make_request(
            HTTP_METHOD_POST,
            ACT_COPY_OBJECTS,
            value=value,
        )

        return self._parse_job_ids(response.text)

    # pylint: disable=too-many-arguments,too-many-positional-arguments, too-many-locals
    def transform(
        self,
        to_bck: "Bucket",
        etl_name: str,
        timeout: str = DEFAULT_ETL_TIMEOUT,
        prepend: str = "",
        ext: Optional[Dict[str, str]] = None,
        continue_on_error: bool = False,
        dry_run: bool = False,
        force: bool = False,
        latest: bool = False,
        sync: bool = False,
        num_workers: Optional[int] = None,
        etl_pipeline: Optional[List[str]] = None,
    ):
        """
        Performs ETL operation on a list or range of objects in a bucket, placing the results in the destination bucket

        Args:
            to_bck (Bucket): Destination bucket
            etl_name (str): Name of existing ETL to apply
            timeout (str): Timeout of the ETL job (e.g. 5m for 5 minutes)
            prepend (str, optional): Value to prepend to the name of resulting transformed objects
            ext (Dict[str, str], optional): Dict mapping each extension to the extension that will replace it
                (i.e. {"jpg": "txt"})
            continue_on_error (bool, optional): Whether to continue if there is an error transforming a single object
            dry_run (bool, optional): Skip performing the transform and just log the intended actions
            force (bool, optional): Force this job to run over others in case it conflicts
                (see "limited coexistence" and xact/xreg/xreg.go)
            latest (bool, optional): GET the latest object version from the associated remote bucket
            sync (bool, optional): synchronize destination bucket with its remote (e.g., Cloud or remote AIS) source
            num_workers (int, optional): Number of concurrent workers (readers). Defaults to the number of target
                mountpaths if omitted or zero. A value of -1 indicates no workers at all (i.e., single-threaded
                execution). Any positive value will be adjusted not to exceed the number of target CPUs.
            etl_pipeline (List[str], optional): List of ETL names to be used for the transformation pipeline.

        Raises:
            aistore.sdk.errors.AISError: All other types of errors with AIStore
            requests.ConnectionError: Connection error
            requests.ConnectTimeout: Timed out connecting to AIStore
            requests.exceptions.HTTPError: Service unavailable
            requests.RequestException: "There was an ambiguous exception that occurred while handling..."
            requests.ReadTimeout: Timed out receiving response from AIStore

        Returns:
            Job ID (as str) that can be used to check the status of the operation

        """
        object_selection = self._obj_collection.get_value()
        if dry_run:
            logger = logging.getLogger(f"{__name__}.transform")
            logger.info(
                "Transform dry-run. Running with dry_run=False will apply ETL '%s' to objects %s",
                etl_name,
                object_selection,
            )

        copy_msg = CopyBckMsg(
            prepend=prepend, dry_run=dry_run, force=force, latest=latest, sync=sync
        )
        transform_msg = TransformBckMsg(
            etl_name=etl_name, timeout=timeout, etl_pipeline=etl_pipeline
        )
        value = TCMultiObj(
            to_bck=to_bck.as_model(),
            tc_msg=TCBckMsg(ext=ext, transform_msg=transform_msg, copy_msg=copy_msg),
            object_selection=object_selection,
            continue_on_err=continue_on_error,
            num_workers=num_workers,
        ).as_dict()
        return self.bck.make_request(
            HTTP_METHOD_POST, ACT_TRANSFORM_OBJECTS, value=value
        ).text

    def inspect(
        self,
        etl_name: str,
        timeout: str = DEFAULT_ETL_TIMEOUT,
        latest: bool = False,
        num_workers: Optional[int] = None,
        etl_pipeline: Optional[List[str]] = None,
    ):
        """
        Inspect each object with the specified ETL transformation for validation
        or other custom checks.

        Args:
            etl_name (str): Name of the ETL to run.
            timeout (str, optional): ETL request timeout.
            latest (bool, optional): Use the latest remote object version.
            num_workers (Optional[int], optional): Number of workers per target.
            etl_pipeline (Optional[List[str]], optional): Ordered ETL pipeline.

        Returns:
            Job ID (as str) that can be used to check the status of the operation.
        """
        return self.transform(
            to_bck=self.bck,
            etl_name=etl_name,
            timeout=timeout,
            continue_on_error=True,
            dry_run=True,
            latest=latest,
            num_workers=num_workers,
            etl_pipeline=etl_pipeline,
        )

    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def archive(
        self,
        archive_name: str,
        mime: str = "",
        to_bck: "Bucket" = None,
        include_source_name: bool = False,
        allow_append: bool = False,
        continue_on_err: bool = False,
    ) -> List[str]:
        """
        Create or append to an archive

        Args:
            archive_name (str): Name of archive to create or append
            mime (str, optional): MIME type of the content
            to_bck (Bucket, optional): Destination bucket, defaults to current bucket
            include_source_name (bool, optional): Include the source bucket name in the archived objects' names
            allow_append (bool, optional): Allow appending to an existing archive
            continue_on_err (bool, optional): Whether to continue if there is an error archiving a single object

        Returns:
            List[str]: List of job IDs that can be used to check the status of the operation

        """
        val = ArchiveMultiObj(
            object_selection=self._obj_collection.get_value(),
            archive_name=archive_name,
            mime=mime,
            to_bck=to_bck.as_model() if to_bck else self.bck.as_model(),
            include_source_name=include_source_name,
            allow_append=allow_append,
            continue_on_err=continue_on_err,
        ).as_dict()

        response = self.bck.make_request(
            HTTP_METHOD_PUT, ACT_ARCHIVE_OBJECTS, value=val
        )

        return self._parse_job_ids(response.text)

    def list_names(self) -> List[str]:
        """
        List all the object names included in this group of objects

        Returns:
            List of object names

        """
        return list(self._obj_collection)
