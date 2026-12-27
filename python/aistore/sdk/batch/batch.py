#
# SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#

import base64
from io import BytesIO
from typing import Generator, List, Tuple, Union, Optional, cast

from requests import Response
from urllib3.response import HTTPResponse

from aistore.sdk.batch.extractor.extractor_registry import get_extractor
from aistore.sdk.batch.extractor.tar_stream_extractor import TarStreamExtractor
from aistore.sdk.batch.multipart.multipart_decoder import MultipartDecoder
from aistore.sdk.batch.types import MossIn, MossOut, MossReq, MossResp
from aistore.sdk.bucket import Bucket
from aistore.sdk.const import (
    EXT_TAR,
    GB_BCK,
    GB_IN,
    HEADER_CONTENT_TYPE,
    HTTP_METHOD_GET,
    JSON_CONTENT_TYPE,
    QPARAM_COLOC,
    URL_PATH_GB,
)
from aistore.sdk.enums import Colocation
from aistore.sdk.obj.object import Object
from aistore.sdk.request_client import RequestClient
from aistore.sdk.utils import get_logger

_BUCKET_REQUIRED_MSG = "Bucket must be provided when objects are specified as raw names (str or list of str)"
logger = get_logger(__name__)

# Type alias for batch get results: generator yielding (metadata, content) pairs
BatchResult = Generator[Tuple[MossOut, bytes], None, None]


def _with_response_cleanup(response: Response, entries: BatchResult) -> BatchResult:
    """Return a generator that closes its response even before the first read."""

    def generate() -> Generator[Optional[Tuple[MossOut, bytes]], None, None]:
        try:
            yield None
        except BaseException:
            response.close()
            raise
        # The extractor owns response cleanup after iteration starts.
        yield from entries

    result = generate()
    # Enter the cleanup handler without starting archive extraction.
    next(result)
    return cast(BatchResult, result)


class Batch:
    """
    Batch (Get-Batch) API - Direct mapping to Go's MOSS (Multi-Object Streaming Service).

    Builds and executes Get-Batch requests to retrieve multiple objects, archived files,
    or byte ranges in a single efficient operation.
    """

    # pylint: disable=too-many-arguments, too-many-positional-arguments
    def __init__(
        self,
        request_client: RequestClient,
        objects: Optional[Union[List[Object], Object, str, List[str]]] = None,
        bucket: Optional[Bucket] = None,
        output_format: str = EXT_TAR,
        cont_on_err: bool = True,
        only_obj_name: bool = False,
        streaming_get: bool = True,
        colocation: Colocation = Colocation.NONE,
    ):
        """
        Initialize Batch request.

        Args:
            request_client (RequestClient): Client for making HTTP requests
            objects (Optional[Union[List[Object], Object, str, List[str]]]): Objects to retrieve. Can be:
                - Single object name: "file.txt"
                - List of names: ["file1.txt", "file2.txt"]
                - Single Object instance
                - List of Object instances
                - None (add objects later via add())
            Note:
                - If objects are specified as raw names (str or list of str), bucket must be provided
                - This is a convenience path for the common case of a flat list of names/Objects
                    sharing the default bucket. It does not carry per-item metadata: archpath, byte
                    ranges (start/length), opaque data, or a per-item bck/provider override. For any of
                    that, use add() per object instead.
            bucket (Bucket): Default bucket for all objects
            output_format (str): Archive format (tar, tgz, zip)
            cont_on_err (bool): Continue on errors (missing files under __404__/). Defaults to True
            only_obj_name (bool): Use only obj name in archive path. Defaults to False
            streaming_get (bool): Stream resulting archive prior to finalizing it in memory. Defaults to True
            colocation (Colocation): Colocation hint for optimization. Defaults to Colocation.NONE.
                - Colocation.NONE: no optimization - suitable for uniformly distributed data
                - Colocation.TARGET_AWARE: target-aware - objects are collocated on few targets
                - Colocation.TARGET_AND_SHARD_AWARE: implies TARGET_AWARE; also enables archive handle
                  reuse when multiple archpaths come from the same shard (not yet implemented)

        Raises:
            NotImplementedError: If colocation is Colocation.TARGET_AND_SHARD_AWARE.

        Example:
            # Quick batch with string names
            batch = client.batch(["file1.txt", "file2.txt"], bucket)

            # Or add later for complex requests
            batch = client.batch(bucket=bucket)
            batch.add("simple.txt")
            batch.add("shard.tar", archpath="images/photo.jpg")  # extract from archive
            batch.add("custom-format.txt", opaque=b"user-id-123")  # with tracking data

        """
        self.request_client = request_client
        self.bucket = bucket

        # Validate colocation parameter
        if (
            colocation < Colocation.NONE
            or colocation > Colocation.TARGET_AND_SHARD_AWARE
        ):
            raise ValueError(
                f"Invalid colocation value: {colocation}. Must be a Colocation enum member."
            )
        if colocation == Colocation.TARGET_AND_SHARD_AWARE:
            raise NotImplementedError(
                "Colocation.TARGET_AND_SHARD_AWARE is not yet implemented on the server side."
            )

        # Initialize MossReq
        self.request = MossReq(
            moss_in=[],
            output_format=output_format,
            cont_on_err=cont_on_err,
            only_obj_name=only_obj_name,
            streaming_get=streaming_get,
            colocation=colocation if colocation > Colocation.NONE else None,
        )

        # Process initial objects if provided
        if objects is not None:
            for obj in objects if isinstance(objects, list) else [objects]:
                if isinstance(obj, (Object, str)):
                    self.add(obj)
                else:
                    logger.error("Unsupported object type: %s", type(obj))
                    raise ValueError(f"Unsupported object type: {type(obj)}")

        self.extractor = get_extractor(output_format)

    @property
    def requests_list(self) -> List[MossIn]:
        """
        Return the list of MossIn requests in the batch.
        """
        return self.request.moss_in

    # pylint: disable=too-many-arguments, too-many-positional-arguments
    def add(
        self,
        obj: Union[Object, str],
        opaque: Optional[bytes] = None,
        archpath: Optional[str] = None,
        start: Optional[int] = None,
        length: Optional[int] = None,
        bck: Optional[str] = None,
        provider: Optional[str] = None,
    ) -> "Batch":
        """
        Add object with advanced parameters (archpath, byte ranges, opaque data).

        For simple objects, prefer passing them to __init__ instead.

        Note: if objects are specified as raw names (str), a bucket must be resolved either
        from the default bucket provided in __init__, or per-call via bck/provider.

        Args:
            obj (Union[Object, str]): Object or object name string
            opaque (Optional[bytes]): User-provided binary identifier (returned unchanged)
            archpath (Optional[str]): Extract file from archive (e.g., "images/photo.jpg")
            start (Optional[int]): Byte range start offset. When archpath is empty the range
                applies to the object bytes as stored; when archpath is set it applies to the
                extracted archived file. A non-zero start requires a length.
            length (Optional[int]): Number of bytes to read starting at start. Pass -1 to read
                from start to the end of the object (open-ended); a positive value reads exactly
                that many bytes (and the corresponding MossOut.size equals length).
            bck (Optional[str]): Bucket name for this object, overriding the default bucket.
                Only valid when obj is a string, and must be paired with provider (both or
                neither). Use this (instead of bucket.object(obj_name)) for batches spanning
                multiple buckets/providers, since it skips constructing an Object/BucketDetails
                wrapper per call.
            provider (Optional[str]): Provider for this object (e.g. "s3", "ais"). Only valid
                when obj is a string; must be paired with bck (both or neither).

        Returns:
            Batch: Self for method chaining

        Raises:
            ValueError: If the byte range is invalid (negative start, length < -1, or a
                non-zero start without a length), if bck/provider is combined with an
                Object instance, or if exactly one of bck/provider is set without the other.

        Example:
            batch = client.batch(["simple1.txt", "simple2.txt"], bucket=bucket)
            batch.add("shard.tar", archpath="data/file.json")  # Archive extraction
            batch.add("tracked.txt", opaque=b"user-id-123")  # With tracking data
            batch.add("large.bin", start=1024, length=2048)  # Byte range read
            batch.add("large.bin", start=1024, length=-1)  # Open-ended range: offset 1024 to EOF
            batch.add("shard.tar", archpath="data/file.json", start=128, length=512)  # Range within an archived file
            batch.add("other.txt", bck="other-bucket", provider="s3")  # Object in a different bucket
        """
        # Skip when there's nothing to validate since we requires
        # start or length to be nonzero (negative numbers are truthy)
        if start or length:
            self._validate_byte_range(start, length)

        if (bck is None) != (provider is None):
            raise ValueError("bck and provider must be set together, or not at all")

        # Build MossIn (frozen, so optional fields must be passed at construction time)
        extra = {}
        if opaque:
            extra["opaque"] = base64.b64encode(opaque).decode("utf-8")
        if archpath:
            extra["archpath"] = archpath
        if start:
            extra["start"] = start
        if length:
            extra["length"] = length

        if isinstance(obj, Object):
            if bck is not None or provider is not None:
                raise ValueError(
                    "bck/provider cannot be combined with an Object instance"
                )
            moss_in = MossIn(
                obj_name=obj.name,
                bck=obj.bucket_name,
                provider=obj.bucket_provider.value,
                **extra,
            )
        else:
            # Per-call bck/provider let callers with heterogeneous buckets skip building an
            # Object/BucketDetails wrapper (bucket.object(obj_name)) for every add() call
            if bck is None:
                if not self.bucket:
                    logger.error(
                        "Cannot add string object '%s': no bucket provided", obj
                    )
                    raise ValueError(_BUCKET_REQUIRED_MSG)
                bck = self.bucket.name
                provider = self.bucket.provider.value
                extra["inherits_bucket"] = True
            moss_in = MossIn(
                obj_name=obj,
                bck=bck,
                provider=provider,
                **extra,
            )

        self.request.add(moss_in)
        return self  # Allow chaining

    @staticmethod
    def _validate_byte_range(start: Optional[int], length: Optional[int]) -> None:
        """Mirrors server-side apc.MossIn checks: start must be >= 0; length is
        either > 0 (bounded) or -1 to read from start to the end of the object.
        A non-zero start requires an explicit length (use length=-1 to read to
        the end)."""
        if start and start < 0:
            raise ValueError(f"Invalid byte range: start={start} must be >= 0")
        if length is not None and length < -1:
            raise ValueError(
                f"Invalid byte range: length={length} must be > 0, or -1 to read to the end"
            )
        if start and (length is None or length == 0):
            raise ValueError(
                f"Invalid byte range: start={start} requires length > 0 or -1 "
                "(use -1 to read to the end)"
            )

    def clear(self) -> "Batch":
        """
        Clear all objects from the batch request.

        This allows reusing the same batch instance for multiple requests
        without creating a new Batch object.

        Returns:
            Batch: Self for method chaining
        """
        self.request.moss_in = []
        return self

    def _request_payload(self) -> dict:
        payload = self.request.dict()
        if self.bucket and self.bucket.namespace:
            # Only the bucket name overrides the namespace. Forwarded multipart
            # responses copy the provider from the entry (xs/moss.go).
            for entry, item in zip(self.requests_list, payload[GB_IN]):
                if entry.inherits_bucket:
                    del item[GB_BCK]
        return payload

    def get(
        self,
        raw: bool = False,
        decode_as_stream: bool = False,
        clear_batch: bool = True,
        *,
        tar_buffer_size: Optional[int] = None,
    ) -> Union[BatchResult, HTTPResponse]:
        """
        Execute the Get-Batch request.

        After execution, the batch is automatically cleared to allow reuse.
        You can add new objects and call get() again on the same instance.

        Note:
            When 'streaming_get' is True (default), the server returns a pure archive stream
            for optimal performance. Object metadata (MossOut) is derived from the request
            specification rather than from server-provided metadata in the response. To receive
            complete server-side metadata (e.g., actual file sizes, errors), set 'streaming_get=False'
            during initialization, which returns a multipart response with both metadata and data.

        Args:
            raw (bool): Return raw HTTP response stream. User must close the stream
            decode_as_stream (bool): Stream multipart decoding (memory efficient)
            clear_batch (bool): Whether to clear the batch after execution.
                - True (default): Automatically clears all objects from the batch after running get(),
                    enabling reuse with new objects.
                - False: Retains the batch objects, allowing repeated get() calls or adding more objects
                    before execution.
            tar_buffer_size (Optional[int]): TAR read buffer size in bytes. None uses
                the 64 KiB default. Must be a positive integer when supplied; supported
                only for .tar, .tgz, and .tar.gz extraction with raw=False. This does
                not control multipart buffering or the size of returned objects.

        Returns:
            Union[BatchResult, HTTPResponse]:
                - If raw=True: HTTPResponse object (caller must close)
                - If raw=False: Generator yielding (MossOut, file_content) tuples.
                  Close it if you stop before consuming all entries.

        Raises:
            ValueError: If no objects are added, or tar_buffer_size is invalid or
                supplied for ZIP or raw mode.
            BatchTruncatedError: While iterating the result (raw=False) with
                cont_on_err=False, if archive iteration ends normally before all
                requested entries are processed. Entries received before the end are
                yielded first. With cont_on_err=True the shortfall is only logged.
            RuntimeError: While iterating the result (raw=False), if archive parsing
                fails, or entry extraction fails with cont_on_err=False. This includes
                TAR data ending within a file.
        """
        if not self.requests_list:
            logger.error("Cannot execute batch: no objects added")
            raise ValueError("No objects added to batch")

        if tar_buffer_size is not None:
            if (
                isinstance(tar_buffer_size, bool)
                or not isinstance(tar_buffer_size, int)
                or tar_buffer_size <= 0
            ):
                raise ValueError("tar_buffer_size must be a positive integer")
            if raw or not isinstance(self.extractor, TarStreamExtractor):
                raise ValueError(
                    "tar_buffer_size requires TAR extraction with raw=False"
                )

        logger.debug(
            "Executing batch get: objects=%d, format=%s, streaming=%s, raw=%s",
            len(self.requests_list),
            self.request.output_format,
            self.request.streaming_get,
            raw,
        )

        # Build request URL and parameters
        url_path = URL_PATH_GB
        params = {}

        if self.bucket:
            url_path = f"{URL_PATH_GB}/{self.bucket.name}"
            params = self.bucket.qparam.copy()

        if self.request.colocation and self.request.colocation > Colocation.NONE:
            params[QPARAM_COLOC] = str(self.request.colocation)

        # Execute HTTP request
        response = self.request_client.request(
            method=HTTP_METHOD_GET,
            path=url_path,
            params=params,
            headers={HEADER_CONTENT_TYPE: JSON_CONTENT_TYPE},
            stream=True,
            json=self._request_payload(),
        )

        if raw:
            if clear_batch:
                self.clear()
            # Returns raw batch stream, user must close
            return response.raw

        request_snapshot = self.request.model_copy()
        if clear_batch:
            # clear() replaces the live list and the snapshot keeps the original
            self.clear()
        else:
            # Retained requests need an independent list, but entries are frozen
            request_snapshot.moss_in = self.requests_list.copy()

        # TODO: Handle error response, create customized errors
        if request_snapshot.streaming_get:
            entries = self._extract_streaming(
                response, request_snapshot, tar_buffer_size
            )
        else:
            entries = self._extract_multipart(
                response, decode_as_stream, request_snapshot, tar_buffer_size
            )
        return _with_response_cleanup(response, entries)

    def _extract_streaming(
        self, response, request_snapshot: MossReq, tar_buffer_size: Optional[int] = None
    ) -> BatchResult:
        """
        Extract from streaming response (no metadata).
        Infer MossOut from request data.

        Args:
            response (Response): HTTP response object
            request_snapshot (MossReq): Snapshot of the request for this batch
            tar_buffer_size (Optional[int]): Override the TAR read buffer size in bytes.

        Returns:
            BatchResult: Generator yielding (MossOut, content) tuples
        """

        options = {} if tar_buffer_size is None else {"buffer_size": tar_buffer_size}
        return self.extractor.extract(
            response, response.raw, request_snapshot, None, **options
        )

    # TODO: revisit
    def _extract_multipart(
        self,
        response,
        decode_as_stream: bool,
        request_snapshot: MossReq,
        tar_buffer_size: Optional[int] = None,
    ) -> BatchResult:
        """
        Extract from multipart response (with metadata).
        Returns actual MossOut with size, errors, etc.

        Args:
            response (Response): HTTP response object
            decode_as_stream (bool): Whether to decode multipart as stream
            request_snapshot (MossReq): Snapshot of the request for this batch
            tar_buffer_size (Optional[int]): Override the TAR read buffer size in bytes.

        Returns:
            BatchResult: Generator yielding (MossOut, content) tuples
        """
        try:
            # Decode multipart
            decoder = MultipartDecoder(parse_as_stream=decode_as_stream)
            parts_iter = decoder.decode(response)

            # Part 1: Deserialize MossResp metadata
            if decode_as_stream:
                metadata_body = next(parts_iter)[1].read()
            else:
                metadata_body = next(parts_iter)[1]
            moss_resp = MossResp.model_validate_json(
                metadata_body.decode(decoder.encoding)
            )

            # Part 2: Archive data stream
            if decode_as_stream:
                data_stream = next(parts_iter)[1]
            else:
                data_stream = BytesIO(next(parts_iter)[1])

            # Extract archive and pair with metadata
            options = (
                {} if tar_buffer_size is None else {"buffer_size": tar_buffer_size}
            )
            return self.extractor.extract(
                response, data_stream, request_snapshot, moss_resp, **options
            )

        except Exception as e:
            logger.error(
                "Failed to decode multipart batch response: %s", str(e), exc_info=True
            )
            response.close()
            raise

    def __len__(self) -> int:
        """
        Number of objects in batch.

        Returns:
            int: Number of objects in the batch
        """
        return len(self.requests_list)

    def __repr__(self) -> str:
        """
        String representation of the Batch object.

        Returns:
            str: String representation showing number of objects and format
        """
        return f"Batch(objects={len(self)}, format={self.request.output_format})"
