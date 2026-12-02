#
# SPDX-FileCopyrightText: Copyright (c) 2021-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
from __future__ import annotations
import base64
from typing import Any, Mapping, List, Optional, Dict, Union
import msgspec
from pydantic import BaseModel, Field, field_validator, RootModel
from requests.structures import CaseInsensitiveDict

from aistore.sdk.errors import NoTargetError
from aistore.sdk.namespace import Namespace
from aistore.sdk.list_object_flag import ListObjectFlag
from aistore.sdk.obj.object_props import ObjectProps
from aistore.sdk.const import (
    GO_ZERO_TIME,
    HEADER_CONTENT_LENGTH,
    AIS_CHECKSUM_VALUE,
    AIS_ACCESS_TIME,
    AIS_VERSION,
    AIS_OBJ_NAME,
    AIS_LOCATION,
    AIS_MIRROR_COPIES,
    JOGGER_COUNT_MASK,
    WORKER_COUNT_MASK,
    WORKER_COUNT_SHIFT,
    CHANNEL_COUNT_MASK,
    CHANNEL_COUNT_SHIFT,
)
from aistore.sdk.utils import decode_listing_metadata, get_digest, xoshiro256_hash

_EMPTY_LISTING_METADATA = msgspec.Raw(msgspec.msgpack.encode(""))
_STR_OFFSETS = {0xD9: 2, 0xDA: 3, 0xDB: 5}  # MessagePack str8, str16, str32


# pylint: disable=too-few-public-methods,unused-variable,missing-function-docstring,too-many-lines
class ActionMsg(BaseModel):
    """
    Represents the action message passed by the client via json
    """

    action: str
    name: str = ""
    value: Any = None


class NetInfo(BaseModel):
    """
    Represents a set of network-related info
    """

    node_hostname: str = ""
    daemon_port: str = ""
    direct_url: str = ""


class Snode(BaseModel):
    """
    Represents a system node
    """

    daemon_id: str
    daemon_type: str
    public_net: Optional[NetInfo] = None
    intra_control_net: Optional[NetInfo] = None
    intra_data_net: Optional[NetInfo] = None
    flags: int = 0
    id_digest: int = 0

    def in_maint_or_decomm(self) -> bool:
        return (self.flags & (1 << 2 | 1 << 3)) != 0


class Smap(BaseModel):
    """
    Represents a system map
    """

    tmap: Mapping[str, Snode]
    pmap: Mapping[str, Snode]
    proxy_si: Snode
    version: int = 0
    uuid: str = ""
    creation_time: str = ""

    def get_target_for_object(self, uname: str) -> Snode:
        """
        Determine the target node responsible for an object based on its bucket path and name.

        Uses uniform HRW only; target placement weights and bucket overrides are not applied.
        For weighted buckets, use Object.get_reader() with its default direct=False so that
        the proxy selects the target.

        Args:
            uname (str): Fully qualified (namespaced) object name (e.g., f"{bck.get_path()}{obj.name}").

        Returns:
            Snode: The assigned target node.

        Raises:
            NoTargetError: If no target node is found.
        """
        digest = get_digest(uname)

        selected_node, max_hash = None, -1

        for tsi in self.tmap.values():
            if tsi.in_maint_or_decomm():
                continue  # Skip nodes in maintenance or decommissioned mode

            # Compute hash using Xoshiro256
            cs = xoshiro256_hash(tsi.id_digest ^ digest)

            if cs > max_hash:
                max_hash, selected_node = cs, tsi

        if selected_node is None:
            raise NoTargetError(len(self.tmap))

        return selected_node


class BucketEntry(msgspec.Struct):
    """
    Represents a single entry in a bucket -- an object
    See cmn/objlist.go/LsoEntry
    """

    n: str
    cs: str = ""
    a: str = ""
    v: str = ""
    t: str = ""
    s: int = 0
    c: int = 0
    f: int = 0
    object: Any = None
    m: msgspec.Raw = _EMPTY_LISTING_METADATA

    def __post_init__(self):
        if self.m is not _EMPTY_LISTING_METADATA:
            # Raw references the page buffer. Copy just the metadata so keeping
            # one entry does not keep the whole listing page in memory.
            self.m = self.m.copy()

    def generate_object_props(self) -> ObjectProps:
        """
        Convert bucket entry data into Object Props.

        NOTE: Bucket entry data and object props are not a one-to-one mapping.

        Returns:
            ObjectProps with object data
        """
        headers = CaseInsensitiveDict(
            {
                AIS_OBJ_NAME: self.name,
                AIS_CHECKSUM_VALUE: self.checksum,
                AIS_ACCESS_TIME: self.atime,
                AIS_VERSION: self.version,
                AIS_LOCATION: self.location,
                HEADER_CONTENT_LENGTH: self.size,
                AIS_MIRROR_COPIES: self.copies,
            }
        )
        if self.m is _EMPTY_LISTING_METADATA:
            return ObjectProps(headers)
        return ObjectProps(headers, custom_metadata=self.custom_metadata)

    @property
    def custom_metadata(self) -> Dict[str, str]:
        """Custom metadata returned by a listing with `props="name,custom"`."""
        if self.m is _EMPTY_LISTING_METADATA:
            return {}
        return decode_listing_metadata(self._decode_listing_text(), self.version)

    def _decode_listing_text(self) -> str:
        raw = self.m
        try:
            return msgspec.msgpack.decode(raw, type=str)
        except (UnicodeDecodeError, msgspec.DecodeError):
            # Go strings can contain arbitrary bytes. Raw validates one complete value.
            view = memoryview(msgspec.msgpack.decode(raw, type=msgspec.Raw))
            # The tag gives the header size so we can decode only the original string bytes.
            tag = view[0]
            if 0xA0 <= tag <= 0xBF:  # fixstr
                start = 1
            else:
                start = _STR_OFFSETS.get(tag)
                if start is None:
                    raise
            return str(view[start:], "utf-8", errors="surrogateescape")

    @property
    def name(self):
        return self.n

    @property
    def checksum(self):
        return self.cs

    @property
    def atime(self):
        return self.a

    @property
    def version(self):
        return self.v

    @property
    def location(self):
        return self.t

    @property
    def size(self):
        return self.s

    @property
    def copies(self):
        return self.c

    @property
    def flags(self):
        return self.f

    def is_cached(self):
        return (self.flags & (1 << 6)) != 0

    def is_ok(self):
        return (self.flags & ((1 << 5) - 1)) == 0


class BucketList(msgspec.Struct):
    """
    Represents the response when getting a list of bucket items, containing a list of BucketEntry objects
    """

    UUID: str
    ContinuationToken: str
    Flags: int
    Entries: Optional[List[BucketEntry]] = None

    @property
    def uuid(self):
        return self.UUID

    @property
    def continuation_token(self):
        return self.ContinuationToken

    @property
    def flags(self):
        return self.Flags

    @property
    def entries(self):
        return [] if self.Entries is None else self.Entries


class BucketModel(BaseModel):
    """
    Represents the response from the API containing bucket info
    """

    name: str
    provider: str
    namespace: Optional[Namespace] = None

    def as_dict(self):
        return self.model_dump(exclude_none=True)

    def get_path(self) -> str:
        """
        Get the path representation of this bucket
        """
        namespace_path = self.namespace.get_path() if self.namespace else "@#"
        return f"{self.provider}/{namespace_path}/{self.name}/"


class BsummCtrlMsg(BaseModel):
    """
    Represents the bucket summary control message
    """

    uuid: str
    prefix: str
    cached: bool
    present: bool


class JobArgs(BaseModel):
    """
    Represents the set of args to pass when making a job-related request
    """

    id: str = ""
    kind: str = ""
    daemon_id: str = ""
    bucket: Optional[BucketModel] = None
    buckets: Optional[List[BucketModel]] = None

    def as_dict(self):
        return {
            "ID": self.id,
            "Kind": self.kind,
            "DaemonID": self.daemon_id,
            "Bck": self.bucket,
            "Buckets": self.buckets,
        }


class JobQuery(BaseModel):
    """
    Structure to send the API when querying the cluster for multiple jobs
    """

    active: bool = False
    kind: str = ""
    target: str = ""

    def as_dict(self):
        return {
            "kind": self.kind,
            "node": self.target,
            "show_active": self.active,
        }


class JobStatus(BaseModel):
    """
    Represents the response of an API query to fetch job status
    """

    uuid: str = ""
    err: str = ""
    end_time: int = 0
    aborted: bool = False


class ETLInfo(BaseModel):  # pylint: disable=too-few-public-methods,unused-variable
    """
    Represents the API response when querying an ETL
    """

    id: str = ""
    xaction_id: str = ""
    stage: str = ""
    obj_count: int = 0
    in_bytes: int = 0
    out_bytes: int = 0


class InitETLArgs(BaseModel):
    """
    Represents the args shared by ETL initialization with code or spec
    """

    name: str
    comm_type: str
    init_timeout: Optional[str]
    obj_timeout: Optional[str]
    direct_put: bool = False


class EnvVar(BaseModel):
    """
    Represents an environment variable
    """

    name: str
    value: str

    # pylint: disable=no-self-argument
    @field_validator("value", mode="before")
    def convert_to_str(cls, v):
        return str(v)

    def as_dict(self):
        return {
            "name": self.name,
            "value": self.value,
        }


class ETLRuntimeSpec(BaseModel):
    """
    Represents the ETL runtime message structure
    """

    image: str
    command: Optional[List[str]] = None
    env: Optional[List[EnvVar]] = None

    def as_dict(self) -> Dict[str, Any]:
        data: Dict[str, Any] = {"image": self.image}

        # only include if user passed a command
        if self.command is not None:
            data["command"] = self.command

        # only include if user passed env vars
        if self.env is not None:
            data["env"] = [ev.as_dict() for ev in self.env]

        return data


class ETLSpecMsg(InitETLArgs):
    """
    Simplified version for Init Spec ETL args
    """

    runtime: ETLRuntimeSpec

    def as_dict(self):
        return {
            "name": self.name,
            "communication": f"{self.comm_type}://",
            "init_timeout": self.init_timeout,
            "obj_timeout": self.obj_timeout,
            "support_direct_put": self.direct_put,
            "runtime": self.runtime.as_dict(),
        }


class ETLInitMsg(BaseModel):
    """
    Represents the API message structure for initializing an ETL
    """

    name: str
    communication: str
    init_timeout: Optional[str] = None
    obj_timeout: Optional[str] = None
    code: Optional[bytes] = None
    dependencies: Optional[bytes] = None
    chunk_size: int = 0
    runtime: Optional[Union[str, ETLRuntimeSpec]] = None

    @field_validator("code")
    def set_code(cls, code):  # pylint: disable=no-self-argument
        if code is not None:
            code = base64.b64decode(code)
        return code


class ETLObjError(BaseModel):
    """
    Represents an error encountered during ETL processing of an object
    """

    obj_name: str
    msg: str
    ecode: int


class ETLDetails(BaseModel):
    """
    Represents the API response of queries on single ETL details
    """

    init_msg: ETLInitMsg
    obj_errors: Optional[List[ETLObjError]] = None


class ETLNodeLogs(BaseModel):  # pylint: disable=too-few-public-methods
    """
    Represents decoded logs from a single ETL pod on one target node.
    """

    target_id: str = ""
    logs: str = ""


class PromoteAPIArgs(BaseModel):
    """
    Represents the set of args the sdk will pass to AIStore when making a promote request and
    provides conversion to the expected json format
    """

    target_id: str = ""
    source_path: str = ""
    object_name: str = ""
    recursive: bool = False
    overwrite_dest: bool = False
    delete_source: bool = False
    src_not_file_share: bool = False

    def as_dict(self):
        return {
            "tid": self.target_id,
            "src": self.source_path,
            "obj": self.object_name,
            "rcr": self.recursive,
            "ovw": self.overwrite_dest,
            "dls": self.delete_source,
            "notshr": self.src_not_file_share,
        }


class JobStats(BaseModel):
    """
    Represents performance statistics for a job.
    """

    objects: int = Field(default=0, alias="loc-objs")
    bytes: int = Field(default=0, alias="loc-bytes")
    out_objects: int = Field(default=0, alias="out-objs")
    out_bytes: int = Field(default=0, alias="out-bytes")
    in_objects: int = Field(default=0, alias="in-objs")
    in_bytes: int = Field(default=0, alias="in-bytes")
    model_config = {"populate_by_name": True}


class JobSnap(BaseModel):
    """
    Represents a snapshot of a job on a target node.
    """

    model_config = {"populate_by_name": True}

    id: str = Field(default="")
    kind: str = Field(default="")
    start_time: str = Field(default="", alias="start-time")
    end_time: str = Field(default="", alias="end-time")
    bucket: Optional[BucketModel] = Field(default=None, alias="bck")
    source_bck: Optional[BucketModel] = Field(default=None, alias="src-bck")
    destination_bck: Optional[BucketModel] = Field(default=None, alias="dst-bck")
    stats: Optional[JobStats] = Field(default=None)
    aborted: bool = Field(default=False)
    is_idle: bool = Field(default=False)
    abort_err: str = Field(default="", alias="abort-err")
    packed: int = Field(
        default=0, alias="glob.id"
    )  # Bitwise representation of the number of joggers, workers, and channel full status

    def unpack_glob_id(self) -> tuple[int, int, int]:
        """
        Unpack the `glob_id` into (njoggers, nworkers, chan_full).
        The packed value is a bitwise representation of the number of joggers, workers, and channel full status.
        """
        njoggers = self.packed & JOGGER_COUNT_MASK
        nworkers = (self.packed & WORKER_COUNT_MASK) >> WORKER_COUNT_SHIFT
        chbuf_cnt = (self.packed & CHANNEL_COUNT_MASK) >> CHANNEL_COUNT_SHIFT
        return njoggers, nworkers, chbuf_cnt


class AggregatedJobSnap(RootModel[Dict[str, List[JobSnap]]]):
    """
    Represents job snapshots grouped by target ID.
    """

    def list_snapshots(self) -> List[JobSnap]:
        """
        Returns a flat list of all job snapshots across all target nodes.
        """
        return [snap for snaps in self.root.values() for snap in snaps]

    def get_num_workers(self) -> int:
        """
        Return the nworkers from any one snapshot (as all are the same).
        """
        for snaps in self.root.values():
            if snaps:
                # unpack() → (njoggers, nworkers, chan_full)
                return snaps[0].unpack_glob_id()[1]
        return 0

    def all_idle(self) -> bool:
        """
        Check if all snapshots are idle, aborted, or have an abort error.
        """
        return all(s.is_idle or s.aborted or s.abort_err for s in self.list_snapshots())

    def any_aborted(self) -> bool:
        """
        Check if any snapshot is aborted or has an abort error.
        """
        return any(s.aborted or s.abort_err for s in self.list_snapshots())

    def idle_or_aborted(self) -> bool:
        """
        Done condition for an idle-kind wait: all snapshots are idle, or any
        snapshot is aborted. Mirrors the Go side, which stops waiting as soon
        as a single target reports aborted rather than requiring all targets.
        """
        return self.all_idle() or self.any_aborted()

    def any_finished(self) -> bool:
        """
        Check if any snapshot is finished (aborted, errored, or has valid end_time).
        """
        return any(
            s.aborted or s.abort_err or (s.end_time and s.end_time != GO_ZERO_TIME)
            for s in self.list_snapshots()
        )


class CopyBckMsg(BaseModel):
    """
    API message structure for copying a bucket
    """

    prefix: str = ""
    prepend: str
    dry_run: bool
    force: bool
    latest: bool
    sync: bool

    def as_dict(self):
        return {
            "prefix": self.prefix,
            "prepend": self.prepend,
            "dry_run": self.dry_run,
            "force": self.force,
            "latest-ver": self.latest,
            "synchronize": self.sync,
        }


class ListObjectsMsg(BaseModel):
    """
    API message structure for listing objects in a bucket
    """

    prefix: str
    page_size: int
    uuid: str
    props: str
    continuation_token: str
    flags: List[ListObjectFlag]
    target: str
    start_after: str = ""

    def as_dict(self):
        dict_rep = {
            "prefix": self.prefix,
            "pagesize": self.page_size,
            "uuid": self.uuid,
            "props": self.props,
            "continuation_token": self.continuation_token,
            "flags": str(ListObjectFlag.join_flags(self.flags)),
            "target": self.target,
        }
        # Matches `json:"start_after,omitempty"` on the daemon side (api/apc/lsmsg.go).
        if self.start_after:
            dict_rep["start_after"] = self.start_after
        return dict_rep


class CreateNBIMsg(BaseModel):
    """
    API message structure for creating a native bucket inventory.
    See api/apc/nbi.go CreateNBIMsg.
    """

    name: str = ""
    names_per_chunk: int = 0
    force: bool = False
    prefix: str = ""
    props: str = ""
    flags: str = "0"

    def as_dict(self):
        return self.model_dump(exclude_defaults=True)


class NBIInfo(BaseModel):
    """
    Information about a single native bucket inventory.
    See api/apc/nbi.go NBIInfo.
    """

    bucket: str = ""
    name: str = ""
    obj_name: str = ""
    size: int = 0
    prefix: str = ""
    started: int = 0
    finished: int = 0
    ntotal: int = 0
    smap_ver: int = 0
    chunks: int = 0
    nat: int = 0


class TransformBckMsg(BaseModel):
    """
    API message structure for requesting an etl transform on a bucket
    """

    etl_name: str
    etl_pipeline: Optional[List[str]] = None
    timeout: str

    def as_dict(self):
        return {
            "id": self.etl_name,
            "request_timeout": self.timeout,
            "pipeline": self.etl_pipeline,
        }


class TCBckMsg(BaseModel):
    """
    API message structure for transforming or copying between buckets.
    Can be used on its own for an entire bucket or encapsulated in TCMultiObj to apply only to a selection of objects
    """

    ext: Optional[Dict[str, str]] = None
    copy_msg: Optional[CopyBckMsg] = None
    transform_msg: Optional[TransformBckMsg] = None
    num_workers: Optional[int] = None
    cont_on_err: bool = False

    def as_dict(self):
        dict_rep = {}
        if self.ext:
            dict_rep["ext"] = self.ext
        if self.num_workers:
            dict_rep["num-workers"] = self.num_workers
        if self.cont_on_err:
            dict_rep["coer"] = self.cont_on_err
        if self.copy_msg:
            for key, val in self.copy_msg.as_dict().items():
                dict_rep[key] = val
        if self.transform_msg:
            for key, val in self.transform_msg.as_dict().items():
                dict_rep[key] = val
        return dict_rep


class PrefetchMsg(BaseModel):
    """
    API message structure for prefetching objects from remote buckets.
    """

    object_selection: Dict
    continue_on_err: bool
    latest: bool
    blob_threshold: Optional[int] = None
    num_workers: Optional[int] = None

    def as_dict(self):
        dict_rep = self.object_selection
        dict_rep["coer"] = self.continue_on_err
        dict_rep["latest-ver"] = self.latest
        if self.blob_threshold:
            dict_rep["blob-threshold"] = self.blob_threshold
        if self.num_workers:
            dict_rep["num-workers"] = self.num_workers
        return dict_rep


class TCMultiObj(BaseModel):
    """
    API message structure for transforming or copying multiple objects between buckets
    """

    to_bck: BucketModel
    tc_msg: Optional[TCBckMsg] = None
    continue_on_err: bool
    object_selection: Dict
    num_workers: Optional[int] = None

    def as_dict(self):
        dict_rep = self.object_selection
        if self.tc_msg:
            for key, val in self.tc_msg.as_dict().items():
                dict_rep[key] = val
        dict_rep["tobck"] = self.to_bck.model_dump()
        dict_rep["coer"] = self.continue_on_err
        if self.num_workers:
            dict_rep["num-workers"] = self.num_workers
        return dict_rep


class ArchiveMultiObj(BaseModel):
    """
    API message structure for multi-object archive requests
    """

    archive_name: str
    to_bck: BucketModel
    mime: Optional[str] = None
    include_source_name: bool = False
    allow_append: bool = False
    continue_on_err: bool = False
    object_selection: Dict

    def as_dict(self):
        dict_rep = self.object_selection
        dict_rep["archname"] = self.archive_name
        dict_rep["isbn"] = self.include_source_name
        dict_rep["aate"] = self.allow_append
        dict_rep["coer"] = self.continue_on_err
        if self.mime:
            dict_rep["mime"] = self.mime
        if self.to_bck:
            dict_rep["tobck"] = self.to_bck.model_dump()
        return dict_rep


class BlobMsg(BaseModel):
    """
    Represents the set of args the sdk will pass to AIStore when making a blob-download request
    and provides conversion to the expected json format
    """

    chunk_size: Optional[int] = None
    num_workers: Optional[int] = None
    latest: bool

    def as_dict(self):
        dict_rep = {
            "latest-ver": self.latest,
        }
        if self.chunk_size:
            dict_rep["chunk-size"] = self.chunk_size
        if self.num_workers:
            dict_rep["num-workers"] = self.num_workers
        return dict_rep


class MptCompletedPart(BaseModel):
    """
    Represents a part of a multipart upload
    """

    part_number: int
    etag: str = ""

    def as_dict(self):
        return {"part-number": self.part_number, "etag": self.etag}
