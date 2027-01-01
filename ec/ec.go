// Package ec provides erasure coding (EC) based data protection for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ec

// Invariant: a dropped CT (busy, expired, or rejected) is a loss of redundancy, never of data -
// the sender (or main) retains the full replica or its own CT; `ec-encode` with recover restores it.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/transport"
	"github.com/NVIDIA/aistore/xact/xreg"
)

// EC module provides data protection on a per bucket basis. By default, the
// data protection is off. To enable it, set the bucket EC configuration:
//	ECConf:
//		Enable: true|false    # enables or disables protection
//		DataSlices: [1-32]    # the number of data slices
//		ParitySlices: [1-32]  # the number of parity slices
//		ObjSizeLimit: 0       # replication versus erasure coding
//
// NOTE: replicating small object is cheaper than erasure encoding.
// The ObjSizeLimit option sets the corresponding threshold. Set it to the
// size (in bytes), or 0 (zero) to use the AIStore default 256KiB.
//
// NOTE: ParitySlices defines the maximum number of storage targets a cluster
// can loose but it is still able to restore the original object
//
// NOTE: Since small objects are always replicated, they always have only one
// data slice and #ParitySlices replicas
//
// NOTE: All slices and replicas must be on the different targets. The target
// list is calculated by HrwTargetList. The first target in the list is the
// "main" target that keeps the full object, the others keep only slices/replicas
//
// NOTE: All slices must be of the same size. So, the last slice can be padded
// with zeros. In most cases, padding results in the total size of data
// replicas being a bit bigger than the size of the original object.
//
// NOTE: Every slice and replica must have corresponding metadata file that is
// located in the same mountpath as its slice/replica
//
//
// EC local storage directories inside mountpaths:
//		/%ob/ - for main object and its replicas
//		/%ec/ - for object data and parity slices
//		/%mt/ - for metadata files
//
// How protection works.
//
// Object PUT:
// 1. The main target - the target responsible for keeping the full object
//	  data and for restoring the object if damaged - is selected by
//	  HrwTarget. A proxy delegates object PUT request to it.
// 2. The main target calculates all other targets to keep slices/replicas. For
//	  small files it is #ParitySlices, for big ones it #DataSlices+#ParitySlices
//	  targets.
// 3. If the object is small, the main target broadcast the replicas.
//    Otherwise, the target calculates data and parity slices, then sends them.
//
// Object GET:
// 1. The main target - the target that is responsible for keeping the full object
//	  data and for restoring the object becomes damaged - is determined by
//	  HrwTarget algorithm. A proxy delegates object GET request to it.
// 2. If the main target has the original object, it sends the data back
//    Otherwise it tries to look up it inside other mountpaths (if resilver
//	  is running) or on remote targets (if rebalance is running).
// 3. If everything fails and EC is enabled for the bucket, the main target
//	  initiates object restoration process:
//    - First, the main target requests for object's metafile from all targets
//	    in the cluster. If no target responds with a valid metafile, the object
//		is considered missing.
//    - Otherwise, the main target tries to download and restore the original data:
//      Replica case:
//	        The main target request targets which have valid metafile for a replica
//			one by one. When a target sends a valid object, the main target saves
//			the object to local storage and reuploads its replicas to the targets.
//      EC case:
//			The main target requests targets which have valid metafile for slices
//			in parallel. When all the targets respond, the main target starts
//			restoring the object, and, in case of success, saves the restored object
//			to local storage and sends recalculated data and parity slices to the
//			targets which must have a slice but are 'empty' at this moment.
// NOTE: the slices are stored on targets in random order, except the first
//	     PUT when the main target stores the slices in the order of HrwTargetList
//		 algorithm returns.

const (
	ActSplit   = "split"
	ActRestore = "restore"
	ActDelete  = "delete"

	RespStreamName = "ec-resp"
	ReqStreamName  = "ec-req"

	ActClearRequests  = "clear-requests"
	ActEnableRequests = "enable-requests"

	URLMeta = "meta" /// .. - metadata requests

	// EC switches to disk from SGL when memory pressure is high and the amount of
	// memory required to encode an object exceeds the limit
	objSizeHighMem = 50 * cos.MiB

	// deferred commit retry bounds; polling uses cos.PollSleepShort
	deferredCommitMin = hk.OldAgeNotifLso
	deferredCommitMax = hk.OldAgeXshortV
)

const invalOpcode = "invalid opcode"

type (
	onFin = func(lom *core.LOM, err error)

	// request - structure to request an object to be EC'ed or restored
	request struct {
		LIF      core.LIF   // object info
		Action   string     // what to do with the object (see Act* consts)
		ErrCh    chan error // for final EC result (used only in restore)
		Callback onFin

		putTime time.Time // time when the object is put into main queue
		tm      time.Time // to measure different steps
		IsCopy  bool      // replicate or use erasure coding
		rebuild bool      // true - internal request to re-encode, e.g., from ec-encode xaction

		baseline os.FileInfo // restore: destination when requested (nil: absent)
	}

	RequestsControlMsg struct {
		Action string
	}

	WriteArgs struct {
		MD          []byte      // CT's metafile content
		Reader      io.Reader   // CT content
		BID         uint64      // bucket ID
		Cksum       *cos.Cksum  // object checksum
		Generation  int64       // EC Generation
		Xact        core.Xact   // xaction that drives it
		Displace    *Metadata   // local slice to move to DisplaceFQN under the commit wlock (rebalance)
		DisplaceFQN string      // workfile for the displaced slice (same mountpath)
		Examined    *Metadata   // local metafile examined by the caller (nil: none, or Damaged)
		baseline    os.FileInfo // restore: destination when requested (nil: absent)
		onCommit    func(error) // receive callback; permits deferred commit
		workFQN     string      // already received private file (disk restore)
		NoWait      bool        // never wait on the object lock (cmn.ErrBusy)
		Damaged     bool        // examined local metafile failed to decode (the commit repairs it)
		Recheck     bool        // under the commit wlock, skip (ErrorCTChanged) when the local CT is no longer Examined
		restoring   bool        // use baseline instead of the destination at staging
	}

	// keeps temporarily a slice of object data until it is sent to remote node
	slice struct {
		obj        cos.ReadOpenCloser // the whole object or its replica
		reader     cos.ReadOpenCloser // used in encoding - a slice of `obj`
		writer     io.Writer          // for parity slices and downloading slices from other targets when restoring
		twg        *cos.TimeoutGroup  // for synchronous download (when restoring from slices)
		lom        *core.LOM          // for xattrs
		n          int64              // number of byte sent/received
		refCnt     atomic.Int32       // number of references
		workFQN    string             // FQN for temporary slice/replica
		cksum      *cos.Cksum         // checksum of the slice
		version    string             // version of the remote object
		rxErr      error              // failed to receive (e.g., truncated by the sender)
		generation int64              // generation carried by a restore response
		sliceID    int                // requested slice (zero for a replica)
	}

	// a source for data response: the data to send to the caller
	// If obj is not nil then after the reader is sent to the remote target,
	// the obj's counter is decreased. And if its value drops to zero the
	// allocated SGL is freed. This logic is required to send a set of
	// sliceReaders that point to the same SGL (broadcasting data slices)
	dataSource struct {
		reader   cos.ReadOpenCloser // a reader to sent to a remote target
		size     int64              // size of the data
		obj      *slice             // internal info about SGL slice
		metadata *Metadata          // object's metadata
		isSlice  bool               // is it slice or replica
		reqType  intraReqType       // request's type, slice/meta request/response
	}
)

type global struct {
	reqPool  sync.Pool
	pmm      *memsys.MMSA // memory manager slab/SGL allocator (pages)
	smm      *memsys.MMSA // ditto, bytes
	emptyReq request
	gen      *generationClock

	setIntraHdrs core.SetIntraHdrs
}

var g global

var (
	ErrorECDisabled = errors.New("EC is disabled for bucket")
	ErrorNoMetafile = errors.New("no metafile")
	ErrorNotFound   = errors.New("not found")

	// skipped receive or restore: the local CT is newer (nonfatal; nothing finalized)
	ErrorNewerGeneration = errors.New("newer EC generation exists")

	// transmission: the CT no longer matches the metadata it was selected by (skip; nonfatal)
	ErrorCTChanged = errors.New("EC content changed")

	errDamagedMetafile = errors.New("damaged metafile") // decode failure (vs I/O)
)

func Init(setIntraHdrs core.SetIntraHdrs) {
	g.pmm = core.T.PageMM()
	g.smm = core.T.ByteMM()
	g.setIntraHdrs = setIntraHdrs

	g.gen = &generationClock{last: time.Now().UnixNano()}

	xreg.RegBckXact(&getFactory{})
	xreg.RegBckXact(&putFactory{})
	xreg.RegBckXact(&rspFactory{})
	xreg.RegBckXact(&encFactory{})

	if err := initManager(); err != nil {
		cos.ExitLog("Failed to initialize EC manager:", err)
	}

	// listen to Smap updates
	sowner := core.T.Sowner()
	sowner.Listeners().Reg(ECM)
}

///////////
// slice //
///////////

// Free allocated memory and removes slice's temporary file
func (s *slice) free() {
	freeObject(s.obj)
	s.obj = nil
	if s.reader != nil {
		cos.Close(s.reader)
	}
	if s.writer != nil {
		switch w := s.writer.(type) {
		case *os.File:
			cos.Close(w)
		case *memsys.SGL:
			w.Free()
		default:
			debug.FailTypeCast(s.writer)
		}
	}
	if s.workFQN != "" {
		if err := cos.RemoveFile(s.workFQN); err != nil {
			nlog.Errorln(err)
		}
	}
}

// Decrease the number of links to the object (the initial number is set
// at slice creation time). If the number drops to zero the allocated
// memory/temporary file is cleaned up
func (s *slice) release() {
	if s.obj != nil || s.workFQN != "" {
		refCnt := s.refCnt.Dec()
		if refCnt < 1 {
			s.free()
		}
	}
}

func (s *slice) reopenReader() (reader cos.ReadOpenCloser, err error) {
	if s.reader != nil {
		var rc io.ReadCloser
		reader = s.reader
		switch r := reader.(type) {
		case *memsys.Reader:
			_, err = r.Seek(0, io.SeekStart)
		case *cos.SectionHandle:
			rc, err = r.Open()
			if err == nil {
				reader = rc.(cos.ReadOpenCloser)
			}
		default:
			debug.FailTypeCast(s.reader)
			err = fmt.Errorf("unsupported reader type: %T", s.reader)
		}
		return reader, err
	}

	if sgl, ok := s.obj.(*memsys.SGL); ok {
		reader = memsys.NewReader(sgl)
	} else if s.workFQN != "" {
		reader, err = cos.NewFileHandle(s.workFQN)
	} else {
		debug.FailTypeCast(s.obj)
		err = fmt.Errorf("unsupported obj type: %T", s.obj)
	}
	return reader, err
}

//
// misc. utils
//

func allocateReq(action string, lif core.LIF) (req *request) {
	if v := g.reqPool.Get(); v != nil {
		req = v.(*request)
	} else {
		req = &request{}
	}
	req.Action = action
	req.LIF = lif
	return
}

func freeReq(req *request) {
	*req = g.emptyReq
	g.reqPool.Put(req)
}

// SliceSize returns the size of one slice that EC will create for the object
func SliceSize(fileSize int64, slices int) int64 {
	return (fileSize + int64(slices) - 1) / int64(slices)
}

// Monitoring the background transferring of replicas and slices requires
// a unique ID for each of them. Because of all replicas/slices of an object have
// the same names, cluster.Uname is not enough to generate unique ID. Adding an
// extra prefix - an identifier of the destination - solves the issue
func unique(prefix string, bck *meta.Bck, objName string) string {
	var (
		uname = bck.MakeUname(objName)
		l     = cos.PackedStrLen(prefix) + 1 + cos.PackedBytesLen(uname)
		pack  = cos.NewPacker(nil, l)
	)
	pack.WriteString(prefix)
	pack.WriteUint8(filepath.Separator)
	pack.WriteBytes(uname)
	b := pack.Bytes()
	debug.Assert(len(b) == l, len(b), " vs ", l)
	return cos.UnsafeS(b)
}

func IsECCopy(size int64, ecConf *cmn.ECConf) bool {
	return size < ecConf.ObjSizeLimit || ecConf.ObjSizeLimit == cmn.ObjSizeToAlwaysReplicate
}

// returns whether EC must use disk instead of keeping everything in memory.
// Depends on available free memory and size of an object to process
func useDisk(objSize int64, config *cmn.Config) bool {
	if config.EC.DiskOnly {
		nlog.Infoln("config: using disk")
		return true
	}
	memPressure := g.pmm.Pressure()
	switch memPressure {
	case memsys.OOM, memsys.PressureExtreme:
		nlog.Warningln("using disk")
		return true
	case memsys.PressureHigh:
		use := objSize > objSizeHighMem
		nlog.Infoln("use disk:", use, "[", objSize, objSizeHighMem, "]")
		return use
	default:
		return false
	}
}

// Frees allocated memory if it is SGL or closes the file handle if regular file
func freeObject(r any) {
	if r == nil {
		return
	}
	switch handle := r.(type) {
	case *memsys.SGL:
		if handle != nil {
			handle.Free()
		}
	case *core.LomHandle:
		if handle != nil {
			// few slices share the same handle, on error all release everything
			_ = handle.Close()
		}
	case *sendROC:
		if handle != nil {
			cos.Close(handle)
		}
	case *os.File:
		if handle != nil {
			cos.Close(handle)
		}
	default:
		debug.FailTypeCast(r)
	}
}

// removes all temporary slices in case of erasure coding failure
func freeSlices(slices []*slice) {
	for _, s := range slices {
		if s != nil {
			s.free()
		}
	}
}

// RequestECMeta returns an EC metadata found on a remote target.
func RequestECMeta(bck *cmn.Bck, objName string, si *meta.Snode, client *http.Client) (*Metadata, error) {
	return requestECMeta(bck, objName, si, client, "", 0)
}

func requestECMeta(bck *cmn.Bck, objName string, si *meta.Snode, client *http.Client, senderBase string, generation int64) (*Metadata, error) {
	path := apc.URLPathEC.Join(URLMeta, bck.Name, cmn.EscapeObjName(objName))
	query := url.Values{}
	query = bck.AddToQuery(query)
	if senderBase != "" {
		query.Set(apc.QparamECLegacyBase, senderBase)
		query.Set(apc.QparamECGeneration, strconv.FormatInt(generation, 10))
	}
	url := si.URL(cmn.NetIntraControl) + path
	rq, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, http.NoBody)
	if err != nil {
		return nil, err
	}
	rq.URL.RawQuery = query.Encode()
	// finally
	g.setIntraHdrs(rq)

	// do
	resp, err := client.Do(rq) //nolint:bodyclose // closed inside cos.Close
	if err != nil {
		return nil, err
	}

	// handle ret
	defer cos.Close(resp.Body)
	if resp.StatusCode == http.StatusNotFound {
		return nil, cos.NewErrNotFound(core.T, bck.Cname(objName))
	}
	if resp.StatusCode != http.StatusOK {
		return nil, cmn.NewErrFailedTo(core.T, "request ec md", bck.Cname(objName), err)
	}
	return MetaFromReader(resp.Body, resp.ContentLength)
}

// WriteSliceAndMeta receives into private files, then commits slice and metadata under one wlock.
func WriteSliceAndMeta(hdr *transport.ObjHdr, args *WriteArgs) error {
	ct, err := core.NewCTFromBO(meta.CloneBck(&hdr.Bck), hdr.ObjName, fs.ECSliceCT)
	if err != nil {
		if args.onCommit != nil {
			args.onCommit(err)
		}
		return err
	}
	c := newWriteCtx(ct, nil, args)
	if err := c.stage(args, hdr.ObjAttrs.Size); err != nil {
		c.finish(err)
		return err
	}
	return c.submit()
}

// WriteReplicaAndMeta receives into private files, then commits replica and metadata under one wlock.
func WriteReplicaAndMeta(lom *core.LOM, args *WriteArgs) error {
	c := newWriteCtx(core.NewCTFromLOM(lom, fs.ObjCT), lom, args)
	if err := c.stage(args, lom.Lsize(true)); err != nil {
		c.finish(err)
		return err
	}
	return c.submit()
}

//////////////
// writeCtx //
//////////////

// private files belong to this context until committed or discarded
type writeCtx struct {
	ct             *core.CT
	meta           CT
	lom            *core.LOM // nil for a slice
	attrs          cmn.ObjAttrs
	before         os.FileInfo
	work, metaWork string
	generation     int64
	bck            *meta.Bck // bucket incarnation at receive time
	bid            uint64    // sender's bucket ID (zero when unknown)
	xctn           core.Xact
	onCommit       func(error)
	displace       *Metadata // (see WriteArgs.Displace)
	displaceFQN    string
	noWait         bool
	examined       *Metadata // (see WriteArgs.Examined)
	damaged        bool
	recheck        bool
	deadline       int64 // deferred commit: fail (cmn.ErrBusy) when still busy past this time (mono)
	retryAt        int64 // deferred commit: next attempt to take the object lock (mono)
	cloned         bool
}

func newWriteCtx(ct *core.CT, lom *core.LOM, args *WriteArgs) *writeCtx {
	c := &writeCtx{
		ct: ct, meta: CT{ct.Clone(fs.ECMetaCT)}, lom: lom,
		generation: args.Generation, bid: args.BID, xctn: args.Xact, onCommit: args.onCommit,
		displace: args.Displace, displaceFQN: args.DisplaceFQN, noWait: args.NoWait,
		examined: args.Examined, damaged: args.Damaged, recheck: args.Recheck,
	}
	c.bck = ct.Bck() // (NewCTFromLOM clones the LOM's bucket, props included)
	c.work = ct.GenFQN(fs.WorkCT, "ec-recv")
	c.metaWork = ct.GenFQN(fs.WorkCT, "ec-meta")
	return c
}

// receive and validate before taking the object wlock
func (c *writeCtx) stage(args *WriteArgs, size int64) error {
	var md Metadata
	if err := cos.NewUnpacker(args.MD).ReadAny(&md); err != nil {
		return fmt.Errorf("ec-stage %s: %w", c.ct.Cname(), err)
	}
	if c.generation != 0 && md.Generation != c.generation {
		return fmt.Errorf("ec-stage %s: inconsistent generation", c.ct.Cname())
	}
	expected := args.Cksum
	value := md.CksumValue
	if c.lom != nil {
		value = md.ObjCksum
		version := c.lom.ObjAttrs().Version() // receive handles need not be loaded
		if md.SliceID != 0 || md.Size != size ||
			(md.ObjVersion != "" && version != "" && md.ObjVersion != version) {
			return fmt.Errorf("ec-stage %s: replica attributes differ from EC metadata", c.ct.Cname())
		}
	} else if md.SliceID == 0 || SliceSize(md.Size, md.Data) != size {
		return fmt.Errorf("ec-stage %s: slice attributes differ from EC metadata", c.ct.Cname())
	}
	if value != "" {
		cksum := cos.NewCksum(md.CksumType, value)
		if !cos.NoneC(expected) && !expected.Equal(cksum) {
			return cos.NewErrDataCksum(expected, cksum, c.ct.Cname())
		}
		expected = cksum
	}
	cksumType := cos.ChecksumNone
	if c.lom != nil {
		c.attrs.CopyFrom(c.lom.ObjAttrs(), false /*skip checksum*/)
		if md.ObjVersion != "" {
			c.attrs.SetVersion(md.ObjVersion)
		}
		cksumType = c.lom.CksumType()
		if args.restoring {
			c.before = args.baseline // not after the download (see Manager.Recover)
		} else {
			c.before, _ = replicaFileInfo(c.lom)
		}
	}
	if !cos.NoneC(expected) {
		cksumType = expected.Ty()
	}
	buf, slab := g.pmm.Alloc()
	defer slab.Free(buf)
	var (
		cksum *cos.CksumHash
		err   error
	)
	if args.workFQN == "" {
		cksum, err = cos.SaveReader(c.work, args.Reader, buf, cksumType, size)
	} else {
		// disk restore already received this private file; validate without copying it again
		c.work = args.workFQN
		var n int64
		n, cksum, err = cos.CopyAndChecksum(io.Discard, args.Reader, nil, cksumType)
		if err == nil && n != size {
			err = fmt.Errorf("ec-commit: size %d, expected %d", n, size)
		}
	}
	if err != nil {
		return err
	}
	if !cos.NoneC(expected) && !expected.Equal(&cksum.Cksum) {
		return cos.NewErrDataCksum(expected, &cksum.Cksum, c.ct.Cname())
	}
	if c.lom != nil {
		c.attrs.Size = size
		c.attrs.Cksum = cos.NoneCksum
		if cksum != nil {
			c.attrs.Cksum = &cksum.Cksum
		}
		if c.attrs.Atime == 0 {
			c.attrs.Atime = time.Now().UnixNano()
		}
		if c.lom.IsFeatureSet(feat.FsyncPUT) {
			fh, err := os.OpenFile(c.work, os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			err = fh.Sync()
			cos.Close(fh)
			if err != nil {
				return err
			}
		}
	}
	_, err = cos.SaveReader(c.metaWork, bytes.NewReader(args.MD), buf, cos.ChecksumNone, int64(len(args.MD)))
	return err
}

func (c *writeCtx) submit() error {
	if !c.ct.TryLock(true) {
		if c.noWait {
			err := cmn.NewErrBusy("object", c.ct.Cname())
			c.finish(err)
			return err
		}
		if c.onCommit != nil {
			// receive callbacks must not wait behind a transmission rlock
			r := ECM.RestoreBckPutXact(c.ct.Bck())
			j := r.putJoggers[c.ct.Mountpath().Path]
			if j == nil {
				err := fmt.Errorf("ec-commit: lost mountpath %s", c.ct.Mountpath().Path)
				c.finish(err)
				return err
			}
			if c.lom != nil {
				c.lom = c.lom.Clone()
				c.cloned = true
			}
			return j.queueCommit(c)
		}
		// restore callers require the commit result
		c.ct.Lock(true)
	}
	err := c.commit()
	c.ct.Unlock(true)
	c.finish(err)
	return err
}

// called under the object wlock; no readers or network calls here
func (c *writeCtx) commit() error {
	if c.xctn != nil && c.xctn.IsAborted() {
		return c.xctn.AbortErr()
	}
	if err := c.checkBck(); err != nil {
		return err
	}
	if c.generation != 0 || c.recheck {
		var (
			cur     *Metadata
			present = true
		)
		md, err := c.meta.LoadMetafile()
		switch {
		case err == nil:
			if c.generation != 0 && md.Generation > c.generation {
				return ErrorNewerGeneration
			}
			cur = md
		case cos.IsNotExist(err):
			present = false
		case errors.Is(err, errDamagedMetafile):
			// validated replacement repairs it
			nlog.Warningln("ec-commit:", err)
		default:
			return err
		}
		// the local CT must still be the one the caller examined
		if c.recheck && !c.isExamined(cur, present) {
			return fmt.Errorf("%s: %w", c.ct.Cname(), ErrorCTChanged)
		}
	}
	if c.lom != nil {
		after, err := replicaFileInfo(c.lom)
		if err != nil && !cos.IsNotExist(err) {
			return err
		}
		if !sameFileState(c.before, after) {
			return fmt.Errorf("ec-commit: %s changed while receiving", c.ct.Cname())
		}
		if err := c.lom.Load(false /*cache it*/, true /*locked*/); err != nil {
			if !cos.IsNotExist(err) {
				return err
			}
			c.lom.Reset()
		}
		c.lom.CopyAttrs(&c.attrs, false /*skip checksum*/) // (keeps orig_fntl)
	}
	if c.displace == nil {
		return c.finalize()
	}
	if err := c.displaceSlice(); err != nil {
		return err
	}
	if err := c.finalize(); err != nil {
		if errU := c.undoDisplace(); errU != nil {
			nlog.Errorln("ec-commit: restore displaced slice", c.ct.Cname(), errU)
		}
		return err
	}
	return nil
}

// under wlock: move the local slice out of the way only if it is still the one examined
func (c *writeCtx) displaceSlice() error {
	match, err := c.isDisplaced()
	if cos.IsNotExist(err) || (err == nil && !match) {
		return ErrorCTChanged
	}
	if err != nil {
		return err
	}
	err = cos.Rename(c.ct.GenFQN(fs.ECSliceCT), c.displaceFQN) // (same mountpath)
	if cos.IsNotExist(err) {
		return ErrorCTChanged // removed after selection
	}
	return err
}

// under wlock: move the displaced slice back if nothing replaced it; otherwise remove it
func (c *writeCtx) undoDisplace() error {
	fqn := c.ct.GenFQN(fs.ECSliceCT)
	if _, err := os.Stat(fqn); err != nil {
		if !cos.IsNotExist(err) {
			return err
		}
		match, err := c.isDisplaced()
		if err != nil {
			return err // unknown state: retain the displaced data
		}
		if match {
			return cos.Rename(c.displaceFQN, fqn)
		}
	}
	return cos.RemoveFile(c.displaceFQN)
}

// unchanged since examined: (generation, slice ID) and placement (see reb findEmptyTarget)
// (cur == nil && present: damaged metafile)
func (c *writeCtx) isExamined(cur *Metadata, present bool) bool {
	switch {
	case c.damaged:
		return cur == nil && present
	case c.examined == nil:
		return !present
	}
	return cur != nil && cur.Generation == c.examined.Generation && cur.SliceID == c.examined.SliceID &&
		cur.FullReplica == c.examined.FullReplica && maps.Equal(cur.Daemons, c.examined.Daemons)
}

// local metafile still has the displaced slice's (generation, slice ID)
func (c *writeCtx) isDisplaced() (bool, error) {
	cur, err := c.meta.LoadMetafile()
	if err != nil {
		return false, err
	}
	return cur.Generation == c.displace.Generation && cur.SliceID == c.displace.SliceID, nil
}

// keep the current pair until the replacement is complete (no extra copy of the data):
// - finalize the metafile first, keeping the previous one in memory
// - then replace the data (atomic rename: the destination never goes missing)
// - if the data step fails before replacing, restore the previous metafile
// - (a replica can still fail after replacing, in PersistMain - as a regular PUT would)
func (c *writeCtx) finalize() error {
	prev, err := os.ReadFile(c.meta.FQN())
	if err != nil && !cos.IsNotExist(err) {
		return err
	}
	if err := cos.Rename(c.metaWork, c.meta.FQN()); err != nil {
		return err
	}
	if replaced, err := c.finalizeData(); err != nil {
		if replaced {
			c.removeCommitted()
		} else {
			c.restoreMeta(prev)
		}
		return err
	}
	// bucket destruction does not take the object lock
	if err := c.checkBck(); err != nil {
		c.removeCommitted()
		return err
	}
	return nil
}

// return true once the destination holds the new data
func (c *writeCtx) finalizeData() (replaced bool, _ error) {
	if c.lom == nil {
		if err := cos.Rename(c.work, c.ct.FQN()); err != nil {
			return false, err
		}
		return true, nil
	}
	if err := c.lom.RenameFinalize(c.work); err != nil {
		return false, err
	}
	if c.lom.HasCopies() {
		if err := c.lom.DelAllCopies(); err != nil {
			nlog.Warningln("ec-commit:", err)
		}
	}
	return true, c.lom.PersistMain(false /*isChunked*/)
}

// put the previous metafile back (or remove the new one when there was none);
// never leave the new metafile over the old data:
// - failing that, remove the new metafile
// - failing that as well, remove the old data (EC restores it) and run FSHC
func (c *writeCtx) restoreMeta(prev []byte) {
	const tag = "ec-commit rollback:"
	if c.lom != nil {
		c.lom.UncacheDel()
	}
	if prev != nil {
		err := c.meta.Write(bytes.NewReader(prev), int64(len(prev)), "")
		if err == nil {
			return
		}
		nlog.Errorln(tag, "write prev metafile", err)
	}
	err := cos.RemoveFile(c.meta.FQN())
	if err == nil {
		return
	}
	nlog.Errorln(tag, "rm new metafile", err)
	core.T.FSHC(err, c.ct.Mountpath(), c.meta.FQN())
	if err := cos.RemoveFile(c.dataFQN()); err != nil {
		nlog.Errorln(tag, "rm main replica", err)
	}
}

func (c *writeCtx) dataFQN() string {
	if c.lom != nil {
		return c.lom.FQN
	}
	return c.ct.FQN()
}

// same bucket: the sender's (when known) and the current one in the BMD
func (c *writeCtx) checkBck() error {
	if c.bid != 0 && c.bid != c.bck.Props.BID {
		return cmn.NewErrObjDefunct(c.ct.Cname(), c.bid, c.bck.Props.BID)
	}
	return recheckBck(c.bck, c.ct.Cname())
}

// (bucket, BID) unchanged in the current BMD
func recheckBck(bck *meta.Bck, cname string) error {
	cur := meta.CloneBck(bck.Bucket())
	if err := cur.InitNoBackend(core.T.Bowner()); err != nil {
		return err
	}
	if !cur.Equal(bck, true /*same BID*/, false /*same backend*/) {
		return cmn.NewErrObjDefunct(cname, bck.Props.BID, cur.Props.BID)
	}
	return nil
}

func sameFileState(a, b os.FileInfo) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func replicaFileInfo(lom *core.LOM) (os.FileInfo, error) {
	return os.Stat(lom.FQN)
}

// only remove finalized files while still holding the wlock
func (c *writeCtx) removeCommitted() {
	if c.lom != nil {
		c.lom.UncacheDel()
	}
	for _, fqn := range []string{c.dataFQN(), c.meta.FQN()} {
		if err := cos.RemoveFile(fqn); err != nil {
			nlog.Errorln("ec-commit cleanup:", err)
		}
	}
}

func (c *writeCtx) finish(err error) {
	for _, fqn := range []string{c.work, c.metaWork} {
		if e := cos.RemoveFile(fqn); e != nil {
			nlog.Errorln("ec-commit cleanup:", e)
		}
	}
	if c.cloned {
		core.FreeLOM(c.lom)
	}
	if c.onCommit != nil {
		c.onCommit(err)
	}
}

// lom <= transport.ObjHdr
func AllocLomFromHdr(hdr *transport.ObjHdr) (*core.LOM, error) {
	lom := &core.LOM{ObjName: hdr.ObjName}
	if err := lom.InitCmnBck(&hdr.Bck); err != nil {
		return nil, err
	}
	lom.CopyAttrs(&hdr.ObjAttrs, false /*skip checksum*/)
	return lom, nil
}

func errLossMpath(r core.Xact, lom *core.LOM) error {
	return fmt.Errorf("%s: loss of a mountpath [%s, %s]", r.Name(), lom, lom.Mountpath())
}
