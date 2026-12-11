// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */

//go:generate go run ../tools/gendocs/
package ais

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmd/authn/tok"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/archive"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/k8s"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/stats"
	"github.com/NVIDIA/aistore/xact"
	"github.com/NVIDIA/aistore/xact/xreg"

	jsoniter "github.com/json-iterator/go"
)

const (
	lsotag = "list-objects"

	badArchRequest = "bad archive request"
)

type (
	nodeRegPool []cluMeta

	// proxy runner
	primary struct {
		reg struct {
			pool         nodeRegPool // bootstrap (see ais/earlystart)
			nodeVersions sync.Map    // observed node versions (node ID => version string); an absent entry is unknown
			mpl          sync.RWMutex
		}

		wver          atomic.Int64 // startup weights: 0 - not involved, -1 - pending, otherwise reconciled Smap version
		fastKalive    atomic.Bool  // can accept fast keepalives
		membershipTxn atomic.Bool  // admin-initiated membership change
		startingUp    bool         // primary startup (accessed under Smap lock)
	}
	proxy struct {
		ic         ic
		authn      *authManager
		metasyncer *metasyncer
		lstcoReg   lstcoReg
		rproxy     reverseProxy
		ec         ecToggle

		htrun // common w/ target

		notifs notifs

		remais remaisCache

		pagecache pgc // list-objects pages: [x-list UUID, target] => pages

		settingNewPrimary atomic.Bool // when executing "set new primary" request (transition)

		// primary-only
		prim *primary
	}
)

type (
	// action message with its own original payload
	actMsgRaw struct {
		msg  *apc.ActMsg
		body []byte
	}
)

// interface guard
var _ cos.Runner = (*proxy)(nil)

func (*proxy) Name() string { return apc.Proxy } // as cos.Runner

func (p *proxy) primary() *primary {
	debug.Func(func() { debug.Assert(p.prim != nil, p.String()) })
	return p.prim
}

func (p *proxy) iniPrimaryState() {
	if p.prim == nil {
		p.prim = &primary{}
	}
}

func (p *proxy) init(config *cmn.Config) {
	p.initPhase1(config)

	// (a) get node ID from command-line or env var (see envDaemonID()); outside K8s, must match (b) if exists
	// (b) outside K8s: load existing ID from the file stored under local config `confdir` (compare w/ target)
	// (c) K8s: retain legacy MY_NODE-derived ID when local Smap records it
	// (d) derive node ID from K8s pod identity, when requested (see podDaemonID())
	// (e) K8s: hash K8s node name
	// (f) generate a new one (genDaemonID())
	// - in that sequence
	// - persist outside K8s only; K8s IDs get recomputed at every startup
	pid, err := initPID(config)
	if err != nil {
		cos.ExitLog(err) // FATAL
	}

	keyPair := p.newKeyPair(pid, apc.Proxy)
	p.si.Init(pid, apc.Proxy, keyPair.VerifyingKey)

	memsys.Init(p.SID(), p.SID(), config)

	debug.Assert(p.si.IDDigest != 0)
	cos.InitShortID(p.si.IDDigest)

	if network, err := _parseCIDR(env.AisLocalRedirectCIDR, ""); err != nil {
		cos.ExitLog(err) // FATAL
	} else {
		p.si.LocalNet = network
		nlog.Infoln("using local redirect CIDR:", network.String())
	}

	daemon.rg.add(p)

	ps := &stats.Prunner{}
	startedUp := ps.Init(p) // (+ reg common metrics)
	daemon.rg.add(ps)
	p.statsT = ps

	k := newPalive(p, ps, startedUp)
	daemon.rg.add(k)
	p.keepalive = k

	m := newMetasyncer(p)
	daemon.rg.add(m)
	p.metasyncer = m

	// shared streams
	p.ec.init()
}

// select a proxy ID and persist it outside K8s
func initPID(config *cmn.Config) (string, error) {
	var (
		pid    = envDaemonID(apc.Proxy)
		src    string
		loaded string
	)
	// K8s proxies have no pod <=> node affinity
	if !k8s.IsK8s() {
		var err error
		if loaded, err = readProxyID(config); err != nil {
			return "", err
		}
	}
	if pid != "" {
		if err := cos.ValidateDaemonID(pid); err != nil {
			return "", fmt.Errorf("invalid proxy ID from command-line or env: %w", err)
		}
		if loaded != "" && loaded != pid {
			return "", fmt.Errorf("proxy ID mismatch: %q (command-line or env) vs %q (%s)", pid, loaded, fname.ProxyID)
		}
		src = "command-line or env"
	} else {
		if loaded != "" {
			nlog.Infof("Initialized %s from file %q", meta.Pname(loaded), fname.ProxyID)
			return loaded, nil
		}
		if pid = _loadPre53PID(config); pid != "" {
			src = "legacy K8s ID recorded in Smap"
		} else if pid = podDaemonID(apc.Proxy); pid != "" {
			src = "K8s pod identity"
		} else if k8s.IsK8s() {
			pid = cos.HashK8sProxyID(k8s.NodeName)
			src = "K8s node name " + k8s.NodeName
		} else {
			pid = genDaemonID(apc.Proxy, config)
			debug.AssertNoErr(cos.ValidateDaemonID(pid))
			src = "randomly generated ID"
		}
	}
	if !k8s.IsK8s() {
		if err := os.WriteFile(filepath.Join(config.ConfigDir, fname.ProxyID), []byte(pid), cos.PermRWR); err != nil {
			return "", fmt.Errorf("failed to persist %s: %w", meta.Pname(pid), err)
		}
	}
	nlog.Infoln("Initialized", meta.Pname(pid), "from", src)
	return pid, nil
}

// K8s: return legacy MY_NODE-derived ID if local Smap records it (and does not record the pod-derived one)
// - same as pre-5.3: proxy ID follows K8s node, whichever pod runs there (and at whichever IP)
func _loadPre53PID(config *cmn.Config) string {
	if !k8s.IsK8s() {
		return ""
	}
	smap, err := _loadSmap(filepath.Join(config.ConfigDir, fname.Smap))
	if err != nil {
		return ""
	}

	source, _ := podIDSource()
	pod, ns := os.Getenv(env.AisK8sPod), os.Getenv(env.AisK8sNamespace)
	if scope, ok := parsePodIDSource(source); ok && pod != "" && ns != "" {
		if smap.GetProxy(derivePodID(apc.Proxy, ns, pod, scope)) != nil {
			return ""
		}
	}
	if pid := cos.HashK8sProxyID(k8s.NodeName); smap.GetProxy(pid) != nil {
		return pid
	}
	return ""
}

func readProxyID(config *cmn.Config) (string, error) {
	fpath := filepath.Join(config.ConfigDir, fname.ProxyID)
	b, err := os.ReadFile(fpath)
	if err != nil {
		if cos.IsNotExist(err) {
			return "", nil
		}
		return "", fmt.Errorf("failed to read proxy ID %q: %w", fpath, err)
	}
	pid := string(b)
	if err := cos.ValidateDaemonID(pid); err != nil {
		return "", fmt.Errorf("invalid proxy ID in %q: %w", fpath, err)
	}
	return pid, nil
}

func (p *proxy) pready(smap *smapX, withRR bool /* also check readiness to rebalance */) error {
	const msg = "%s primary: not ready yet "
	debug.AssertFunc(func() bool { return smap == nil || smap.IsPrimary(p.si) })

	if !p.ClusterStarted() {
		return fmt.Errorf(msg+"(cluster is starting up)", p)
	}
	if withRR && p.owner.rmd.starting.Load() {
		return fmt.Errorf(msg+"(finalizing global rebalancing state)", p)
	}
	return nil
}

// start proxy runner
func (p *proxy) Run() error {
	config := cmn.GCO.Get()
	p.htrun.initPhase2(config)
	p.owner.bmd = newBMDOwnerPrx(config, &p.pagecache)
	p.owner.etl = newEtlMDOwnerPrx(config)

	p.owner.bmd.init() // initialize owner and load BMD
	p.owner.etl.init() // initialize owner and load EtlMD

	core.Pinit()

	// startup sequence - see earlystart.go for the steps and commentary
	p.bootstrap()

	p.authn = newAuthManager(config, p.statsT)

	p.rproxy.init()

	p.notifs.init(p)
	p.ic.init(p)
	p.pagecache.init()
	stats.RegSmapMetrics(p.owner.smap)

	p.initRecvHandlers()

	nlog.Infoln(cmn.NetPublic+":", "\t\t", p.si.PubNet.URL)
	if p.si.PubNet.URL != p.si.ControlNet.URL {
		nlog.Infoln(cmn.NetIntraControl+":", "\t", p.si.ControlNet.URL)
	}
	if p.si.PubNet.URL != p.si.DataNet.URL {
		nlog.Infoln(cmn.NetIntraData+":", "\t", p.si.DataNet.URL)
	}

	return p.htrun.run(config)
}

// register API handlers
// NOTE explicit (apc.Reverse, apc.Cluster, apc.Daemon) split -
// with added netServer's ConnContext() wiring the corresponding compile-time `isPub`
// delineation can be simplified out (see reqIsPub asserts in the code)
func (p *proxy) initRecvHandlers() {
	networkHandlers := make([]networkHandler, 0, 28)
	networkHandlers = append(networkHandlers,
		// (pub + control): apc.Reverse
		networkHandler{r: apc.Reverse, h: p.revPubHandler, net: accessNetPublic},
		networkHandler{r: apc.Reverse, h: p.revCtrlHandler, net: accessNetIntraControl},

		// (pub + control): apc.Cluster
		networkHandler{r: apc.Cluster, h: p.cluPubHandler, net: accessNetPublic},
		networkHandler{r: apc.Cluster, h: p.cluCtrlHandler, net: accessNetIntraControl},

		// (pub + control): apc.Daemon
		networkHandler{r: apc.Daemon, h: p.daePubHandler, net: accessNetPublic},
		networkHandler{r: apc.Daemon, h: p.daeCtrlHandler, net: accessNetIntraControl},
		networkHandler{r: apc.Buckets, h: p.bckPubHandler, net: accessNetPublic},
		networkHandler{r: apc.Buckets, h: p.bckCtrlHandler, net: accessNetIntraControl},

		// pub-net handlers
		networkHandler{r: apc.Objects, h: p.objectHandler, net: accessNetPublic},
		networkHandler{r: apc.Download, h: p.dloadHandler, net: accessNetPublic},
		networkHandler{r: apc.ETL, h: p.etlHandler, net: accessNetPublic},

		networkHandler{r: apc.IC, h: p.ic.handler, net: accessNetIntraControl},
		networkHandler{r: apc.Tokens, h: p.tokenHandler, net: accessNetPublic},

		networkHandler{r: apc.Metasync, h: p.metasyncHandler, net: accessNetIntraControl},

		// TODO:
		// - accessNetPublicControl is a union (pub) and (control);
		// - to enforce intra-cluster headers and sign/verify (if enabled):
		// - follow-up on 0cd8ff1078ee "access control: split public and intra-control handlers"
		networkHandler{r: apc.Health, h: p.healthHandler, net: accessNetPublicControl},

		networkHandler{r: apc.Vote, h: p.voteHandler, net: accessNetIntraControl},
		networkHandler{r: apc.Notifs, h: p.notifs.handler, net: accessNetIntraControl},
		networkHandler{r: apc.EC, h: p.ecHandler, net: accessNetIntraControl},

		// machine learning
		networkHandler{r: apc.ML, h: p.mlHandler, net: accessNetPublic},

		// S3 compatibility
		networkHandler{r: "/" + apc.S3, h: p.s3Handler, net: accessNetPublic},

		// "easy URL"
		networkHandler{r: "/" + apc.GSScheme, h: p.easyURLHandler, net: accessNetPublic},
		networkHandler{r: "/" + apc.AZScheme, h: p.easyURLHandler, net: accessNetPublic},
		networkHandler{r: "/" + apc.AISScheme, h: p.easyURLHandler, net: accessNetPublic},

		// S3 compatibility, depending on feature flag
		networkHandler{r: "/", h: p.rootHandler, net: accessNetPublic},

		// plus:
		// - PromHandler() at "/metrics" (see ais/htrun)
		// - dsort stub (removed; see ais/dsort_hdl_stub.go)
	)
	networkHandlers = p.regDsortStub(networkHandlers)
	p.regNetHandlers(networkHandlers)
}

func (p *proxy) joinCluster(action string, primaryURLs ...string) (status int, err error) {
	var cm *cluMeta
	cm, status, err = p.htrun.joinCluster(nil /*htext*/, primaryURLs)

	if err == nil && cm != nil {
		err = p.recvCluMeta(cm, action, "")
	}
	return
}

// apart from minor, albeit subtle, differences between `t.joinCluster` vs `p.joinCluster`
// this method is otherwise identical to t.gojoin (TODO: unify)
func (p *proxy) gojoin(config *cmn.Config) {
	var (
		smap      = p.owner.smap.get()
		pub, ctrl string
	)
	if smap.Primary != nil && smap.Version > 0 {
		pub = smap.Primary.URL(cmn.NetPublic)
		ctrl = smap.Primary.URL(cmn.NetIntraControl)
	}
	nsti := p.pollClusterStarted(config, smap.Primary)
	if nlog.Stopping() {
		return
	}

	if nsti != nil {
		// (primary changed)
		pub, ctrl = nsti.Smap.Primary.PubURL, nsti.Smap.Primary.CtrlURL
		if status, err := p.joinCluster(apc.ActSelfJoinProxy, ctrl, pub); err != nil {
			nlog.Errorf(fmtFailedRejoin, p, err, status)
			return
		}
	}

	// normally, immediately return with "is ready";
	// otherwise, handle: (not present in cluster map | net-info changed)
	i, sleep, total := 2, config.Timeout.MaxKeepalive.D(), config.Timeout.MaxHostBusy.D()
	for total >= 0 {
		smap = p.owner.smap.get()
		si := smap.GetNode(p.SID())
		if si == nil {
			nlog.Errorf(fmtSelfNotPresent, p, smap.StringEx())
		} else {
			nerr := si.NetEq(p.si)
			if nerr == nil {
				p.markClusterStarted()
				nlog.Infoln(p.String(), "is ready")
				return // ok ---
			}
			nlog.Warningln(p.String(), "- trying to rejoin and, simultaneously, have the primary to update net-info:")
			nlog.Warningln("\t", nerr, smap.StringEx())
		}

		if nlog.Stopping() {
			return
		}
		time.Sleep(sleep)
		i++
		total -= sleep
		smap = p.owner.smap.get()
		if ctrl == "" && smap.Primary != nil && smap.Version > 0 {
			pub = smap.Primary.URL(cmn.NetPublic)
			ctrl = smap.Primary.URL(cmn.NetIntraControl)
		}
		nlog.Warningln(p.String(), "- attempt number", i, "to join")
		if status, err := p.joinCluster(apc.ActSelfJoinProxy, ctrl, pub); err != nil {
			nlog.Errorf(fmtFailedRejoin, p, err, status)
			return
		}
	}

	p.markClusterStarted()
	nlog.Infoln(p.String(), "is ready(?)")
}

func (p *proxy) recvCluMeta(cm *cluMeta, action, sender string) error {
	var (
		msg  = p.newAmsgStr(action, cm.BMD)
		self = p.String() + ":"
		errs []error
	)
	if cm.PrimeTime != 0 {
		xreg.PrimeTime.Store(cm.PrimeTime)
		xreg.MyTime.Store(time.Now().UnixNano())
	}
	// Config
	if cm.Config == nil {
		err := fmt.Errorf(self+" invalid %T (nil config): %+v", cm, cm)
		nlog.Errorln(err)
		return err
	}
	if err := p.receiveConfig(cm.Config, msg, nil, sender); err != nil {
		if !isErrDowngrade(err) {
			errs = append(errs, err)
			nlog.Errorln(err)
		}
	} else {
		nlog.Infoln(self, tagCM, action, cm.Config.String())
	}
	// Smap
	if err := p.receiveSmap(cm.Smap, msg, nil /*ms payload*/, sender, p.smapOnUpdate); err != nil {
		if !isErrDowngrade(err) {
			errs = append(errs, err)
			nlog.Errorln(err)
		}
	} else if cm.Smap != nil {
		nlog.Infoln(self, tagCM, action, cm.Smap.String())
	}
	// BMD
	if err := p.receiveBMD(cm.BMD, msg, nil, sender); err != nil {
		if !isErrDowngrade(err) {
			errs = append(errs, err)
			nlog.Errorln(err)
		}
	} else {
		nlog.Infoln(self, tagCM, action, cm.BMD.String())
	}
	// RMD
	if err := p.receiveRMD(cm.RMD, msg, sender); err != nil {
		if !isErrDowngrade(err) {
			errs = append(errs, err)
			nlog.Errorln(err)
		}
	} else {
		nlog.Infoln(self, tagCM, action, cm.RMD.String())
	}
	// EtlMD
	if err := p.receiveEtlMD(cm.EtlMD, msg, nil, sender, nil); err != nil {
		if !isErrDowngrade(err) {
			errs = append(errs, err)
			nlog.Errorln(err)
		}
	} else if cm.EtlMD != nil {
		nlog.Infoln(self, tagCM, action, cm.EtlMD.String())
	}

	switch {
	case errs == nil:
		return nil
	case len(errs) == 1:
		return errs[0]
	default:
		s := fmt.Sprintf("%v", errs)
		return cmn.NewErrFailedTo(p, action, tagCM, errors.New(s))
	}
}

// parse request + init/lookup bucket (combo)
func (p *proxy) _parseReqTry(w http.ResponseWriter, r *http.Request, bckArgs *bctx) (bck *meta.Bck,
	objName string, err error) {
	apireq := apiReqAlloc(2, apc.URLPathObjects.L, false /*dpq*/)
	if err = p.parseReq(w, r, apireq); err != nil {
		apiReqFree(apireq)
		return
	}
	bckArgs.bck, bckArgs.query = apireq.bck, apireq.query
	bck, err = bckArgs.initAndTry()
	objName = apireq.items[1]

	apiReqFree(apireq)
	freeBctx(bckArgs) // caller does alloc
	return
}

// verb /v1/buckets/

func (p *proxy) bckPubHandler(w http.ResponseWriter, r *http.Request) {
	if !p.cluStartedWithRetry() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	switch r.Method {
	case http.MethodGet:
		dpq := dpqAlloc()
		p.httpbckget(w, r, dpq)
		dpqFree(dpq)
	case http.MethodDelete:
		apireq := apiReqAlloc(1, apc.URLPathBuckets.L, false /*dpq*/)
		p.httpbckdelete(w, r, apireq)
		apiReqFree(apireq)
	case http.MethodPut:
		p.httpbckput(w, r)
	case http.MethodPost:
		p.httpbckpost(w, r)
	case http.MethodHead:
		apireq := apiReqAlloc(1, apc.URLPathBuckets.L, true /*dpq*/)
		p.httpbckhead(w, r, apireq)
		apiReqFree(apireq)
	case http.MethodPatch:
		apireq := apiReqAlloc(1, apc.URLPathBuckets.L, false /*dpq*/)
		p.httpbckpatch(w, r, apireq)
		apiReqFree(apireq)
	default:
		cmn.WriteErr405(w, r, http.MethodDelete, http.MethodGet, http.MethodHead,
			http.MethodPatch, http.MethodPost)
	}
}

// verb /v1/objects/
func (p *proxy) objectHandler(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		p.httpobjget(w, r)
	case http.MethodPut:
		apireq := apiReqAlloc(2, apc.URLPathObjects.L, true /*dpq*/)
		p.httpobjput(w, r, apireq)
		apiReqFree(apireq)
	case http.MethodDelete:
		p.httpobjdelete(w, r)
	case http.MethodPost:
		apireq := apiReqAlloc(1, apc.URLPathObjects.L, false /*dpq*/)
		p.httpobjpost(w, r, apireq)
		apiReqFree(apireq)
	case http.MethodHead:
		p.httpobjhead(w, r)
	case http.MethodPatch:
		p.httpobjpatch(w, r)
	default:
		cmn.WriteErr405(w, r, http.MethodDelete, http.MethodGet, http.MethodHead,
			http.MethodPost, http.MethodPut)
	}
}

// "Easy URL" (feature) is a simple alternative mapping of the AIS API to handle
// URLs paths that look as follows:
//
//	/gs/mybucket/myobject   - to access Google Cloud buckets
//	/az/mybucket/myobject   - Azure Blob Storage
//	/ais/mybucket/myobject  - AIS
//
// In other words, easy URL is a convenience feature that allows reading, writing,
// deleting, and listing objects as follows:
//
// # Example: GET
// $ curl -L -X GET 'http://aistore/gs/my-google-bucket/abc-train-0001.tar'
// # Example: PUT
// $ curl -L -X PUT 'http://aistore/gs/my-google-bucket/abc-train-9999.tar -T /tmp/9999.tar'
// # Example: LIST
// $ curl -L -X GET 'http://aistore/gs/my-google-bucket'
//
// NOTE:
//
//	Amazon S3 is missing in the list that includes GCP and Azure. The reason
//	for this is that AIS provides S3 compatibility layer via its "/s3" endpoint.
//	S3 compatibility (see https://github.com/NVIDIA/aistore/blob/main/docs/s3compat.md)
//	shall not be confused with a simple alternative URL Path mapping via easyURLHandler,
//	whereby a path (e.g.) "gs/mybucket/myobject" gets replaced with
//	"v1/objects/mybucket/myobject?provider=gcp" with _no_ other changes to the request
//	and response parameters and components.
func (p *proxy) easyURLHandler(w http.ResponseWriter, r *http.Request) {
	apiItems, err := p.parseURL(w, r, nil, 1, true)
	if err != nil {
		return
	}
	provider := apiItems[0]
	if provider, err = cmn.NormalizeProvider(provider); err != nil {
		p.writeErr(w, r, err)
		return
	}
	// num items: 1
	if len(apiItems) == 1 {
		// list buckets for a given provider
		// NOTE two differences between this implementation and `p.bckNamesFromBMD` (s3 API):
		// - `/s3` is an API endpoint rather than a namesake provider
		//   (the API must "cover" all providers)
		// - `/s3` and its subordinate URL paths can only "see" buckets that are already present
		//   in the BMD, while native API, when given sufficient permissions, can immediately
		//   access (read, write, list) any remote buckets, while adding them to the BMD "on the fly".
		r.URL.Path = apc.URLPathBuckets.S
		if r.URL.RawQuery == "" {
			qbck := cmn.QueryBcks{Provider: provider}
			query := make(url.Values, 1)
			qbck.SetQuery(query)
			r.URL.RawQuery = query.Encode()
		} else if !strings.Contains(r.URL.RawQuery, apc.QparamProvider) {
			r.URL.RawQuery += "&" + apc.QparamProvider + "=" + provider
		}
		p.bckPubHandler(w, r)
		return
	}
	// num items: 2
	bucket := apiItems[1]
	bck := cmn.Bck{Name: bucket, Provider: provider}
	if err := bck.ValidateName(); err != nil {
		p.writeErr(w, r, err)
		return
	}

	var objName string
	if len(apiItems) > 2 {
		// num items: 3
		objName = apiItems[2]
		r.URL.Path = apc.URLPathObjects.Join(bucket, objName)
		r.URL.Path += path.Join(apiItems[3:]...)
	} else {
		if r.Method == http.MethodPut {
			p.writeErrMsg(w, r, "missing destination object name in the \"easy URL\"")
			return
		}
		r.URL.Path = apc.URLPathBuckets.Join(bucket)
	}

	if r.URL.RawQuery == "" {
		query := make(url.Values, 1)
		bck.SetQuery(query)
		r.URL.RawQuery = query.Encode()
	} else if !strings.Contains(r.URL.RawQuery, apc.QparamProvider) {
		r.URL.RawQuery += "&" + apc.QparamProvider + "=" + bck.Provider
	}
	// and finally
	if objName != "" {
		p.objectHandler(w, r)
	} else {
		p.bckPubHandler(w, r)
	}
}

// +gen:payload apc.ActList={"action": "list", "value": {"prefix": "images/", "props": "name,size,checksum", \
// "pagesize": 1000}}
// +gen:payload apc.ActSummaryBck={"action": "summary-bck", "value": {"prefix": "images/", "cached": true}}
// +gen:payload apc.ActSummaryShard={"action": "summary-shard", "value": {"prefix": "images/"}}
// +gen:endpoint GET /v1/buckets/{bucket-name}[apc.QparamProvider=string,apc.QparamNamespace=string] \
// action=[apc.ActList=apc.LsoMsg|\
// apc.ActSummaryBck=apc.BsummCtrlMsg|\
// apc.ActSummaryShard=apc.ShardSummMsg|\
// apc.ActShowNBI=apc.ActMsg]
// List bucket contents, compute a bucket summary, or show a bucket inventory
func (p *proxy) httpbckget(w http.ResponseWriter, r *http.Request, dpq *dpq) {
	var (
		msg     *apc.ActMsg
		bckName string
	)

	apiItems, err := p.parseURL(w, r, apc.URLPathBuckets.L, 0, true)
	if err != nil {
		return
	}
	if len(apiItems) > 0 {
		bckName = apiItems[0]
	}

	ctype := r.Header.Get(cos.HdrContentType)
	if r.ContentLength == 0 && !strings.HasPrefix(ctype, cos.ContentJSON) {
		// e.g. "easy URL" request: curl -L -X GET 'http://aistore/ais/abc'
		if bckName == "" {
			msg = &apc.ActMsg{Action: apc.ActList}
		} else {
			msg = &apc.ActMsg{Action: apc.ActList, Value: &apc.LsoMsg{}}
		}
	} else {
		msg, err = p.readActionMsg(w, r, cmn.MaxReqBodySize)
		if err != nil {
			return
		}
	}

	if err := dpq.parse(r.URL.RawQuery); err != nil {
		p.writeErr(w, r, err)
		return
	}

	qbck, errV := qbckFromDpq(bckName, dpq)
	if errV != nil {
		p.writeErr(w, r, errV)
		return
	}

	switch {
	case msg.Action == apc.ActSummaryShard:
		p.bgetShardSumm(w, r, qbck, msg, dpq)
	case msg.Action == apc.ActSummaryBck:
		p.bgetSumm(w, r, qbck, msg, dpq)
	case msg.Action == apc.ActShowNBI:
		p.bgetNBI(w, r, qbck, msg, dpq)

	case msg.Action != apc.ActList:
		p.writeErrAct(w, r, msg.Action)
	// NOTE:
	// apc.ActList serves two purposes depending on msg.Value:
	//   nil       -> list buckets
	//   non-nil   -> list objects (LsoMsg payload)
	// TODO: make this explicit in the API in the future.
	case msg.Value == nil:
		p.bgetBuckets(w, r, qbck, msg, dpq)

	default:
		p.bgetObjects(w, r, qbck, msg, dpq)
	}
}

func (p *proxy) bgetSumm(w http.ResponseWriter, r *http.Request, qbck *cmn.QueryBcks, msg *apc.ActMsg, dpq *dpq) {
	var summMsg apc.BsummCtrlMsg
	if err := cos.MorphMarshal(msg.Value, &summMsg); err != nil {
		p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
		return
	}
	summMsg.Prefix = cos.TrimPrefix(summMsg.Prefix)

	if qbck.IsBucket() {
		bck := (*meta.Bck)(qbck)
		bckArgs := allocBctx()
		{
			bckArgs.p = p
			bckArgs.w = w
			bckArgs.r = r
			bckArgs.msg = msg
			bckArgs.perms = apc.AceBckHEAD
			bckArgs.bck = bck
			bckArgs.dpq = dpq
			bckArgs.createAIS = false
			bckArgs.dontHeadRemote = summMsg.BckPresent
		}
		b, err := bckArgs.initAndTry()
		freeBctx(bckArgs)
		if err != nil {
			return
		}
		qbck = (*cmn.QueryBcks)(b)
	}

	p.bsummAct(w, r, qbck, msg, &summMsg)
}

func (p *proxy) bgetShardSumm(w http.ResponseWriter, r *http.Request, qbck *cmn.QueryBcks, msg *apc.ActMsg, dpq *dpq) {
	if !qbck.IsBucket() {
		err := cmn.NewErrNotImpl("shard-summary", "bucket queries")
		p.writeErr(w, r, err)
		return
	}
	var summMsg apc.ShardSummMsg
	if err := cos.MorphMarshal(msg.Value, &summMsg); err != nil {
		p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
		return
	}
	summMsg.Prefix = cos.TrimPrefix(summMsg.Prefix)
	if err := cos.ValidatePrefix("bad shard-summary request", summMsg.Prefix); err != nil {
		p.writeErr(w, r, err)
		return
	}

	bck := meta.CloneBck((*cmn.Bck)(qbck))
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.msg = msg
		bckArgs.perms = apc.AceObjLIST | apc.AceBckHEAD
		bckArgs.bck = bck
		bckArgs.dpq = dpq
		bckArgs.createAIS = false
		bckArgs.dontHeadRemote = true
		bckArgs.dontAddRemote = true
	}
	bck, err := bckArgs.initAndTry()
	freeBctx(bckArgs)
	if err != nil {
		return
	}

	p.shardSummAct(w, r, bck, msg, &summMsg)
}

func (p *proxy) bgetBuckets(w http.ResponseWriter, r *http.Request, qbck *cmn.QueryBcks, msg *apc.ActMsg, dpq *dpq) {
	if qbck.Name != "" && qbck.Name != msg.Name {
		p.writeErrf(w, r, "bad list-buckets request: %q vs %q (%+v, %+v)", qbck.Name, msg.Name, qbck, msg)
		return
	}
	qbck.Name = msg.Name
	if qbck.IsRemoteAIS() {
		qbck.Ns.UUID = p.a2u(qbck.Ns.UUID)
	}

	ace := apc.AceListBuckets
	if dpq.system {
		ace |= apc.AceAdmin
	}
	if err := p.checkAccess(w, r, nil, ace); err == nil {
		p.listBuckets(w, r, qbck, msg, dpq)
	}
}

func (p *proxy) bgetObjects(w http.ResponseWriter, r *http.Request, qbck *cmn.QueryBcks, msg *apc.ActMsg, dpq *dpq) {
	if !qbck.IsBucket() {
		p.writeErrf(w, r, "%s: %q is not a bucket (is a bucket query?)", apc.BadLsoRequest, qbck.String())
		return
	}

	var (
		lsmsg apc.LsoMsg
		bck   = meta.CloneBck((*cmn.Bck)(qbck))
	)
	if err := cos.MorphMarshal(msg.Value, &lsmsg); err != nil {
		p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
		return
	}
	lsmsg.Prefix = cos.TrimPrefix(lsmsg.Prefix)
	if err := cos.ValidatePrefix(apc.BadLsoRequest, lsmsg.Prefix); err != nil {
		p.statsT.IncBck(stats.ErrListCount, bck.Bucket())
		p.writeErr(w, r, err)
		return
	}
	if lsmsg.PageSize < 0 {
		p.statsT.IncBck(stats.ErrListCount, bck.Bucket())
		p.writeErrf(w, r, "%s: negative page size %d", apc.BadLsoRequest, lsmsg.PageSize)
		return
	}

	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.msg = msg
		bckArgs.perms = apc.AceObjLIST
		bckArgs.bck = bck
		bckArgs.dpq = dpq
		bckArgs.createAIS = false
		if lsmsg.IsFlagSet(apc.LsBckPresent) {
			bckArgs.dontHeadRemote = true
			bckArgs.dontAddRemote = true
		} else {
			bckArgs.probeHeadRemote = lsmsg.IsFlagSet(apc.LsDontHeadRemote)
			bckArgs.dontAddRemote = lsmsg.IsFlagSet(apc.LsDontAddRemote)
		}
	}
	bck, errN := bckArgs.initAndTry()
	freeBctx(bckArgs)
	if errN != nil {
		return
	}

	p.listObjects(w, r, bck, &lsmsg)
}

// +gen:endpoint GET /v1/objects/{bucket-name}/{object-name}[apc.QparamProvider=string,apc.QparamNamespace=string,\
// apc.QparamLatestVer=bool]
// Retrieve the object content with the given uname
func (p *proxy) httpobjget(w http.ResponseWriter, r *http.Request) {
	// 1. request
	apireq := apiReqAlloc(2, apc.URLPathObjects.L, true /*dpq*/)
	if err := p.parseReq(w, r, apireq); err != nil {
		apiReqFree(apireq)
		return
	}

	// 2. bucket
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.bck = apireq.bck
		bckArgs.dpq = apireq.dpq
		bckArgs.perms = apc.AceGET
		bckArgs.createAIS = false
	}
	bck, err := bckArgs.initAndTry()
	freeBctx(bckArgs)

	objName := apireq.items[1]
	apiReqFree(apireq)
	if err != nil {
		return
	}

	if err := cos.ValidateWname(objName); err != nil {
		p.statsT.IncBck(stats.ErrGetCount, bck.Bucket())
		p.writeErr(w, r, err)
		return
	}

	// 3. rate limit
	smap := p.owner.smap.get()
	if ecode, err := p.ratelimit(bck, http.MethodGet, smap); err != nil {
		p.writeErr(w, r, err, ecode, Silent)
		return
	}

	// 4. redirect
	tsi, netPub, err := smap.HrwObjMultiHome(bck, objName)
	if err != nil {
		p.statsT.IncBck(stats.ErrGetCount, bck.Bucket())
		p.writeErr(w, r, err)
		return
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln("GET", bck.Cname(objName), "=>", tsi.StringEx())
	}

	// signed redirects expire (nonce window): 307 - unlike 301, not heuristically cacheable
	status := cos.Ternary(cmn.Rom.SignVerifyEnabled(), http.StatusTemporaryRedirect, http.StatusMovedPermanently)
	redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraData, netPub)
	http.Redirect(w, r, redurl, status)

	// 5. stats
	p.statsT.IncBck(stats.GetCount, bck.Bucket())
}

// +gen:endpoint PUT /v1/objects/{bucket-name}/{object-name}[apc.QparamAppendType=string,apc.QparamAppendHandle=string]
// Create a new object with the given uname
func (p *proxy) httpobjput(w http.ResponseWriter, r *http.Request, apireq *apiRequest) {
	var (
		nodeID string
		verb   = "PUT"
		errcnt = stats.ErrPutCount
		scnt   = stats.PutCount
		perms  = apc.AcePUT
		vlabs  = map[string]string{stats.VlabBucket: "", stats.VlabXkind: ""}
	)
	// 1. request
	if err := p.parseReq(w, r, apireq); err != nil {
		return
	}
	if etlName := apireq.dpq.get(apc.QparamETLName); etlName != "" {
		if err := p.etlExists(etlName); err != nil {
			p.writeErr(w, r, err)
			return
		}
	}
	appendTyProvided := apireq.dpq.get(apc.QparamAppendType) != ""
	if appendTyProvided {
		verb = "APPEND"
		perms = apc.AceAPPEND
		errcnt = stats.ErrAppendCount
		scnt = stats.AppendCount
		vlabs = map[string]string{stats.VlabBucket: ""}
		if handle := apireq.dpq.get(apc.QparamAppendHandle); handle != "" {
			items, err := preParse(handle)
			if err != nil {
				p.writeErr(w, r, err)
				return
			}
			nodeID = items[0] // nodeID; compare w/ apndOI.parse
		}
	}
	// single-object copy or transform reads the source (cf. target: objto takes precedence)
	objto := apireq.dpq.sys.objto
	if objto != "" {
		perms = apc.AceGET
	}

	// 2. bucket
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.perms = perms
		bckArgs.createAIS = false
	}
	bckArgs.bck, bckArgs.dpq = apireq.bck, apireq.dpq
	bck, err := bckArgs.initAndTry()
	freeBctx(bckArgs)
	if err != nil {
		return
	}
	vlabs[stats.VlabBucket] = bck.Cname("")
	if objto != "" {
		if err := p.initObjto(w, r, objto); err != nil {
			return
		}
	}

	// 3. rate limit
	smap := p.owner.smap.get()
	if ecode, err := p.ratelimit(bck, http.MethodPut, smap); err != nil {
		p.writeErr(w, r, err, ecode, Silent)
		return
	}

	// 4. redirect
	var (
		tsi     *meta.Snode
		objName = apireq.items[1]
		netPub  = cmn.NetPublic
	)
	if err := cos.ValidateWname(objName); err != nil {
		p.statsT.IncWith(errcnt, vlabs)
		p.writeErr(w, r, err)
		return
	}

	if nodeID == "" {
		tsi, netPub, err = smap.HrwObjMultiHome(bck, objName)
		if err != nil {
			p.statsT.IncWith(errcnt, vlabs)
			p.writeErr(w, r, err)
			return
		}
	} else {
		if tsi = smap.GetTarget(nodeID); tsi == nil {
			p.statsT.IncWith(errcnt, vlabs)
			err = &errNodeNotFound{si: p.si, smap: smap, msg: verb + " failure:", id: nodeID}
			p.writeErr(w, r, err)
			return
		}
	}

	// verbose
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(verb, bck.Cname(objName), "=>", tsi.StringEx())
	}

	redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraData, netPub, objto)
	http.Redirect(w, r, redurl, http.StatusTemporaryRedirect)

	// 5. stats
	p.statsT.IncWith(scnt, vlabs)
}

// validate and authorize the destination of a single-object copy or transform (apc.QparamObjTo)
// - on error, write the response
func (p *proxy) initObjto(w http.ResponseWriter, r *http.Request, objto string) error {
	bckTo, _, err := meta.ParseUname(objto, true /*object name required*/)
	if err != nil {
		p.writeErr(w, r, err)
		return err
	}
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.perms = apc.AcePUT
		bckArgs.bck = bckTo
		bckArgs.createAIS = false
	}
	_, err = bckArgs.initAndTry()
	freeBctx(bckArgs)
	return err
}

// +gen:endpoint DELETE /v1/objects/{bucket-name}/{object-name}[apc.QparamProvider=string,apc.QparamNamespace=string]
// Delete an object with the given uname
func (p *proxy) httpobjdelete(w http.ResponseWriter, r *http.Request) {
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.perms = apc.AceObjDELETE
		bckArgs.createAIS = false
	}
	bck, objName, err := p._parseReqTry(w, r, bckArgs)
	if err != nil {
		return
	}
	if err := cos.ValidateWname(objName); err != nil {
		p.statsT.IncBck(stats.ErrDeleteCount, bck.Bucket())
		p.writeErr(w, r, err)
		return
	}

	// rate limit
	smap := p.owner.smap.get()
	if ecode, err := p.ratelimit(bck, http.MethodDelete, smap); err != nil {
		p.writeErr(w, r, err, ecode, Silent)
		return
	}

	tsi, err := smap.HrwObjName2T(bck, objName)
	if err != nil {
		p.statsT.IncBck(stats.ErrDeleteCount, bck.Bucket())
		p.writeErr(w, r, err)
		return
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln("DELETE", bck.Cname(objName), "=>", tsi.StringEx())
	}
	if r.ContentLength == 0 {
		// no action message (e.g., api.DeleteObject) - nothing to validate
		redurl := p.redurl(r, tsi, smap.Version, cmn.NetIntraControl, "")
		http.Redirect(w, r, redurl, http.StatusTemporaryRedirect)
	} else {
		body, err := p.readReqBody(w, r, cmn.MaxReqBodySize)
		if err != nil {
			return
		}
		p.relayObj(w, r, smap, tsi, body, nil, apc.LongTimeout)
	}
	p.statsT.IncBck(stats.DeleteCount, bck.Bucket())
}

// +gen:endpoint DELETE /v1/buckets/{bucket-name}[apc.QparamProvider=string,apc.QparamNamespace=string,\
// apc.QparamKeepRemote=bool] \
// action=[apc.ActDestroyBck=apc.ActMsg|\
// apc.ActEvictRemoteBck=apc.ActMsg|\
// apc.ActDeleteObjects=apc.EvdMsg|\
// apc.ActEvictObjects=apc.EvdMsg]
// +gen:payload apc.ActDeleteObjects={"action": "delete-listrange", "value": {"objnames": ["o1", "o2"]}}
// +gen:payload apc.ActEvictObjects={"action": "evict-listrange", "value": {"template": "prefix{001..100}"}}
// Delete a bucket or delete/evict objects within a bucket
func (p *proxy) httpbckdelete(w http.ResponseWriter, r *http.Request, apireq *apiRequest) {
	// 1. request
	if err := p.parseReq(w, r, apireq); err != nil {
		return
	}
	am, err := p.readActionMsgRaw(w, r, cmn.MaxLargeReqBodySize) // (using user message as is w/ no "BMD fixup" on the target side)
	if err != nil {
		return
	}
	msg := am.msg
	delObjs := msg.Action == apc.ActDeleteObjects || msg.Action == apc.ActEvictObjects
	perms := cos.Ternary(delObjs, apc.AceObjDELETE, apc.AceDestroyBucket)

	// 2. bucket
	var (
		bck   = apireq.bck
		e     error
		ecode int
	)
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.msg = msg
		bckArgs.perms = perms
		bckArgs.bck = bck
		bckArgs.dpq = apireq.dpq
		bckArgs.query = apireq.query
		bckArgs.createAIS = false
	}
	if msg.Action == apc.ActEvictRemoteBck {
		bckArgs.dontHeadRemote = true // unconditionally
		ecode, e = bckArgs.init()
		if e != nil {
			if ecode != http.StatusNotFound && !cmn.IsErrRemoteBckNotFound(e) {
				p.writeErr(w, r, tok.NoTokenToHTTP(r, e), ecode)
			}
		}
	} else {
		bck, e = bckArgs.initAndTry()
	}
	freeBctx(bckArgs)
	if e != nil {
		return
	}

	// 3. action
	switch msg.Action {
	case apc.ActEvictRemoteBck:
		if err := cmn.ValidateRemoteBck(apc.ActEvictRemoteBck, bck.Bucket()); err != nil {
			p.writeErr(w, r, err)
			return
		}
		keepMD := cos.IsParseBool(apireq.query.Get(apc.QparamKeepRemote))
		if keepMD {
			if err := p.evictRemoteKeepMD(am, bck); err != nil {
				p.writeErr(w, r, err)
			}
			return
		}
		if p.forwardCP(w, r, msg, bck.Name) {
			return
		}
		if err := p.destroyBucket(msg, bck); err != nil {
			p.writeErr(w, r, err)
		}
	case apc.ActDestroyBck:
		if p.forwardCP(w, r, msg, bck.Name) {
			return
		}
		if bck.IsRemoteAIS() {
			if err := p.destroyBucket(msg, bck); err != nil {
				if !cmn.IsErrBckNotFound(err) {
					p.writeErr(w, r, err)
					return
				}
			}
			// having removed bucket from BMD ask remote to do the same
			p.reverseRemAis(w, r, msg, bck.Bucket(), apireq.query)
			return
		}
		if err := p.destroyBucket(msg, bck); err != nil {
			if cmn.IsErrBckNotFound(err) {
				// TODO: return http.StatusNoContent
				nlog.Infof("%s: %s already %q-ed, nothing to do", p, bck.String(), msg.Action)
			} else {
				p.writeErr(w, r, err)
			}
		}
	case apc.ActDeleteObjects, apc.ActEvictObjects:
		if msg.Action == apc.ActEvictObjects {
			if err := cmn.ValidateRemoteBck(apc.ActEvictRemoteBck, bck.Bucket()); err != nil {
				p.writeErr(w, r, err)
				return
			}
		}
		xid, err := p.bcastBckAction(r.Method, bck.Name, msg, apireq.query)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
		writeXid(w, xid)
	case apc.ActDestroyNBI:
		p.destroyNBI(w, r, bck, am)

	default:
		p.writeErrAct(w, r, msg.Action)
	}
}

// +gen:endpoint PUT /v1/metasync
// Internal metadata synchronization between cluster nodes
// (compare with p.recvCluMeta and t.metasyncHandlerPut)
func (p *proxy) metasyncHandler(w http.ResponseWriter, r *http.Request) {
	var (
		err  = &errMsync{}
		nsti = &err.Cii
	)
	if r.Method != http.MethodPut {
		cmn.WriteErr405(w, r, http.MethodPut)
		return
	}
	smap := p.owner.smap.get()

	if smap.isPrimary(p.si) {
		const txt = "cannot be on the receiving side of metasync"
		xctn := voteInProgress()
		maps := smap.StringEx()
		p.fillNsti(nsti)
		switch {
		case !p.ClusterStarted():
			err.Message = fmt.Sprintf("%s(self) %s, %s", p, "is starting up as primary, "+txt, maps)
		case xctn != nil:
			err.Message = fmt.Sprintf("%s(self) %s, %s", p, "is still primary while voting is in progress, "+txt, maps)
		default:
			err.Message = fmt.Sprintf("%s(self) %s, %s", p, "is primary, "+txt, maps)
		}
		nlog.Errorln(err.Message)
		// marshal along with nsti
		p.writeErr(w, r, errors.New(cos.MustMarshalToString(err)), http.StatusConflict, Silent)
		return
	}

	if !p.ensureIntraControl(w, r, smap, true /* from primary */) {
		return
	}

	p.warnMsync(r, smap)

	payload := make(msPayload)
	if errP := payload.unmarshal(r.Body, "metasync put"); errP != nil {
		cmn.WriteErr(w, r, errP)
		return
	}
	// 1. extract
	var (
		sender                              = r.Header.Get(apc.HdrSenderName)
		newConf, msgConf, errConf           = p.extractConfig(payload, sender)
		newSmap, msgSmap, errSmap           = p.extractSmap(payload, sender, false /*skip validation*/)
		newBMD, msgBMD, errBMD              = p.extractBMD(payload, sender)
		newRMD, msgRMD, errRMD              = p.extractRMD(payload, sender)
		newEtlMD, msgEtlMD, errEtlMD        = p.extractEtlMD(payload, sender)
		revokedTokens, msgTokens, errTokens = p.extractRevokedTokenList(payload, sender)
	)

	// 2. apply
	if errConf == nil && newConf != nil {
		errConf = p.receiveConfig(newConf, msgConf, payload, sender)
	}
	if errSmap == nil && newSmap != nil {
		errSmap = p.receiveSmap(newSmap, msgSmap, payload, sender, p.smapOnUpdate)
	}
	if errBMD == nil && newBMD != nil {
		errBMD = p.receiveBMD(newBMD, msgBMD, payload, sender)
	}
	if errRMD == nil && newRMD != nil {
		errRMD = p.receiveRMD(newRMD, msgRMD, sender)
	}
	if errEtlMD == nil && newEtlMD != nil {
		errEtlMD = p.receiveEtlMD(newEtlMD, msgEtlMD, payload, sender, nil)
	}
	if errTokens == nil && revokedTokens != nil {
		// tokens don't do versioning and don't have UUID
		nlog.Infoln("msync Rx token list from", sender, "msg:", msgTokens.String(), "num revoked:", len(revokedTokens.Tokens))
		_ = p.authn.updateRevokedList(r.Context(), revokedTokens)
	}

	// 3. respond
	if errConf == nil && errSmap == nil && errBMD == nil && errRMD == nil && errTokens == nil && errEtlMD == nil {
		return
	}
	p.fillNsti(nsti)
	retErr := err.message(errConf, errSmap, errBMD, errRMD, errEtlMD, errTokens)
	p.writeErr(w, r, retErr, http.StatusConflict)
}

func (p *proxy) syncNewICOwners(smap, newSmap *smapX) {
	if !smap.IsIC(p.si) || !newSmap.IsIC(p.si) {
		return
	}
	// async - not waiting
	for _, psi := range newSmap.Pmap {
		if p.SID() != psi.ID() && newSmap.IsIC(psi) && !smap.IsIC(psi) {
			go func(psi *meta.Snode) {
				if err := p.ic.sendOwnershipTbl(psi, newSmap); err != nil {
					nlog.Errorln(p.String(), "failed to send ownership table to", psi.String()+":", err)
				}
			}(psi)
		}
	}
}

// +gen:endpoint GET /v1/health[apc.QparamHealthReadiness=bool,apc.QparamPrimaryReadyReb=bool]
// probe liveness, external readiness, or primary rebalance readiness
func (p *proxy) healthHandler(w http.ResponseWriter, r *http.Request) {
	if !p.NodeStarted() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	p.uptime2hdr(w.Header())

	var (
		checkRebalance   bool
		wantNodeState    bool
		requirePrimary   bool // responder role, independent of startup
		startupReadiness bool // internal startup probe (see pollClusterStarted)
		senderID         string
	)
	// 1. parse
	if r.URL.RawQuery != "" {
		query := r.URL.Query()
		checkRebalance = cos.IsParseBool(query.Get(apc.QparamPrimaryReadyReb))

		// internal bootstrap, election, and discovery protocol
		// (_not_ public probe options)
		var (
			nodeState  = cos.IsParseBool(query.Get(apc.QparamClusterInfo))
			primaryCii = cos.IsParseBool(query.Get(apc.QparamPrimaryCii))
			askPrimary = cos.IsParseBool(query.Get(apc.QparamAskPrimary))
		)

		// validate: primary node-state is shorthand and cannot combine with the two it composes
		if primaryCii && (nodeState || askPrimary) {
			err := fmt.Errorf("invalid query: %q implies (%q + %q); the explicit form must not be combined",
				apc.QparamPrimaryCii, apc.QparamClusterInfo, apc.QparamAskPrimary)
			p.writeErr(w, r, err)
			return
		}
		// validate: node-state and rebalance readiness are mutually exclusive
		if checkRebalance && (nodeState || primaryCii) {
			err := fmt.Errorf("invalid query: %q cannot be combined with %q or %q",
				apc.QparamPrimaryReadyReb, apc.QparamClusterInfo, apc.QparamPrimaryCii)
			p.writeErr(w, r, err)
			return
		}

		wantNodeState = nodeState || primaryCii

		// internal health protocol
		requirePrimary = askPrimary || primaryCii
		startupReadiness = requirePrimary && cos.IsParseBool(query.Get(apc.QparamHealthReadiness))
	}

	var admitted bool

	// 2. ordinary liveness/readiness probe
	if !checkRebalance && !wantNodeState {
		plainPing := !requirePrimary
		if responded := p._health(w, r, plainPing); responded {
			return
		}
		// arrived via intra-control and checkIntra passed
		admitted = true
	}
	// rebalance readiness is public, but requires admission when received via intra-control
	smap := p.owner.smap.get()
	if checkRebalance && _reqNet(r) == reqNetCtrl {
		if ecode, err := p.checkIntra(r, smap, false /*only primary*/); err != nil {
			p.writeErr(w, r, err, ecode)
			return
		}
		admitted = true
	}

	// 3. node-state from any node (no Smap validation required without a primary role requirement)
	if wantNodeState && !requirePrimary && !checkRebalance {
		nsti := &cos.NodeStateInfo{}
		p.fillNsti(nsti)
		p.writeJSON(w, r, nsti, "cluster-info")
		return
	}

	if err := smap.validate(); err != nil {
		if !p.ClusterStarted() {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			p.writeErr(w, r, err, http.StatusServiceUnavailable)
		}
		return
	}

	senderID = r.Header.Get(apc.HdrSenderID)
	if senderID != "" && smap.GetProxy(senderID) != nil && admitted {
		p.keepalive.heardFrom(senderID)
	}

	// 4. non-primary
	if !smap.isPrimary(p.si) {
		if !p.ClusterStarted() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if requirePrimary {
			p.writeErrf(w, r, "%s (non-primary): misdirected health-of-primary request from %q, %s",
				p, senderID, smap.StringEx())
			return
		}
		if checkRebalance {
			// readiness question, forward to actual primary
			if !p.forwardCP(w, r, nil /*msg*/, "health(prr)") {
				// (unlikely)
				p.writeErrMsg(w, r, "failing to forward health(prr) => primary", http.StatusServiceUnavailable)
			}
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}

	// 5. primary
	if startupReadiness && smap.GetNode(senderID) != nil && !p.weightsReady(smap, r.Header.Get(apc.HdrSenderSmapVer)) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	// 5.1. primary ready to rebalance
	if checkRebalance {
		if err := p.pready(smap, true); err != nil {
			if cmn.Rom.V(5, cos.ModAIS) {
				p.writeErr(w, r, err, http.StatusServiceUnavailable)
			} else {
				p.writeErr(w, r, err, http.StatusServiceUnavailable, Silent)
			}
			return
		}
	}
	// 5.2. primary to provide its own NodeStateInfo
	if wantNodeState {
		nsti := &cos.NodeStateInfo{}
		p.fillNsti(nsti)
		p.writeJSON(w, r, nsti, "cluster-info")
		return
	}

	w.WriteHeader(http.StatusOK)
}

// startup readiness when placement weights are involved (otherwise, a no-op):
// - pending: wait for the primary to reconcile weights
// - reconciled: wait for the starting node to hold the reconciled Smap (or newer)
func (p *proxy) weightsReady(smap *smapX, senderSmapVer string) bool {
	wver := p.primary().wver.Load()
	if wver == 0 && !smap.IsWeighted() {
		return true
	}
	if wver <= 0 {
		if !p.ClusterStarted() {
			return false // pending
		}
		// may have been reconciled in the meantime; otherwise, not reconciled by this primary (e.g., elected later)
		if wver = p.primary().wver.Load(); wver <= 0 {
			return true
		}
	}
	v, err := strconv.ParseInt(senderSmapVer, 10, 64)
	return err == nil && v >= wver
}

func (p *proxy) _health(w http.ResponseWriter, r *http.Request, plainPing bool) bool {
	if _reqNet(r) == reqNetCtrl {
		if ecode, err := p.checkIntra(r, nil /*smap*/, false /*only primary*/); err != nil {
			if plainPing {
				if cmn.Rom.V(4, cos.ModAIS) {
					nlog.Warningln("[health]", p.String(), "rejected intra-control request:", err)
				}
				w.WriteHeader(http.StatusOK) // liveness only
			} else {
				p.writeErr(w, r, err, ecode)
			}
			return true
		}
		return false
	}

	// substring match to avoid ParseQuery alloc on fast path
	// (the apc constant includes "=true")
	isReadiness := strings.Contains(r.URL.RawQuery, apc.QparamHealthReady)
	if cmn.Rom.V(5, cos.ModKalive) {
		nlog.Infoln(p.String(), "external health-probe:", r.RemoteAddr, isReadiness, "[", r.URL.RawQuery, "]")
	}

	if !isReadiness {
		w.WriteHeader(http.StatusOK)
		return true
	}

	if p.isReady() {
		w.WriteHeader(http.StatusOK)
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	return true
}

// +gen:endpoint PUT /v1/buckets/{bucket-name}[apc.QparamProvider=string,apc.QparamNamespace=string] \
// action=[apc.ActArchive=cmn.ArchiveBckMsg]
// +gen:payload apc.ActArchive={"action": "archive", "value": {"tobck": {"name": "destination-bucket", \
// "provider": "ais"}, "archname": "shard-001.tar", "mime": "tar", "template": "prefix{001..100}"}}
// Archive objects from a bucket into a new shard object
func (p *proxy) httpbckput(w http.ResponseWriter, r *http.Request) {
	var (
		msg           *apc.ActMsg
		query         = r.URL.Query()
		apiItems, err = p.parseURL(w, r, apc.URLPathBuckets.L, 1, true)
	)
	if err != nil {
		return
	}

	// bucket
	bucket := apiItems[0]
	bck, err := newBckFromQ(bucket, query, nil)
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	if msg, err = p.readActionMsg(w, r, cmn.MaxLargeReqBodySize); err != nil { // (archive: explicit list)
		return
	}
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.bck = bck
		bckArgs.msg = msg
		bckArgs.perms = xact.Table[msg.Action].Access
		bckArgs.query = query
		bckArgs.createAIS = false
	}
	bck, err = bckArgs.initAndTry()
	freeBctx(bckArgs)
	if err != nil {
		return
	}

	// action
	switch msg.Action {
	case apc.ActArchive:
		var (
			bckFrom = bck
			archMsg = &cmn.ArchiveBckMsg{}
		)
		if err := cos.MorphMarshal(msg.Value, archMsg); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
			return
		}
		bckTo := meta.CloneBck(&archMsg.ToBck)
		if bckTo.IsEmpty() {
			bckTo = bckFrom
		} else {
			bckToArgs := bctx{p: p, w: w, r: r, bck: bckTo, msg: msg, perms: apc.AcePUT, query: query}
			bckToArgs.createAIS = false
			if bckTo, err = bckToArgs.initAndTry(); err != nil {
				return
			}
		}
		if err := cos.ValidateOname(archMsg.ArchName); err != nil {
			p.writeErr(w, r, fmt.Errorf("%s: %w", badArchRequest, err))
			return
		}
		//
		// NOTE: strict enforcement of the standard & supported file extensions
		//
		if _, err := archive.Strict(archMsg.Mime, archMsg.ArchName); err != nil {
			p.writeErr(w, r, err)
			return
		}
		xid, err := p.createArchMultiObj(bckFrom, bckTo, msg)
		if err == nil {
			writeXid(w, xid)
		} else {
			p.writeErr(w, r, err)
		}
	default:
		p.writeErrAct(w, r, msg.Action)
	}
}

// +gen:endpoint POST /v1/buckets/{bucket-name}[apc.QparamProvider=string,apc.QparamNamespace=string,\
// apc.QparamBckTo=string,apc.QparamDontHeadRemote=bool,apc.QparamTID=string] \
// action=[apc.ActCreateBck=cmn.BpropsToSet|\
// apc.ActMoveBck=apc.ActMsg|\
// apc.ActCopyBck=apc.TCBMsg|\
// apc.ActETLBck=apc.TCBMsg|\
// apc.ActCopyObjects=cmn.TCOMsg|\
// apc.ActETLObjects=cmn.TCOMsg|\
// apc.ActPrefetchObjects=apc.PrefetchMsg|\
// apc.ActMakeNCopies=int|\
// apc.ActECEncode=cmn.ECConfToSet|\
// apc.ActRechunk=apc.RechunkMsg|\
// apc.ActCreateNBI=apc.CreateNBIMsg]
// +gen:payload apc.ActCopyBck={"action": "copy-bck", "value": {"prefix": "images/", "prepend": "backup/", \
// "latest-ver": true, "num-workers": 8}}
// +gen:payload apc.ActETLBck={"action": "etl-bck", "value": {"id": "ETL_NAME", "prefix": "images/", "num-workers": 8}}
// +gen:payload apc.ActCopyObjects={"action": "copy-objects", "value": {"tobck": {"name": "destination-bucket", \
// "provider": "ais"}, "template": "shard-{001..100}.tar"}}
// +gen:payload apc.ActETLObjects={"action": "etl-objects", "value": {"tobck": {"name": "destination-bucket", \
// "provider": "ais"}, "id": "ETL_NAME", "template": "shard-{001..100}.tar"}}
// +gen:payload apc.ActPrefetchObjects={"action": "prefetch-objects", "value": {"template": "shard-{001..999}.tar"}}
// +gen:payload apc.ActMakeNCopies={"action": "make-n-copies", "value": 2}
// +gen:payload apc.ActECEncode={"action": "ec-encode", "value": {"data_slices": 4, "parity_slices": 2}}
// +gen:payload apc.ActCreateBck={"action": "create-bck", "value": {"versioning": {"enabled": true}, \
// "mirror": {"enabled": true, "copies": 2}}}
// +gen:payload apc.ActRechunk={"action": "rechunk", "value": {"prefix": "images/"}}
// +gen:payload apc.ActCreateNBI={"action": "create-inventory", "value": {"name": "my-inventory"}}
// +gen:name apc.ActECEncode="Set to \"recover\" to validate and rebuild missing or corrupted EC slices"
// +gen:value apc.ActMakeNCopies="Target n-way replication level: total number of copies to maintain for each \
// object in the bucket"
// Create, rename, copy, transform, or manage a bucket
func (p *proxy) httpbckpost(w http.ResponseWriter, r *http.Request) {
	var msg *apc.ActMsg
	apiItems, err := p.parseURL(w, r, apc.URLPathBuckets.L, 1, true)
	if err != nil {
		return
	}
	if msg, err = p.readActionMsg(w, r, cmn.MaxLargeReqBodySize); err != nil {
		return
	}
	bucket := apiItems[0]
	if len(apiItems) > 1 {
		err := cmn.InitErrHTTP(r, fmt.Errorf("invalid request URI %q", r.URL.Path), 0)
		p.writeErr(w, r, err)
		return
	}
	p._bckpost(w, r, msg, bucket)
}

func (p *proxy) _bckpost(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg, bucket string) {
	const (
		warnDstNotExist = "%s: destination %s doesn't exist and will be created with the %s (source bucket) props"
		errPrependSync  = "prepend option (%q) is incompatible with the request to synchronize buckets"
	)
	var (
		query, qerr = url.ParseQuery(r.URL.RawQuery) // r.URL.Query() that keeps the parsing error
		bck, err    = newBckFromQ(bucket, query, nil)
	)
	if err != nil {
		p.writeErr(w, r, err)
		return
	}

	if msg.Action == apc.ActCreateBck {
		if bck.IsRemoteAIS() {
			// create bucket (remais)
			p.reverseRemAis(w, r, msg, bck.Bucket(), query)
			return
		}
		// create bucket (this cluster)
		p._bcr(w, r, query, msg, bck)
		return
	}

	// only the primary can do metasync
	dtor := xact.Table[msg.Action]
	if dtor.Metasync {
		if p.forwardCP(w, r, msg, bucket) {
			return
		}
	}

	// bucket
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.bck = bck
		bckArgs.perms = dtor.Access
		bckArgs.msg = msg
		bckArgs.query = query
		bckArgs.createAIS = false
	}
	bck, err = bckArgs.initAndTry()
	freeBctx(bckArgs)
	if err != nil {
		return
	}

	// POST {action}
	var xid string
	switch msg.Action {
	case apc.ActMoveBck:
		bckFrom := bck
		bckTo, err := newBckFromQuname(query, true /*required*/)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
		if !bckFrom.IsAIS() && bckFrom.Backend() == nil {
			p.writeErrf(w, r, "can only rename AIS ('ais://') bucket (%q is not)", bckFrom.Cname(""))
			return
		}
		if bckTo.IsRemote() {
			p.writeErrf(w, r, "can only rename to AIS ('ais://') bucket (%q is remote)", bckTo.Cname(""))
			return
		}
		if bckFrom.Equal(bckTo, false, false) {
			p.writeErrf(w, r, "cannot rename bucket %q to itself (%q)", bckFrom.Cname(""), bckTo.Cname(""))
			return
		}
		bckFrom.Provider, bckTo.Provider = apc.AIS, apc.AIS
		if _, present := p.owner.bmd.get().Get(bckTo); present {
			err := cmn.NewErrBckAlreadyExists(bckTo.Bucket())
			p.writeErr(w, r, err)
			return
		}
		if err := p.checkAccess(w, r, nil, apc.AceMoveBucket); err != nil {
			return
		}
		nlog.Infof("%s bucket %s => %s", msg.Action, bckFrom.String(), bckTo.String())
		if xid, err = p.renameBucket(bckFrom, bckTo, msg); err != nil {
			p.writeErr(w, r, err)
			return
		}
	case apc.ActCopyBck, apc.ActETLBck:
		var (
			bckFrom     = bck
			bckTo       *meta.Bck
			tcbmsg      = &apc.TCBMsg{}
			ecode       int
			fltPresence = apc.FltPresent
		)
		if err := cos.MorphMarshal(msg.Value, tcbmsg); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
			return
		}
		if msg.Action == apc.ActETLBck {
			if err := p.etlExists(tcbmsg.Transform.Name); err != nil {
				p.writeErr(w, r, err, http.StatusNotFound)
				return
			}
			for _, etlName := range tcbmsg.Transform.Pipeline {
				if err := p.etlExists(etlName); err != nil {
					p.writeErr(w, r, err, http.StatusNotFound)
					return
				}
			}
		}
		if tcbmsg.Sync && tcbmsg.Prepend != "" {
			p.writeErrf(w, r, errPrependSync, tcbmsg.Prepend)
			return
		}
		bckTo, err = newBckFromQuname(query, true /*required*/)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
		tcbmsg.Prefix = cos.TrimPrefix(tcbmsg.Prefix)
		// Same-bucket dry-run is safe for copy and ETL: it exercises the TCB path
		// without writing objects. ETL inspection uses this request shape.
		if !tcbmsg.DryRun && bckFrom.Equal(bckTo, true /*same BID*/, true) {
			if !bckFrom.IsRemote() {
				p.writeErrf(w, r, "cannot %s bucket %q onto itself", msg.Action, bckFrom.Cname(""))
				return
			}
			nlog.Infoln("proceeding to copy remote", bckFrom.String())
		}

		bckTo, ecode, err = p.initBckTo(w, r, query, bckTo)
		if err != nil {
			return
		}
		if ecode == http.StatusNotFound {
			if p.forwardCP(w, r, msg, bucket) { // to create
				return
			}
			if err := p.checkAccess(w, r, nil, apc.AceCreateBucket); err != nil {
				return
			}
			nlog.Infof(warnDstNotExist, p, bckTo, bckFrom)
		}

		// start x-tcb or x-tco
		if v := query.Get(apc.QparamFltPresence); v != "" {
			fltPresence, _ = strconv.Atoi(v)
		}
		debug.Assertf(fltPresence != apc.FltExistsOutside, "(flt %d=\"outside\") not implemented yet", fltPresence)

		// [NOTE]
		// - when an "entire bucket" x-tcb job suddenly becomes a "multi-object" x-tco (next case in the switch)
		// - pros: lists remote bucket only once, and distributes relevant (listed) content to each target
		// - cons: given tcbmsg.Sync (--sync) option, x-tco that is from-starters "x-tco" deletes deleted content -
		//         this one does not

		if !apc.IsFltPresent(fltPresence) && (bckFrom.IsCloud() || bckFrom.IsRemoteAIS()) {
			c := &lstcoCtx{
				p:       p,
				bckFrom: bckFrom,
				bckTo:   bckTo,
				amsg:    msg,
				config:  cmn.GCO.Get(),
			}
			c.tcomsg.TCBMsg = *tcbmsg
			nlog.Infoln("x-tco:", bckFrom.String(), "=>", bckTo.String(), "[", tcbmsg.Prefix, tcbmsg.LatestVer, tcbmsg.Sync, "]")
			xid, err = c.do(r.Context())
		} else {
			nlog.Infoln("x-tcb:", bckFrom.String(), "=>", bckTo.String(), "[", tcbmsg.Prefix, tcbmsg.LatestVer, tcbmsg.Sync, "]")
			xid, err = p.tcb(bckFrom, bckTo, msg, tcbmsg.DryRun)
		}
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
	case apc.ActCopyObjects, apc.ActETLObjects:
		var (
			tcomsg = &cmn.TCOMsg{}
			bckTo  *meta.Bck
			ecode  int
			eq     bool
		)
		if err = cos.MorphMarshal(msg.Value, tcomsg); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
			return
		}
		if msg.Action == apc.ActETLObjects {
			if err := p.etlExists(tcomsg.Transform.Name); err != nil {
				p.writeErr(w, r, err, http.StatusNotFound)
				return
			}
			for _, etlName := range tcomsg.Transform.Pipeline {
				if err := p.etlExists(etlName); err != nil {
					p.writeErr(w, r, err, http.StatusNotFound)
					return
				}
			}
		}
		if tcomsg.Sync && tcomsg.Prepend != "" {
			p.writeErrf(w, r, errPrependSync, tcomsg.Prepend)
			return
		}
		tcomsg.Prefix = cos.TrimPrefix(tcomsg.Prefix) // trim trailing wildcard
		bckTo = meta.CloneBck(&tcomsg.ToBck)

		if bck.Equal(bckTo, true /*same BID*/, true) {
			eq = true
			nlog.Warningf("multi-object operation %q within the same bucket %q", msg.Action, bck)
		}
		if !eq {
			bckTo, ecode, err = p.initBckTo(w, r, query, bckTo)
			if err != nil {
				return
			}
			if ecode == http.StatusNotFound {
				if p.forwardCP(w, r, msg, bucket) { // to create
					return
				}
				if err := p.checkAccess(w, r, nil, apc.AceCreateBucket); err != nil {
					return
				}
				nlog.Infof(warnDstNotExist, p, bckTo, bck)
			}
		}

		xid, err = p.tcobjs(bck, bckTo, msg, tcomsg)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
	case apc.ActPrefetchObjects:
		// TODO: GET vs SYNC?
		if err := cmn.ValidateRemoteBck(apc.ActPrefetchObjects, bck.Bucket()); err != nil {
			p.writeErr(w, r, err)
			return
		}
		debug.Func(func() {
			ns := query.Get(apc.QparamNamespace)
			debug.Assertf(!strings.Contains(ns, "remais"), "query has alias: bck=%s, ns=%s", bck, ns)
		})
		// malformed pairs are dropped from the query; a dropped target ID would widen the selection
		if qerr != nil {
			p.writeErr(w, r, qerr)
			return
		}
		if xid, err = p.prefetch(bucket, msg, query); err != nil {
			p.writeErr(w, r, err)
			return
		}
	case apc.ActRechunk:
		// re-chunk bucket objects according to bucket props
		if xid, err = p.bcastBckAction(r.Method, bucket, msg, query); err != nil {
			p.writeErr(w, r, err)
			return
		}
	case apc.ActIndexShard:
		// ensure the system bucket for shard indices exists before starting the xaction
		if err = p.initTrySysBck(w, r, msg, meta.SysBckShardIdx()); err != nil {
			return
		}
		if xid, err = p.bcastBckAction(r.Method, bucket, msg, query); err != nil {
			p.writeErr(w, r, err)
			return
		}
	case apc.ActMakeNCopies:
		if xid, err = p.makeNCopies(msg, bck); err != nil {
			p.writeErr(w, r, err)
			return
		}
	case apc.ActECEncode:
		if cmn.Rom.EcStreams() > 0 {
			if err = p.ec.on(p, p.ec.timeout()); err != nil {
				p.writeErr(w, r, err)
				return
			}
		}
		if xid, err = p.ecEncode(bck, msg); err != nil {
			p.writeErr(w, r, err)
			return
		}
	case apc.ActCreateNBI:
		if !bck.IsRemote() {
			p.writeErr(w, r, errRemoteOnlyNBI(bck))
			return
		}
		cimsg := &apc.CreateNBIMsg{}
		if err := cos.MorphMarshal(msg.Value, cimsg); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p, msg.Action, msg.Value, err)
			return
		}
		// create --force: the primary broadcasts page cache invalidation
		if cimsg.Force && p.forwardCP(w, r, msg, bucket) {
			return
		}
		if err := p.initTrySysBck(w, r, msg, meta.SysBckNBI()); err != nil {
			return
		}
		if xid, err = p.createNBI(msg, cimsg, bck); err != nil {
			p.writeErr(w, r, err)
			return
		}
	default:
		p.writeErrAct(w, r, msg.Action)
		return
	}

	debug.Func(func() {
		debug.Assertf(xact.IsValidUUID(xid) || strings.IndexByte(xid, ',') > 0, "%q: %q", msg.Action, xid)
	})
	writeXid(w, xid)
}

// initTrySysBck initializes (or creates) a system bucket in BMD.
// System operations require admin access (see p.access() for IsSystem).
func (p *proxy) initTrySysBck(w http.ResponseWriter, r *http.Request, msg *apc.ActMsg, bck *meta.Bck) error {
	bctx := allocBctx()
	bctx.p, bctx.w, bctx.r = p, w, r
	bctx.bck = bck
	bctx.msg = msg
	bctx.createAIS = true
	bctx.perms = apc.AceAdmin
	_, err := bctx.initAndTry()
	freeBctx(bctx)
	return err
}

// init existing or create remote
// not calling `initAndTry` - delegating ais:from// props cloning to the separate method
func (p *proxy) initBckTo(w http.ResponseWriter, r *http.Request, query url.Values, bckTo *meta.Bck) (*meta.Bck, int, error) {
	bckToArgs := bctx{p: p, w: w, r: r, bck: bckTo, perms: apc.AcePUT, query: query}
	bckToArgs.createAIS = true

	ecode, err := bckToArgs.init()
	if err == nil {
		return bckTo, 0, p.onEC(bckTo) // compare with `initAndTry`
	}

	if ecode != http.StatusNotFound {
		p.writeErr(w, r, err, ecode)
		return nil, 0, err
	}

	// remote bucket: create it (BMD-wise) on the fly
	if ecode == http.StatusNotFound && bckTo.IsRemote() {
		if bckTo, err = bckToArgs.try(); err != nil {
			return nil, 0, err
		}
		ecode = 0
	}
	return bckTo, ecode, nil
}

// create-bucket semantics
//
// AIS buckets (ais://):
//   * `ActCreateBck` for non-remote ais:// buckets does not call any
//     external backend. We just validate props and register the bucket in BMD.
//
// Remote buckets (cloud, remote AIS, etc.):
//   * By default, `ActCreateBck` for remote buckets is a two-step operation:
//       1) HEAD the remote bucket on a random target to verify existence and
//          discover backend-specific properties (region, versioning, etc.).
//       2) If HEAD succeeds, register the bucket in BMD as `ActAddRemoteBck`.
//   * If the user passes creation-time properties (e.g., `extra.aws.profile`,
//     `extra.aws.endpoint`), the proxy sends them as "one-shot" bprops to a
//     target via `ActHeadBckWith` (POST /v1/buckets/<name>). The target:
//       - uses those props to build the backend client,
//       - performs HEAD(remote) with that configuration,
//       - returns headers back to the proxy if successful.
//   * Any failure during this HEAD(remote) step (bad credentials/profile,
//     invalid endpoint, etc.) is *fatal* for create: the bucket is not added
//     to BMD and the error is propagated back to the caller. Only specific
//     4xx codes (e.g., 400/404) may be remapped to `ErrNotImpl` to indicate
//     that "create <provider> bucket" is not supported.
//
// `--skip-lookup` (QparamDontHeadRemote):
//   * Advanced escape hatch for cloud buckets only.
//   * Skips the HEAD(remote) step entirely and registers the remote bucket in
//     BMD based solely on name + provider + provided props.
//   * This is only useful when remote access CANNOT be validated at create-time
//     (e.g., credentials not yet usable), but it comes with an OBLIGATION:
//       - subsequent operations (ls/get/put) may fail loudly if the config
//         is wrong or the bucket does not actually exist.
//
// Idempotence and existing BMD entries:
//   * If a remote bucket is already present in BMD and the user issues another
//     create for the same name (e.g., `ais bucket create s3://foo --props=...`),
//     the semantics are effectively "ensure bucket exists + update props".
//   * On the target side, bucket Init() prefers props loaded from BMD. As a result,
//     the HEAD(remote) used during this second create may run with the existing
//     stored props rather than the new ones supplied in the request.
//   * Changing cloud credentials/endpoint for an already-registered bucket
//     should therefore be done via the dedicated "set bucket properties" API,
//     not by re-running `propsToUpdate`.

func (p *proxy) _bcr(w http.ResponseWriter, r *http.Request, query url.Values, msg *apc.ActMsg, bck *meta.Bck) {
	if err := p.checkAccess(w, r, nil, apc.AceCreateBucket); err != nil {
		return
	}
	if err := bck.Validate(); err != nil {
		p.writeErr(w, r, err)
		return
	}

	bucket := bck.Name
	if p.forwardCP(w, r, msg, bucket) {
		return
	}
	if bck.Provider == "" {
		bck.Provider = apc.AIS
	}

	// 1. props-to-update at creation time
	var propsToUpdate *cmn.BpropsToSet
	if msg.Value != nil {
		propsToUpdate = &cmn.BpropsToSet{}
		if err := cos.MorphMarshal(msg.Value, propsToUpdate); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
			return
		}
		// Make and validate new bucket props.
		bargs := bckPropsArgs{bck: bck}
		bck.Props = bargs.inheritMerge()
		nprops, err := p.makeNewBckProps(bck, propsToUpdate, true /*creating*/)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}

		// usage: a) creation-time => target; b) extra.aws and the like, to connect
		bck.Props = nprops
	}

	// 2. validate `backend_bck` if present
	if backendBck := bck.Backend(); backendBck != nil {
		if err := backendBck.Validate(); err != nil {
			p.writeErrf(w, r, "cannot create %s: invalid backend bucket %s, err: %v", bck.Cname(""), backendBck.Cname(""), err)
			return
		}
		if err := backendBck.InitNoBackend(p.owner.bmd); err != nil {
			if !cmn.IsErrRemoteBckNotFound(err) {
				p.writeErrf(w, r, "cannot create %s: failing to initialize backend bucket %s, err: %v",
					bck.Cname(""), backendBck.Cname(""), err)
				return
			}
		}
		if backendBck.Props == nil {
			bargs := bckPropsArgs{bck: backendBck}
			backendBck.Props = bargs.inheritMerge()
		}
		if err := p.checkAccess(w, r, backendBck, apc.AccessRW); err != nil {
			return
		}
	}

	// 3. plain ais://bucket-name with no nothing
	if !bck.IsRemote() {
		if err := p.createBucket(msg, bck, nil); err != nil {
			p.writeErr(w, r, err, crerrStatus(err))
		}
		return
	}

	// note: mutate original action message
	origAction := msg.Action
	msg.Action = apc.ActAddRemoteBck
	msg.Value = bck.Props

	// 4. `--skip-lookup` is for cloud buckets (advanced usage only)
	skipLookup := cos.IsParseBool(query.Get(apc.QparamDontHeadRemote))
	if skipLookup {
		if !bck.IsCloud() {
			p.writeErr(w, r, cmn.NewErrUnsupp("skip lookup for the", bck.Provider+":// bucket"))
			return
		}
		if err := p.createBucket(msg, bck, nil /*remoteHdr*/, true /*skipLookup*/); err != nil {
			p.writeErr(w, r, err, crerrStatus(err))
		}
		return
	}

	// 5. continue with HEAD(remote-bucket)
	var (
		rembck    = bck.RemoteBck()
		remoteHdr http.Header
		ecode     int
		err       error
	)
	if propsToUpdate != nil && propsToUpdate.Extra != nil {
		remoteHdr, ecode, err = p.headRemoteBckWithProps(rembck, bck.Props)
	} else {
		remoteHdr, ecode, err = p.headRemoteBck(rembck, nil /*query*/)
	}
	if err != nil {
		// user-friendly:
		if origAction == apc.ActCreateBck && ecode == http.StatusNotFound {
			ecode = http.StatusNotImplemented
			e := cmn.NewErrRemBckNotFound(rembck)
			e.CannotCreate()
			err = e
		}
		p.writeErr(w, r, err, ecode)
		return
	}

	// 6. lazy-add backend_bck if present (and not skip-lookup)
	if backend := bck.Backend(); backend != nil {
		args := bctx{p: p, w: w, r: r, bck: backend, msg: msg, query: query}
		args.createAIS = false
		if _, err = args.try(); err != nil {
			return
		}
	}

	// 7. finally
	if err := p.createBucket(msg, bck, remoteHdr); err != nil {
		p.writeErr(w, r, err, crerrStatus(err))
	}
}

func crerrStatus(err error) (ecode int) {
	switch err.(type) {
	case *cmn.ErrBucketAlreadyExists:
		ecode = http.StatusConflict
	case *cmn.ErrNotImpl:
		ecode = http.StatusNotImplemented
	}
	return
}

// +gen:endpoint POST /v1/objects/{bucket-name}/{object-name}[apc.QparamProvider=string,\
// apc.QparamNamespace=string] \
// action=[apc.ActPromote=apc.PromoteArgs|\
// apc.ActBlobDl=apc.BlobMsg]
// +gen:payload apc.ActBlobDl={"action": "blob-download", "value": {"chunk-size": 10485760, "num-workers": 4}}
// Perform actions on objects (rename, promote, blob download, check lock)
func (p *proxy) httpobjpost(w http.ResponseWriter, r *http.Request, apireq *apiRequest) {
	msg, err := p.readActionMsg(w, r, cmn.MaxLargeReqBodySize)
	if err != nil {
		return
	}
	switch msg.Action {
	case apc.ActRenameObject, apc.ActCheckLock, apc.ActMptUpload, apc.ActMptAbort, apc.ActMptComplete:
		apireq.after = 2
	}
	if err := p.parseReq(w, r, apireq); err != nil {
		return
	}
	if err := validateObjPostName(msg, apireq); err != nil {
		p.writeErr(w, r, err)
		return
	}

	// bucket
	bck := apireq.bck
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.msg = msg
		bckArgs.perms = xact.Table[msg.Action].Access
		bckArgs.bck = bck
		bckArgs.dpq = apireq.dpq
		bckArgs.query = apireq.query
		bckArgs.createAIS = false

		// for actions that either don't support remote buckets, or don't require that the target remote bucket exists in the cluster,
		// set dontHeadRemote to skip adding remote bucket.
		switch msg.Action {
		case apc.ActRenameObject, apc.ActCheckLock:
			bckArgs.dontHeadRemote = true
		}
	}
	_, e := bckArgs.initAndTry()
	freeBctx(bckArgs)
	if e != nil {
		return
	}

	// action
	switch msg.Action {
	case apc.ActRenameObject:
		if err := p.checkAccess(w, r, bck, apc.AceObjMOVE); err != nil {
			p.statsT.IncBck(stats.ErrRenameCount, bck.Bucket())
			return
		}
		if err := _checkObjMv(bck, msg, apireq); err != nil {
			p.statsT.IncBck(stats.ErrRenameCount, bck.Bucket())
			p.writeErr(w, r, err)
			return
		}
		p.relayAction(w, r, bck, apireq.items[1], msg)
		p.statsT.IncBck(stats.RenameCount, bck.Bucket())
	case apc.ActPromote:
		// AcePromote already checked above - bctx.init defaults perms from xact.Table
		// (bucket ACL, with cluster fall-through when there is no bucket entry).
		args := &apc.PromoteArgs{}
		if err := cos.MorphMarshal(msg.Value, args); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
			return
		}
		// Ensure name == args.SrcFQN and SrcFQN is valid
		srcFQN, err := apc.ValidatePromote(msg.Name, args)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
		args.SrcFQN = srcFQN
		msg.Name = srcFQN
		msg.Value = args
		var tsi *meta.Snode
		if args.DaemonID != "" {
			smap := p.owner.smap.get()
			if tsi = smap.GetTarget(args.DaemonID); tsi == nil {
				err := &errNodeNotFound{si: p.si, smap: smap, msg: apc.ActPromote + " failure:", id: args.DaemonID}
				p.writeErr(w, r, err)
				return
			}
		}
		xid, err := p.promote(bck, msg, tsi)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
		if xid != "" {
			writeXid(w, xid)
		}
	case apc.ActBlobDl:
		if err := p.checkAccess(w, r, bck, apc.AccessRW); err != nil {
			return
		}
		if err := cmn.ValidateRemoteBck(apc.ActBlobDl, bck.Bucket()); err != nil {
			p.writeErr(w, r, err)
			return
		}
		objName := msg.Name
		p.relayAction(w, r, bck, objName, msg)
	case apc.ActMptUpload, apc.ActMptAbort, apc.ActMptComplete:
		if err := p.checkAccess(w, r, bck, apc.AccessRW); err != nil {
			return
		}
		p.relayAction(w, r, bck, apireq.items[1], msg)
	case apc.ActCheckLock:
		if err := p.checkAccess(w, r, bck, apc.AccessRO); err != nil {
			return
		}
		p.relayAction(w, r, bck, apireq.items[1], msg)
	default:
		p.writeErrAct(w, r, msg.Action)
	}
}

func _checkObjMv(bck *meta.Bck, msg *apc.ActMsg, apireq *apiRequest) error {
	if bck.IsRemote() {
		err := fmt.Errorf("invalid action %q: not supported for remote buckets (%s)", msg.Action, bck.String())
		return cmn.NewErrUnsuppErr(err)
	}
	if bck.Props.EC.Enabled {
		err := fmt.Errorf("invalid action %q: not supported for erasure-coded buckets (%s)", msg.Action, bck.String())
		return cmn.NewErrUnsuppErr(err)
	}
	objName, objNameTo := apireq.items[1], msg.Name
	if err := cos.ValidateOname(objNameTo); err != nil {
		return err
	}
	if objName == objNameTo {
		return fmt.Errorf("cannot rename %s to self, nothing to do", bck.Cname(objName))
	}
	return nil
}

// +gen:endpoint HEAD /v1/buckets/{bucket-name}[apc.QparamFltPresence=int,\
// apc.QparamBinfoWithOrWithoutRemote=string,apc.QparamDontAddRemote=bool]
// Get bucket metadata and properties
func (p *proxy) httpbckhead(w http.ResponseWriter, r *http.Request, apireq *apiRequest) {
	var prefix string

	// preparse
	{
		items, err := p.parseURL(w, r, apireq.prefix, apireq.after, false)
		if err != nil {
			return
		}
		if i := strings.IndexByte(items[0], '/'); i > 0 {
			prefix = cos.TrimPrefix(items[0][i+1:])
			apireq.after = 2
		}
	}

	if err := p.parseReq(w, r, apireq); err != nil {
		return
	}

	bckArgs := bctx{p: p, w: w, r: r, bck: apireq.bck, perms: apc.AceBckHEAD, dpq: apireq.dpq, query: apireq.query}
	bckArgs.dontAddRemote = apireq.dpq.dontAddRemote // QparamDontAddRemote

	var (
		info        *cmn.BsummResult
		dpq         = apireq.dpq
		msg         apc.BsummCtrlMsg
		fltPresence int
		status      int
	)
	if flt := dpq.get(apc.QparamFltPresence); flt != "" {
		var err error
		fltPresence, err = strconv.Atoi(flt)
		if err != nil {
			p.writeErrf(w, r, "%s: parse 'flt-presence': %w", p, err)
			return
		}
		bckArgs.dontHeadRemote = bckArgs.dontHeadRemote || apc.IsFltPresent(fltPresence)
	}
	if binfo := dpq.get(apc.QparamBinfoWithOrWithoutRemote); binfo != "" {
		msg = apc.BsummCtrlMsg{
			UUID:          dpq.sys.uuid,
			Prefix:        prefix,
			ObjCached:     !cos.IsParseBool(binfo),
			BckPresent:    apc.IsFltPresent(fltPresence),
			DontAddRemote: dpq.dontAddRemote,
		}
		bckArgs.dontAddRemote = msg.DontAddRemote
	} else if prefix != "" {
		err := fmt.Errorf("invalid URL '%s': expecting just the bucket name, got '%s' and '%s'",
			r.URL.Path, apireq.bck.Name, prefix)
		p.writeErr(w, r, err)
		return
	}
	bckArgs.createAIS = false

	bck, err := bckArgs.initAndTry()
	if err != nil {
		return
	}
	isPresent, exists := bckArgs.isPresent, bckArgs.exists

	// 1. bucket is present (and was present prior to this call), and we are done with it here
	if isPresent {
		if fltPresence == apc.FltExistsOutside {
			nlog.Warningf("bucket %s is present, flt %d=\"outside\" not implemented yet", bck.Cname(""), fltPresence)
		}
		if dpq.get(apc.QparamBinfoWithOrWithoutRemote) != "" {
			info, status, err = p.bsummHead(bck, &msg)
			if err != nil {
				p.writeErr(w, r, err)
				return
			}
			// TODO: review IsBckPresent vs p.bsummHead() success
			if info != nil {
				info.IsBckPresent = true
			}
		}
		toHdr(w, bck, info, status, msg.UUID)
		return
	}

	// 2. bucket is remote and does exist
	debug.Func(func() { debug.Assert(bck.IsRemote(), bck.String()) })
	debug.Assert(exists)

	// [filtering] when the bucket that must be present is not
	if apc.IsFltPresent(fltPresence) {
		toHdr(w, bck, nil, 0, "")
		return
	}

	bmd := p.owner.bmd.get()
	if bprops, _ := bmd.Get(bck); bprops != nil {
		// just added via bckArgs.initAndTry() above, with dontAdd == false
		bck.Props = bprops
	} // otherwise, keep bck.Props as per (#18995)

	if dpq.get(apc.QparamBinfoWithOrWithoutRemote) != "" {
		info, status, err = p.bsummHead(bck, &msg)
		if err != nil {
			p.writeErr(w, r, err)
			return
		}
		if info != nil {
			info.IsBckPresent = true
		}
	}
	toHdr(w, bck, info, status, msg.UUID)
}

func toHdr(w http.ResponseWriter, bck *meta.Bck, info *cmn.BsummResult, status int, xid string) {
	hdr := w.Header()
	if bck.Props != nil {
		hdr.Set(apc.HdrBucketProps, cos.MustMarshalToString(bck.Props))
	}
	if info != nil {
		hdr.Set(apc.HdrBucketSumm, cos.MustMarshalToString(info))
	}
	if xid != "" {
		hdr.Set(apc.HdrXactionID, xid)
	}
	if status > 0 {
		w.WriteHeader(status)
	}
}

// +gen:endpoint PATCH /v1/buckets/{bucket-name}[apc.QparamProvider=string,apc.QparamNamespace=string] \
// action=[apc.ActSetBprops=cmn.BpropsToSet|\
// apc.ActResetBprops=apc.ActMsg]
// +gen:payload apc.ActSetBprops={"action": "set-bprops", "value": {"versioning": {"enabled": true}, \
// "mirror": {"enabled": true, "copies": 2}}}
// Update or reset bucket properties
func (p *proxy) httpbckpatch(w http.ResponseWriter, r *http.Request, apireq *apiRequest) {
	var (
		err           error
		msg           *apc.ActMsg
		propsToUpdate cmn.BpropsToSet
		xid           string
		nprops        *cmn.Bprops // complete instance of bucket props with propsToUpdate changes
	)
	if err := p.parseReq(w, r, apireq); err != nil {
		return
	}
	if msg, err = p.readActionMsg(w, r, cmn.MaxReqBodySize); err != nil {
		return
	}
	if err := cos.MorphMarshal(msg.Value, &propsToUpdate); err != nil {
		p.writeErrf(w, r, "invalid set-bucket-props request (msg=%s): %v", msg, err)
		return
	}
	bck := apireq.bck
	if p.forwardCP(w, r, msg, "patch "+bck.String()) {
		return
	}
	perms := apc.AcePATCH
	// reset-bprops overwrites Access with the default (apc.AccessAll)
	if propsToUpdate.Access != nil || msg.Action == apc.ActResetBprops {
		perms |= apc.AceBckSetACL
	}

	// bucket
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.bck = bck
		bckArgs.msg = msg
		bckArgs.skipBackend = true
		bckArgs.perms = perms
		bckArgs.dpq = apireq.dpq
		bckArgs.query = apireq.query
		bckArgs.createAIS = false
	}
	bck, err = bckArgs.initAndTry()
	freeBctx(bckArgs)
	if err != nil {
		return
	}
	if err := _checkAction(msg, apc.ActSetBprops, apc.ActResetBprops); err != nil {
		p.writeErr(w, r, err)
		return
	}

	// make and validate new props
	if nprops, err = p.makeNewBckProps(bck, &propsToUpdate); err != nil {
		p.writeErr(w, r, err)
		return
	}
	if !nprops.BackendBck.IsEmpty() {
		// backend must exist, must init itself
		backendBck := meta.CloneBck(&nprops.BackendBck)
		backendBck.Props = nil

		bckArgs := allocBctx()
		{
			bckArgs.p = p
			bckArgs.w = w
			bckArgs.r = r
			bckArgs.bck = backendBck
			bckArgs.msg = msg
			if !nprops.BackendBck.Equal(&bck.Props.BackendBck) {
				bckArgs.perms = apc.AccessRW
			}
			bckArgs.dpq = apireq.dpq
			bckArgs.query = apireq.query
			bckArgs.createAIS = false
		}
		_, err := bckArgs.initAndTry()
		freeBctx(bckArgs)
		if err != nil {
			return
		}

		// init and validate
		if err := p.initBackendProp(nprops); err != nil {
			p.writeErr(w, r, err)
			return
		}
	}
	if xid, err = p.setBprops(msg, bck, nprops); err != nil {
		p.writeErr(w, r, err)
		return
	}
	if xid != "" {
		writeXid(w, xid)
	}
}

// +gen:endpoint HEAD /v1/objects/{bucket-name}/{object-name}[apc.QparamProvider=string,apc.QparamNamespace=string,\
// apc.QparamSilent=bool]
// Get object metadata and properties
func (p *proxy) httpobjhead(w http.ResponseWriter, r *http.Request) {
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.perms = apc.AceObjHEAD
		bckArgs.createAIS = false
	}
	bck, objName, err := p._parseReqTry(w, r, bckArgs)
	if err != nil {
		return
	}

	// TODO: control plane multihoming: return LRU data plane interface - here and elsewhere (bcast)

	smap := p.owner.smap.get()
	si, err := smap.HrwObjName2T(bck, objName)
	if err != nil {
		p.writeErr(w, r, err, http.StatusInternalServerError)
		return
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(r.Method, bck.Cname(objName), "=>", si.StringEx())
	}

	redurl := p.redurl(r, si, smap.Version, cmn.NetIntraControl, "")
	http.Redirect(w, r, redurl, http.StatusTemporaryRedirect)
}

// +gen:endpoint PATCH /v1/objects/{bucket-name}/{object-name}[apc.QparamProvider=string,apc.QparamNamespace=string]
// Update object metadata and custom properties
func (p *proxy) httpobjpatch(w http.ResponseWriter, r *http.Request) {
	bckArgs := allocBctx()
	{
		bckArgs.p = p
		bckArgs.w = w
		bckArgs.r = r
		bckArgs.perms = apc.AceObjUpdate
		bckArgs.createAIS = false
	}
	bck, objName, err := p._parseReqTry(w, r, bckArgs)
	if err != nil {
		return
	}
	if err := cos.ValidateWname(objName); err != nil {
		p.writeErr(w, r, err)
		return
	}
	smap := p.owner.smap.get()
	si, err := smap.HrwObjName2T(bck, objName)
	if err != nil {
		p.writeErr(w, r, err, http.StatusInternalServerError)
		return
	}
	if cmn.Rom.V(5, cos.ModAIS) {
		nlog.Infoln(r.Method, bck.Cname(objName), "=>", si.StringEx())
	}
	body, err := p.readReqBody(w, r, cmn.MaxReqBodySize)
	if err != nil {
		return
	}
	p.relayObj(w, r, smap, si, body, nil, apc.DefaultTimeout)
}

func (p *proxy) listBuckets(w http.ResponseWriter, r *http.Request, qbck *cmn.QueryBcks, msg *apc.ActMsg, dpq *dpq) {
	var (
		bmd     = p.owner.bmd.get()
		present bool
	)
	if qbck.IsAIS() {
		bcks := bmd.Select(qbck, dpq.system)
		p.writeJSON(w, r, bcks, "list-buckets")
		return
	}

	// present-only filtering
	if flt := dpq.get(apc.QparamFltPresence); flt != "" {
		if v, err := strconv.Atoi(flt); err == nil {
			present = apc.IsFltPresent(v)
		}
	}
	if present {
		bcks := bmd.Select(qbck, dpq.system)
		p.writeJSON(w, r, bcks, "list-buckets")
		return
	}

	// via random target
	smap := p.owner.smap.get()
	si, err := smap.GetRandTarget()
	if err != nil {
		p.writeErr(w, r, err)
		return
	}

	amsg := p.newAmsg(msg, bmd)
	cargs := allocCargs()
	{
		cargs.si = si
		cargs.req = cmn.HreqArgs{
			Method:   r.Method,
			Path:     r.URL.Path,
			RawQuery: r.URL.RawQuery,
			Header:   r.Header,
			Body:     cos.MustMarshal(amsg),
		}
		cargs.timeout = apc.DefaultTimeout
	}
	res := p.call(cargs, smap)
	freeCargs(cargs)

	if res.err != nil {
		err = res.toErr()
		p.writeErr(w, r, err, res.status, Silent) // always silent
		return
	}

	hdr := w.Header()
	hdr.Set(cos.HdrContentType, res.header.Get(cos.HdrContentType))
	hdr.Set(cos.HdrContentLength, strconv.Itoa(len(res.bytes)))
	if _, err := w.Write(res.bytes); err != nil {
		nlog.Warningln(err) // (broken pipe; benign)
	}
}

// run prefetch on the selected targets, if any; otherwise, on all active targets
func (p *proxy) prefetch(bucket string, msg *apc.ActMsg, query url.Values) (string, error) {
	tids := query[apc.QparamTID] // one value per target: tid=t1&tid=t2
	if len(tids) == 0 {
		return p._prefetchDT(bucket, msg, query)
	}
	query.Del(apc.QparamTID) // used by the proxy only; not forwarded to targets

	var (
		smap    = p.owner.smap.get()
		targets = make(meta.NodeMap, len(tids))
	)
	for _, tid := range tids {
		if targets.Contains(tid) {
			return "", fmt.Errorf("duplicate prefetch target %q", tid)
		}
		tsi := smap.GetTarget(tid)
		if tsi == nil {
			return "", fmt.Errorf("cannot prefetch: %q is not a target", tid)
		}
		if tsi.InMaintOrDecomm() {
			return "", cmn.NewErrXactTgtInMaint(msg.Action, tsi.StringEx())
		}
		targets[tid] = tsi
	}
	var (
		actMsgExt = p.newAmsg(msg, nil, cos.GenUUID())
		body      = cos.MustMarshal(actMsgExt)
		path      = apc.URLPathBuckets.Join(bucket)
	)
	nlb := xact.NewXactNL(actMsgExt.UUID, actMsgExt.Action, &smap.Smap, targets)
	nlb.SetOwner(equalIC)
	p.ic.registerEqual(regIC{smap: smap, query: query, nl: nlb})
	args := allocBcArgs()
	{
		args.req = cmn.HreqArgs{Method: http.MethodPost, Path: path, Query: query, Body: body}
		args.smap = smap
		args.network = cmn.NetIntraControl
		args.selected = targets.ActiveNodes()
		args.nodeCount = len(targets)
		args.timeout = apc.DefaultTimeout
	}
	results := p.bcastSelected(args)
	freeBcArgs(args)
	var err error
	for _, res := range results {
		if res.err == nil {
			continue
		}
		err = res.errorf("%s failed to %q List/Range", res.si, msg.Action)
		break
	}
	freeBcastRes(results)
	return actMsgExt.UUID, err
}

// prefetch on all active targets - two-phase startup (compare with x-moss in ais/ml.go):
// - select designated target (DT): HRW(xid)
// - phase 1: start all other targets (receivers)
// - phase 2: start DT (sender)
// - targets learn DT via apc.QparamTID and verify same Smap
// - abort all on failure; fail on mixed node versions
// (user-selected targets, if any: single bcast and no DT - see above)
func (p *proxy) _prefetchDT(bucket string, msg *apc.ActMsg, query url.Values) (string, error) {
	smap := p.owner.smap.get()
	if smap.CountActiveTs() <= 1 {
		return p.bcastBckAction(http.MethodPost, bucket, msg, query)
	}
	var (
		actMsgExt = p.newAmsg(msg, nil, cos.GenUUID())
		xid       = actMsgExt.UUID
		dt, err   = smap.HrwTargetTask(xid)
	)
	if err != nil {
		return "", err
	}
	nlb := xact.NewXactNL(xid, actMsgExt.Action, &smap.Smap, nil)
	nlb.SetOwner(equalIC)
	p.ic.registerEqual(regIC{smap: smap, query: query, nl: nlb})

	query.Set(apc.QparamTID, dt.ID())
	var (
		active = smap.Tmap.ActiveNodes()
		hreq   = cmn.HreqArgs{
			Method: http.MethodPost,
			Path:   apc.URLPathBuckets.Join(bucket),
			Query:  query,
			Body:   cos.MustMarshal(actMsgExt),
		}
	)

	// phase 1: all other targets
	selected := make(meta.Nodes, 0, len(active)-1)
	for _, tsi := range active {
		if tsi.ID() != dt.ID() {
			selected = append(selected, tsi)
		}
	}
	args := allocBcArgs()
	{
		args.req = hreq
		args.smap = smap
		args.network = cmn.NetIntraControl
		args.selected = selected
		args.nodeCount = len(selected)
		args.timeout = apc.DefaultTimeout
	}
	results := p.bcastSelected(args)
	freeBcArgs(args)
	for _, res := range results {
		if err = p._prfStarted(res, msg.Action, "phase 1"); err != nil {
			break
		}
	}
	freeBcastRes(results)
	if err != nil {
		p._prfAbort(xid, smap, active, err)
		return xid, err
	}

	// phase 2: DT
	cargs := allocCargs()
	{
		cargs.si = dt
		cargs.req = hreq
		cargs.timeout = apc.DefaultTimeout
	}
	res := p.call(cargs, smap)
	err = p._prfStarted(res, msg.Action, "phase 2: DT")
	freeCR(res)
	freeCargs(cargs)
	if err != nil {
		p._prfAbort(xid, smap, active, err)
	}
	return xid, err
}

// check call result and node version (two-phase startup)
func (p *proxy) _prfStarted(res *callResult, action, phase string) error {
	if res.err != nil {
		return res.errorf("%s failed to %q [%s]", res.si, action, phase)
	}
	return p.checkPeerVer(res, action)
}

func (p *proxy) _prfAbort(xid string, smap *smapX, active meta.Nodes, cause error) {
	nlog.Errorln(p.String(), "aborting two-phase startup", xact.Cname(apc.ActPrefetchObjects, xid), "[", cause, "]")

	msg := apc.ActMsg{
		Action: apc.ActXactStop,
		Value:  xact.ArgsMsg{ID: xid, Kind: apc.ActPrefetchObjects},
	}
	args := allocBcArgs()
	{
		args.req = cmn.HreqArgs{Method: http.MethodPut, Path: apc.URLPathXactions.S, Body: cos.MustMarshal(&msg)}
		args.smap = smap
		args.network = cmn.NetIntraControl
		args.selected = active
		args.nodeCount = len(active)
		args.timeout = cmn.Rom.MaxKeepalive()
		args.noResults = true
	}
	p.bcastSelected(args)
	freeBcArgs(args)
}

func (p *proxy) bcastBckAction(method, bucket string, msg *apc.ActMsg, query url.Values) (xid string, err error) {
	var (
		smap      = p.owner.smap.get()
		actMsgExt = p.newAmsg(msg, nil, cos.GenUUID())
		body      = cos.MustMarshal(actMsgExt)
		path      = apc.URLPathBuckets.Join(bucket)
	)
	nlb := xact.NewXactNL(actMsgExt.UUID, actMsgExt.Action, &smap.Smap, nil)
	nlb.SetOwner(equalIC)
	p.ic.registerEqual(regIC{smap: smap, query: query, nl: nlb})
	args := allocBcArgs()
	args.req = cmn.HreqArgs{Method: method, Path: path, Query: query, Body: body}
	args.smap = smap
	args.timeout = apc.DefaultTimeout
	results := p.bcastGroup(args)
	freeBcArgs(args)
	for _, res := range results {
		if res.err == nil {
			continue
		}
		err = res.errorf("%s failed to %q List/Range", res.si, msg.Action)
		break
	}
	freeBcastRes(results)
	xid = actMsgExt.UUID
	return
}

//
// /daemon handlers
//

// [METHOD] /v1/daemon
func (p *proxy) daeCtrlHandler(w http.ResponseWriter, r *http.Request) {
	p._dae(w, r, false /*isPub*/)
}

func (p *proxy) daePubHandler(w http.ResponseWriter, r *http.Request) {
	p._dae(w, r, true /*isPub*/)
}

func (p *proxy) _dae(w http.ResponseWriter, r *http.Request, isPub bool) {
	var ace apc.AccessAttrs
	switch r.Method {
	case http.MethodGet:
		ace = apc.AceShowCluster
	case http.MethodPost, http.MethodPut:
		ace = apc.AceAdmin
	default:
		cmn.WriteErr405(w, r, http.MethodGet, http.MethodPost, http.MethodPut)
		return
	}

	debug.AssertFunc(func() bool { return reqIsPub(r) == isPub })
	if isPub {
		if err := p.checkAccess(w, r, nil, ace); err != nil {
			return
		}
	}

	switch r.Method {
	case http.MethodGet:
		p.httpdaeget(w, r)
	case http.MethodPut:
		p.httpdaeput(w, r)
	case http.MethodPost:
		p.httpdaepost(w, r)
	default:
		cmn.WriteErr405(w, r, http.MethodDelete, http.MethodGet, http.MethodPost, http.MethodPut)
	}
}

// remove renamed bucket from BMD (the last step of bucket rename)
// - requested by target upon finishing x-move-bck (see xs.BckRename and t.BMDVersionFixup)
// - intra-control only, primary only, target senders only
func (p *proxy) handlePendingRenamedLB(r *http.Request, renamedBucket string) (int, error) {
	if net := _reqNet(r); net != reqNetCtrl {
		return http.StatusForbidden, errReqNet(p, reqNetCtrl, net)
	}
	smap := p.owner.smap.get()
	if ecode, err := p.checkIntra(r, smap, false /*only primary*/); err != nil {
		return ecode, err
	}
	// (not trusting unknown senders; proxies relay, including /v1/reverse)
	if tsi := smap.GetNode(r.Header.Get(apc.HdrSenderID)); tsi == nil || !tsi.IsTarget() {
		return http.StatusForbidden, fmt.Errorf("%s: %q requires target sender (have %q)",
			p, whatRenamedLB, r.Header.Get(apc.HdrSenderName))
	}
	// target retries, possibly with updated Smap
	if !smap.IsPrimary(p.si) {
		return http.StatusServiceUnavailable, newErrNotPrimary(p.si, smap)
	}
	bck, err := renamedLB(renamedBucket)
	if err != nil {
		return http.StatusBadRequest, err
	}
	ctx := &bmdModifier{
		pre:   p.bmodPostMv,
		final: p.bmodSync,
		msg:   &apc.ActMsg{Action: apc.ActMoveBck},
		bcks:  []*meta.Bck{bck},
		wait:  true,
	}
	_, err = p.owner.bmd.modify(ctx)
	return 0, err
}

// bucket uname (see bck.MakeUname)
func renamedLB(s string) (*meta.Bck, error) {
	if !strings.Contains(s, "/") {
		return meta.NewBck(s, apc.AIS, cmn.NsGlobal), nil
	}
	bck, _, err := meta.ParseUname(s, false /*with objname*/)
	if err != nil {
		return nil, err
	}
	if !bck.IsAIS() {
		return nil, fmt.Errorf("%q: expecting ais:// bucket, got %s", whatRenamedLB, bck.Cname(""))
	}
	return bck, nil
}

func (p *proxy) bmodPostMv(ctx *bmdModifier, clone *bucketMD) error {
	var (
		bck            = ctx.bcks[0]
		props, present = clone.Get(bck)
	)
	if !present {
		ctx.terminate = true
		// Already removed via the very first target calling here.
		return nil
	}
	if props.Renamed == "" {
		nlog.Errorf("%s: renamed bucket %s: unexpected props %+v", p, bck.Name, props)
		ctx.terminate = true
		return nil
	}
	clone.del(bck)
	return nil
}

// +gen:endpoint GET /v1/daemon[apc.QparamWhat=string]
// Retrieve various cluster and node information based on the 'what' query parameter.
// Supports multiple types: BMD (bucket metadata), NodeStatsAndStatus, SysInfo, Smap (cluster map), and more.
// (compare w/ httpcluget)
func (p *proxy) httpdaeget(w http.ResponseWriter, r *http.Request) {
	var (
		query = r.URL.Query()
		what  = query.Get(apc.QparamWhat)
	)
	switch what {
	case apc.WhatBMD:
		if renamedBucket := query.Get(whatRenamedLB); renamedBucket != "" {
			if ecode, err := p.handlePendingRenamedLB(r, renamedBucket); err != nil {
				p.writeErr(w, r, err, ecode)
				return
			}
		}
		fallthrough // fallthrough
	case apc.WhatNodeConfig, apc.WhatSmapVote, apc.WhatSnode, apc.WhatLog, apc.WhatNodeStats, apc.WhatMetricNames:
		p.htrun.httpdaeget(w, r, query, nil /*htext*/)

	case apc.WhatNodeStatsAndStatus:
		ds := p.statsAndStatus()
		daeStats := p.statsT.GetStats()
		ds.Tracker = daeStats.Tracker
		p.fillNsti(&ds.Cluster)
		if cos.AcceptsMsgPack(r.Header) {
			p.writeMsgPack(w, ds, what)
		} else {
			p.writeJSON(w, r, ds, what)
		}

	case apc.WhatRemoteAIS:
		p.writeJSON(w, r, p._remaisCopy(), what)

	case apc.WhatSysInfo:
		p.writeJSON(w, r, apc.GetMemCPU(), what)

	case apc.WhatSmap:
		const retries = 16
		var (
			smap  = p.owner.smap.get()
			sleep = cmn.Rom.CplaneOperation() / 2
		)
		for i := 0; smap.validate() != nil && i < retries; i++ {
			if !p.NodeStarted() {
				time.Sleep(sleep)
				smap = p.owner.smap.get()
				if err := smap.validate(); err != nil {
					nlog.Errorf("%s is starting up, cannot return %s yet: %v", p, smap, err)
				}
				break
			}
			smap = p.owner.smap.get()
			time.Sleep(sleep)
		}
		if err := smap.validate(); err != nil {
			nlog.Errorf("%s: startup is taking unusually long time: %s (%v)", p, smap, err)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if checkReady := r.Header.Get(apc.HdrReadyToJoinClu); checkReady != "" {
			if err := p.readyToJoinClu(r, smap); err != nil {
				p.writeErr(w, r, err)
				return
			}
		}
		p.writeJSON(w, r, smap, what)
	default:
		p.htrun.httpdaeget(w, r, query, nil /*htext*/)
	}
}

func (p *proxy) readyToJoinClu(r *http.Request, smap *smapX) error {
	switch {
	case !smap.IsPrimary(p.si):
		return newErrNotPrimary(p.si, smap)
	case cmn.GCO.Get().Rebalance.Enabled && smap.CountTargets() > 1:
		return newErrNotReadyToJoin(r, errors.New(p.String()+
			": destination cluster has rebalance enabled; disable global rebalance on the destination cluster for the duration of the critical force-join operation"))
	case nlog.Stopping():
		return p.errStopping()
	}
	if err := p.pready(smap, true); err != nil {
		return newErrNotReadyToJoin(r, err)
	}
	return nil
}

// +gen:endpoint PUT /v1/daemon[apc.QparamForce=bool]
// Configure daemon settings and perform daemon operations
func (p *proxy) httpdaeput(w http.ResponseWriter, r *http.Request) {
	apiItems, err := p.parseURL(w, r, apc.URLPathDae.L, 0, true)
	if err != nil {
		return
	}
	// urlpath items
	if len(apiItems) > 0 {
		p.daeputItems(w, r, apiItems)
		return
	}

	// action-message
	query := r.URL.Query()
	msg, err := p.readActionMsg(w, r, cmn.MaxReqBodySize)
	if err != nil {
		return
	}

	// (I) node/cluster lifecycle
	switch msg.Action {
	case apc.ActStartMaintenance, apc.ActDecommissionCluster, apc.ActDecommissionNode, apc.ActShutdownNode, apc.ActShutdownCluster:
		smap := p.owner.smap.get()
		isPrimary := smap.isPrimary(p.si)
		if isPrimary {
			if msg.Action != apc.ActShutdownCluster || !cos.IsParseBool(query.Get(apc.QparamForce)) {
				err = fmt.Errorf("primary %s: invalid action %q (node-level operation on primary?), %s",
					p, msg.Action, smap.StringEx())
				p.writeErr(w, r, err)
				return
			}
		} else if !p.ensureIntraControl(w, r, smap, true /* from primary */) {
			return
		}

		switch msg.Action {
		case apc.ActStartMaintenance:
			p.termKalive(msg.Action)
		case apc.ActDecommissionCluster, apc.ActDecommissionNode:
			var opts apc.ActValRmNode
			if err := cos.MorphMarshal(msg.Value, &opts); err != nil {
				p.writeErr(w, r, err)
				return
			}
			p.termKalive(msg.Action)
			p.decommission(msg.Action, &opts)
		case apc.ActShutdownNode:
			p.termKalive(msg.Action)
			p.shutdown(msg.Action)
		case apc.ActShutdownCluster:
			if !isPrimary {
				p.Stop(&errNoUnregister{msg.Action})
				return
			}
			_ = syscall.Kill(syscall.Getpid(), syscall.SIGINT)
		}
		return
	}

	// (II) miscellaneous
	switch msg.Action {
	case apc.ActXactStop:
		if !p.ensureIntraControl(w, r, nil, true /*from primary*/) {
			return
		}
		var xargs xact.ArgsMsg
		if err := cos.MorphMarshal(msg.Value, &xargs); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
			return
		}
		p.pagecache.abort(&xargs)
	case apc.ActDestroyNBI, apc.ActCreateNBI:
		if !p.ensureIntraControl(w, r, nil, true /*from primary*/) {
			return
		}
		var bck cmn.Bck
		if err := cos.MorphMarshal(msg.Value, &bck); err != nil {
			p.writeErrf(w, r, cmn.FmtErrMorphUnmarshal, p.si, msg.Action, msg.Value, err)
			return
		}
		p.pagecache.invalidate(msg.Action, &bck, msg.Name)
	case apc.ActSetConfig:
		p.setDaemonConfigMsg(w, r, msg, query)
	case apc.ActResetConfig:
		if err := p.owner.config.resetDaemonConfig(); err != nil {
			p.writeErr(w, r, err)
		}
	case apc.ActRotateLogs:
		nlog.Flush(nlog.ActRotate)
	case apc.ActResetStats:
		errorsOnly := msg.Value.(bool)
		p.statsT.ResetStats(errorsOnly)
	case apc.LoadX509:
		p.daeLoadX509(w, r)
	default:
		p.writeErrAct(w, r, msg.Action)
	}
}

func (p *proxy) daeputItems(w http.ResponseWriter, r *http.Request, apiItems []string) {
	switch apiItems[0] {
	case apc.Proxy:
		p.daeSetPrimary(w, r)
	case apc.ActSetConfig: // set-config #1 - via query parameters and "?n1=v1&n2=v2..."
		p.setDaemonConfigQuery(w, r)
	case apc.LoadX509:
		p.daeLoadX509(w, r)
	default:
		p.writeErrAct(w, r, apiItems[0])
	}
}

// +gen:endpoint POST /v1/daemon[apc.QparamPrimaryCandidate=string,apc.QparamPrepare=bool]
// Admin operations like joining cluster or forcing primary selection
func (p *proxy) httpdaepost(w http.ResponseWriter, r *http.Request) {
	apiItems, err := p.parseURL(w, r, apc.URLPathDae.L, 0, true)
	if err != nil {
		return
	}
	if len(apiItems) == 0 {
		p.writeErrURL(w, r)
		return
	}
	act := apiItems[0]
	if act == apc.ActPrimaryForce {
		p.daeForceJoin(w, r)
		return
	}
	if act != apc.AdminJoin {
		p.writeErrURL(w, r)
		return
	}

	w.Header().Set(apc.HdrNodeVersion, cmn.VersionAIStore)
	if !p.keepalive.paused() {
		nlog.Warningf("%s: keepalive is already active - proceeding to resume (and reset) anyway", p)
	}
	p.keepalive.ctrl(kaResumeMsg)
	body, err := p.readReqBody(w, r, cmn.MaxLargeReqBodySize) // (cluster metadata)
	if err != nil {
		return
	}
	sender := r.Header.Get(apc.HdrSenderName)

	cm, err := p.htrun.recvCluMeta(body)
	if err != nil {
		p.writeErr(w, r, err)
		return
	}
	if err := p.recvCluMeta(cm, apc.ActAdminJoinProxy, sender); err != nil {
		p.writeErr(w, r, err)
	}
}

func (p *proxy) ensureConfigURLs() (config *globalConfig, err error) {
	config, err = p.owner.config.modify(&configModifier{pre: p._configURLs})
	if err != nil {
		err = cmn.NewErrFailedTo(p, "update config (primary, original, discovery) URLs", config, err)
	}
	return config, err
}

// using cmn.NetIntraControl network for all three: PrimaryURL, OriginalURL, and DiscoveryURL
func (p *proxy) _configURLs(_ *configModifier, clone *globalConfig) (updated bool, _ error) {
	smap := p.owner.smap.get()
	debug.AssertFunc(func() bool { return smap.isPrimary(p.si) })

	if prim := smap.Primary.URL(cmn.NetIntraControl); clone.Proxy.PrimaryURL != prim {
		clone.Proxy.PrimaryURL = prim
		updated = true
	}
	orig, disc := smap.configURLsIC(clone.Proxy.OriginalURL, clone.Proxy.DiscoveryURL)
	if orig != "" && orig != clone.Proxy.OriginalURL {
		clone.Proxy.OriginalURL = orig
		updated = true
	}
	if disc != "" && disc != clone.Proxy.DiscoveryURL {
		clone.Proxy.DiscoveryURL = disc
		updated = true
	}
	return updated, nil
}

func (p *proxy) rootHandler(w http.ResponseWriter, r *http.Request) {
	const fs3 = "/" + apc.S3
	if !p.cluStartedWithRetry() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	// by default, s3 is serviced at `/s3`
	if !cmn.Rom.Features().IsSet(feat.S3APIviaRoot) {
		p.writeErrURL(w, r)
		return
	}

	// prepend /s3 and handle
	switch {
	case r.URL.Path == "" || r.URL.Path == "/":
		r.URL.Path = fs3
	case r.URL.Path[0] == '/':
		r.URL.Path = fs3 + r.URL.Path
	default:
		r.URL.Path = fs3 + "/" + r.URL.Path
	}
	p.s3Handler(w, r)
}

//
// metasync Rx
//

// compare w/ t.receiveConfig
func (p *proxy) receiveConfig(newConfig *globalConfig, msg *actMsgExt, payload msPayload, sender string) (err error) {
	oldConfig := cmn.GCO.Get()
	logmsync(oldConfig.Version, newConfig, msg, sender, newConfig.String(), oldConfig.UUID)

	p.owner.config.Lock()
	err = p._recvCfg(newConfig, msg, payload)
	p.owner.config.Unlock()
	if err != nil {
		return
	}

	if !p.NodeStarted() {
		if msg.Action == apc.ActAttachRemAis || msg.Action == apc.ActDetachRemAis {
			nlog.Warningf("%s: cannot handle %s (%s => %s) - starting up...", p, msg, oldConfig, newConfig)
		}
		return
	}

	if msg.Action != apc.ActAttachRemAis && msg.Action != apc.ActDetachRemAis &&
		newConfig.Backend.EqualRemAIS(&oldConfig.Backend, p.String()) {
		return // nothing to do
	}

	go p.remaisRefresh(&newConfig.ClusterConfig)
	return
}

func (p *proxy) receiveRMD(newRMD *rebMD, msg *actMsgExt, sender string) error {
	rmd := p.owner.rmd.get()
	logmsync(rmd.Version, newRMD, msg, sender, newRMD.String(), rmd.CluID)

	if msg.Action == apc.ActPrimaryForce {
		return p.owner.rmd.synch(newRMD, false)
	}

	p.owner.rmd.Lock()
	rmd = p.owner.rmd.get()
	if newRMD.version() <= rmd.version() {
		p.owner.rmd.Unlock()
		if newRMD.version() < rmd.version() {
			return newErrDowngrade(p.si, rmd.String(), newRMD.String())
		}
		return nil
	}
	p.owner.rmd.put(newRMD)
	err := p.owner.rmd.persist(newRMD)
	p.owner.rmd.Unlock()

	if err != nil {
		nlog.Errorln("FATAL:", err)
		debug.AssertNoErr(err)
	}

	// Register `nl` for rebalance/resilver
	smap := p.owner.smap.get()
	if smap.IsIC(p.si) && smap.CountActiveTs() > 0 && (smap.IsPrimary(p.si) || p.ClusterStarted()) {
		xid := xact.RebID2S(newRMD.Version)

		// when rebalance is limited to user-specified bucket(s)
		var bcks []*cmn.Bck
		if msg.Action == apc.ActRebalance {
			if args, _ := msg.rebalanceArgs(xid); !args.Bck.IsEmpty() {
				bcks = []*cmn.Bck{&args.Bck}
			}
		}

		nl := xact.NewXactNL(xid, apc.ActRebalance, &smap.Smap, nil, bcks...)
		nl.SetOwner(equalIC)
		err := p.notifs.add(nl)
		debug.AssertNoErr(err)
	}

	return nil
}

func (p *proxy) smapOnUpdate(newSmap, oldSmap *smapX, nfl, ofl cos.BitFlags) {
	// upon node's removal cleanup associated reverse-proxy state
	p.rproxy.nodes.Range(func(key, _ any) bool {
		nodeID := key.(string)
		if oldSmap.GetNode(nodeID) != nil && newSmap.GetNode(nodeID) == nil {
			p.rproxy.nodes.Delete(nodeID)
		}
		return true
	})
	p.syncNewICOwners(oldSmap, newSmap)

	p.htrun.smapUpdatedCB(newSmap, oldSmap, nfl, ofl)
}

func (p *proxy) receiveBMD(newBMD *bucketMD, msg *actMsgExt, payload msPayload, sender string) (err error) {
	bmd := p.owner.bmd.get()
	logmsync(bmd.Version, newBMD, msg, sender, newBMD.String(), bmd.UUID)

	p.owner.bmd.Lock()
	bmd = p.owner.bmd.get()

	if msg.Action == apc.ActPrimaryForce {
		goto skip
	}

	if err = bmd.validateUUID(newBMD, p.si, nil, sender); err != nil {
		cos.Assert(!p.owner.smap.get().isPrimary(p.si))
		// cluster integrity error: making exception for non-primary proxies
		nlog.Errorf("%s (non-primary): %v - proceeding to override BMD", p, err)
	} else if newBMD.version() <= bmd.version() {
		p.owner.bmd.Unlock()
		return newErrDowngrade(p.si, bmd.String(), newBMD.String())
	}

skip:
	err = p.owner.bmd.putPersist(newBMD, payload)
	debug.AssertNoErr(err)
	p.owner.bmd.Unlock()
	return
}

// getDaemonInfo queries osi for its daemon info and returns it.
func (p *proxy) _getSI(osi *meta.Snode) (si *meta.Snode, err error) {
	cargs := allocCargs()
	{
		cargs.si = osi
		cargs.req = cmn.HreqArgs{
			Method: http.MethodGet,
			Path:   apc.URLPathDae.S,
			Query:  url.Values{apc.QparamWhat: []string{apc.WhatSnode}},
		}
		cargs.timeout = cmn.Rom.CplaneOperation()
		cargs.cresv = cresjGeneric[meta.Snode]{}
	}
	res := p.call(cargs, p.owner.smap.get())
	if res.err != nil {
		err = res.err
	} else {
		si = res.v.(*meta.Snode)
	}
	freeCargs(cargs)
	freeCR(res)
	return
}

func (p *proxy) headRemoteBck(bck *cmn.Bck, query url.Values) (http.Header, int, error) {
	path := apc.URLPathBuckets.Join(bck.Name)
	q := bck.AddToQuery(query)
	hreq := cmn.HreqArgs{Method: http.MethodHead, Path: path, Query: q}
	return p._bhead(bck, &hreq)
}

func (p *proxy) headRemoteBckWithProps(bck *cmn.Bck, oneshotBprops *cmn.Bprops) (http.Header, int, error) {
	var (
		q    = bck.AddToQuery(nil)
		msg  = p.newAmsgActVal(apc.ActHeadBckWith, oneshotBprops)
		body = cos.MustMarshal(msg)

		hreq = cmn.HreqArgs{
			Method: http.MethodPost,
			Path:   apc.URLPathBuckets.Join(bck.Name),
			Query:  q,
			Body:   body,
		}
	)
	return p._bhead(bck, &hreq)
}

func (p *proxy) _bhead(bck *cmn.Bck, hreq *cmn.HreqArgs) (http.Header, int, error) {
	smap := p.owner.smap.get()
	tsi, err := smap.GetRandTarget()
	if err != nil {
		return nil, 0, err
	}
	if bck.IsCloud() {
		config := cmn.GCO.Get()
		if config.Backend.Get(bck.Provider) == nil {
			err := &cmn.ErrMissingBackend{Provider: bck.Provider}
			ecode := http.StatusNotFound
			return nil, ecode, cmn.NewErrFailedTo(p, "lookup bucket", bck, err, ecode)
		}
	}

	// call
	var (
		hdr   http.Header
		cargs = allocCargs()
	)
	{
		cargs.si = tsi
		cargs.req = *hreq
		cargs.timeout = apc.DefaultTimeout
	}

	res := p.call(cargs, smap)
	ecode := res.status

	switch ecode {
	case http.StatusNotFound:
		if err = res.err; err == nil {
			err = cmn.NewErrRemBckNotFound(bck)
		}
	case http.StatusGone:
		err = cmn.NewErrRemoteBckOffline(bck)
	default:
		err = res.err
		hdr = res.header
	}

	freeCargs(cargs)
	freeCR(res)
	return hdr, ecode, err
}

////////////////
// misc utils //
////////////////

func resolveUUIDBMD(bmds bmds) (*bucketMD, error) {
	var (
		mlist = make(map[string][]cluMeta) // uuid => list(targetRegMeta)
		maxor = make(map[string]*bucketMD) // uuid => max-ver BMD
	)
	// results => (mlist, maxor)
	for si, bmd := range bmds {
		if bmd.Version == 0 {
			continue
		}
		mlist[bmd.UUID] = append(mlist[bmd.UUID], cluMeta{BMD: bmd, SI: si})

		if rbmd, ok := maxor[bmd.UUID]; !ok {
			maxor[bmd.UUID] = bmd
		} else if rbmd.Version < bmd.Version {
			maxor[bmd.UUID] = bmd
		}
	}
	if len(maxor) == 0 {
		return nil, errNoBMD
	}
	// by simple majority
	uuid, l := "", 0
	for u, lst := range mlist {
		if l < len(lst) {
			uuid, l = u, len(lst)
		}
	}
	for u, lst := range mlist {
		if l == len(lst) && u != uuid {
			s := fmt.Sprintf("%s: BMDs have different UUIDs with no simple majority:\n%v",
				ciError(60), mlist)
			return nil, &errBmdUUIDSplit{s}
		}
	}
	var err error
	if len(mlist) > 1 {
		s := fmt.Sprintf("%s: BMDs have different UUIDs with simple majority: %s:\n%v",
			ciError(70), uuid, mlist)
		err = &errTgtBmdUUIDDiffer{s}
	}
	bmd := maxor[uuid]
	cos.Assert(cos.IsValidUUID(bmd.UUID))
	return bmd, err
}

func ciError(num int) string {
	return fmt.Sprintf(cmn.FmtErrIntegrity, ciePrefix, num, cmn.GitHubHome)
}

//
// termination(s)
//

func (p *proxy) termKalive(action string) {
	p.keepalive.ctrl(kaSuspendMsg)

	err := fmt.Errorf("%s: term-kalive by %q", p, action)
	xreg.AbortAll(err)
}

func (p *proxy) shutdown(action string) {
	p.Stop(&errNoUnregister{action})
}

func (p *proxy) decommission(action string, opts *apc.ActValRmNode) {
	cleanupConfigDir(p.Name(), opts.KeepInitialConfig)
	if !opts.NoShutdown {
		p.Stop(&errNoUnregister{action})
	}
}

// and return from rungroup.run
func (p *proxy) Stop(err error) {
	var (
		s         = "Stopping " + p.String()
		smap      = p.owner.smap.get()
		isPrimary = smap.isPrimary(p.si)
		e, isEnu  = err.(*errNoUnregister)
	)
	if isPrimary {
		s += "(primary)"
		if !isEnu || e.action != apc.ActShutdownCluster {
			if npsi, err := smap.HrwProxy(p.SID()); err == nil {
				p.notifyCandidate(npsi, smap)
			}
		}
	}
	if err == nil {
		nlog.Infoln(s)
	} else {
		nlog.Warningln(s, "[", err, "]")
	}
	xreg.AbortAll(errors.New("p-stop"))

	p.htrun.stop(&sync.WaitGroup{}, !isPrimary && smap.isValid() && !isEnu /*rmFromSmap*/)
	p.authn.stop()
}

// on a best-effort basis, ignoring errors and bodyclose
func (p *proxy) notifyCandidate(npsi *meta.Snode, smap *smapX) {
	cargs := allocCargs()
	cargs.si = npsi
	cargs.req = cmn.HreqArgs{Method: http.MethodPut, Base: npsi.URL(cmn.NetIntraControl), Path: apc.URLPathVotePriStop.S}
	req, err := cargs.req.Req()
	if err != nil {
		return
	}
	p.setIntraHdrs(req, smap, true)
	g.client.control.Do(req) //nolint:bodyclose // exiting
	cmn.HreqFree(req)
}

//
// rate limit on the front
//

func (p *proxy) ratelimit(bck *meta.Bck, verb string, smap *smapX) (ecode int, err error) {
	if !bck.Props.RateLimit.Frontend.Enabled {
		return 0, nil
	}
	var (
		brl   *cos.BurstRateLim // bursty
		rl    = &p.ratelim
		uhash = bck.HashUname(verb)
		v, ok = rl.Load(uhash)
	)
	if ok {
		brl = v.(*cos.BurstRateLim)
	} else {
		brl, err = bck.NewFrontendRateLim(smap.CountActivePs())
		if err != nil {
			return 0, err
		}
		rl.Store(uhash, brl)
	}
	if !brl.TryAcquire() {
		return http.StatusTooManyRequests, cmn.NewErrRateLimitFrontend()
	}
	return 0, nil
}

// limit public control requests; intra-cluster requests are trusted
func (p *proxy) limitReqBody(w http.ResponseWriter, r *http.Request, maxSize int64) error {
	if r.ContentLength >= 0 && r.ContentLength <= maxSize {
		return nil
	}
	if !reqIsPub(r) {
		return nil
	}
	if err := cmn.LimitReqBody(w, r, maxSize); err != nil {
		p.writeErr(w, r, err)
		return err
	}
	return nil
}

// read a control body before decoding; jsoniter does not preserve reader errors
// maxSize:
// - public network: hard limit (413 on overflow)
// - intra-control: not a limit; selects the eager-allocation bound (see cmn.ReadBytesLarge)
func (p *proxy) readReqBody(w http.ResponseWriter, r *http.Request, maxSize int64) ([]byte, error) {
	if err := p.limitReqBody(w, r, maxSize); err != nil {
		return nil, err
	}
	var (
		body []byte
		err  error
	)
	if maxSize > cmn.MaxReqBodySize && reqIsIntraCtrl(r) {
		body, err = cmn.ReadBytesLarge(r) // (e.g., cluster metadata)
	} else {
		body, err = cmn.ReadBytes(r)
	}
	if err != nil {
		p.writeErr(w, r, err)
	}
	return body, err
}

func (p *proxy) readJSON(w http.ResponseWriter, r *http.Request, out any, maxSize int64) error {
	body, err := p.readReqBody(w, r, maxSize)
	if err != nil {
		return err
	}
	if err := jsoniter.Unmarshal(body, out); err != nil {
		return cmn.WriteErrJSON(w, r, out, err)
	}
	return nil
}

func (p *proxy) readActionMsg(w http.ResponseWriter, r *http.Request, maxSize int64) (msg *apc.ActMsg, err error) {
	if !reqIsPub(r) {
		return p.htrun.readActionMsg(w, r)
	}
	msg = &apc.ActMsg{}
	err = p.readJSON(w, r, msg, maxSize)
	return
}

func (p *proxy) readActionMsgRaw(w http.ResponseWriter, r *http.Request, maxSize int64) (am actMsgRaw, err error) {
	am.body, err = p.readReqBody(w, r, maxSize)
	if err != nil {
		return am, err
	}
	am.msg = &apc.ActMsg{}
	if err = jsoniter.Unmarshal(am.body, am.msg); err != nil {
		return am, cmn.WriteErrJSON(w, r, am.msg, err)
	}
	return am, nil
}

// bound control bodies before relaying; buffer only unknown sizes
func (p *proxy) prepareReqBody(w http.ResponseWriter, r *http.Request) error {
	if r.ContentLength >= 0 {
		return p.limitReqBody(w, r, cmn.MaxReqBodySize)
	}
	body, err := p.readReqBody(w, r, cmn.MaxReqBodySize)
	if err != nil {
		return err
	}
	restoreReqBody(r, body)
	return nil
}

// replay a buffered control body with its actual wire length
func restoreReqBody(r *http.Request, body []byte) {
	r.Body = http.NoBody
	if len(body) != 0 {
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	r.ContentLength = int64(len(body))
	r.TransferEncoding = nil
	r.Trailer = nil
}
