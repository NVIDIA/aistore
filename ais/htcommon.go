// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	rdebug "runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/NVIDIA/aistore/3rdparty/golang/mux"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/certloader"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/xact/xreg"

	jsoniter "github.com/json-iterator/go"
	"github.com/tinylib/msgp/msgp"
)

const unknownDaemonID = "unknown"

// GET(what=bmd) query param: target => primary, to remove renamed bucket (see handlePendingRenamedLB)
const whatRenamedLB = "renamedlb"

const dfltControlChanCap = 48 // Smap listeners and metasync

// intra-cluster control messages
type (
	// cluster-wide control information - replicated, versioned, and synchronized
	// usage: elect new primary, join cluster, ...
	cluMeta struct {
		Smap      *smapX             `json:"smap"`
		BMD       *bucketMD          `json:"bmd"`
		RMD       *rebMD             `json:"rmd"`
		EtlMD     *etlMD             `json:"etlMD,omitempty"`
		Config    *globalConfig      `json:"config"`
		SI        *meta.Snode        `json:"si"`
		PrimeTime int64              `json:"prime_time"`
		Flags     cos.NodeStateFlags `json:"flags"`

		// v5.2
		JoinWeight int64 `json:"join_weight,string,omitempty"`
	}

	// extend control msg: ActionMsg with an extra information for node <=> node control plane communications
	actMsgExt struct {
		apc.ActMsg
		UUID       string `json:"uuid"` // cluster-wide ID of this action (operation, transaction)
		BMDVersion int64  `json:"bmdversion,string"`
	}
)

type (
	byteRanges struct {
		Range string // cos.HdrRange, see https://www.rfc-editor.org/rfc/rfc7233#section-2.1
		Size  int64  // size, in bytes
	}

	// callResult contains HTTP response.
	callResult struct {
		v       any // unmarshalled value (only when requested via `callArgs.v`)
		err     error
		si      *meta.Snode
		header  http.Header
		details string
		bytes   []byte // response bytes (raw)
		status  int
	}

	sliceResults []*callResult
	bcastResults struct {
		s  sliceResults
		mu sync.Mutex
	}

	// cresv: call result value factory and result-type specific decoder
	// (used in both callArgs and bcastArgs)
	cresv interface {
		newV() any
		read(*callResult, io.Reader)
	}

	// callArgs: unicast control-plane call arguments
	callArgs struct {
		cresv   cresv
		si      *meta.Snode
		req     cmn.HreqArgs
		timeout time.Duration
	}

	// bcastArgs: intra-cluster broadcast call args
	bcastArgs struct {
		cresv             cresv          // call result value (comment above)
		smap              *smapX         // Smap to use
		network           string         // one of the cmn.KnownNetworks
		req               cmn.HreqArgs   // h.call args
		nodes             []meta.NodeMap // broadcast destinations - map(s)
		selected          meta.Nodes     // broadcast destinations - slice of selected few
		timeout           time.Duration  // call timeout
		to                int            // (all targets, all proxies, all nodes) enum
		nodeCount         int            // m.b. greater or equal destination count
		allAtOnce         bool           // launch every destination without the intra-cluster broadcast limit
		ignoreMaintenance bool           // do not skip nodes in maintenance mode
		noResults         bool           // ignore results
	}

	networkHandler struct {
		h   http.HandlerFunc // handler
		r   string           // resource
		net netAccess        // handler's network access
	}

	// what data to omit when sending request/response (join-cluster, kalive)
	cmetaFillOpt struct {
		htext         htext
		skipSmap      bool
		skipBMD       bool
		skipRMD       bool
		skipConfig    bool
		skipEtlMD     bool
		fillRebMarker bool
		skipPrimeTime bool
	}

	getMaxCii struct {
		h          *htrun
		maxNsti    *cos.NodeStateInfo
		other      *cos.NodeStateInfo // newest Smap > local with a different primary
		query      url.Values
		maxConfVer int64
		timeout    time.Duration
		mu         sync.Mutex
		cnt        int
		cntPrimary int // peers reporting the local primary
		voting     bool
		checkAll   bool
	}

	httpMuxers map[string]*mux.ServeMux // by http.Method

	// http server and http runner (common for proxy and target)
	netServer struct {
		s             *http.Server
		muxers        httpMuxers
		sndRcvBufSize int
		sync.Mutex
		lowLatencyToS bool
		useIPv6       bool
		reqNet        reqNet // enum { reqNetPub, ... }

		ktlsTx bool // Linux targets' public HTTPS listeners only
	}

	nlogWriter struct{}
)

var htverbs = [...]string{
	http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
	http.MethodDelete, http.MethodOptions, http.MethodTrace,
}

///////////////
// bargsPool & callArgsPool
///////////////

var (
	bargsPool = sync.Pool{New: func() any { return new(bcastArgs) }}
	cargsPool = sync.Pool{New: func() any { return new(callArgs) }}

	bargs0 bcastArgs
	cargs0 callArgs
)

func allocBcArgs() *bcastArgs {
	return bargsPool.Get().(*bcastArgs)
}

func freeBcArgs(a *bcastArgs) {
	sel := a.selected
	*a = bargs0
	if sel != nil {
		a.selected = sel[:0] // keep capacity
	}
	bargsPool.Put(a)
}

func allocCargs() *callArgs {
	return cargsPool.Get().(*callArgs)
}

func freeCargs(a *callArgs) {
	*a = cargs0
	cargsPool.Put(a)
}

////////////////
// call result: generics and pools
////////////////

type (
	cresjGeneric[T any] struct{}
	cresmGeneric[T any] struct{}
)

func (cresjGeneric[T]) newV() any                              { return new(T) }
func (c cresjGeneric[T]) read(res *callResult, body io.Reader) { res.v = c.newV(); res.jread(body) }
func (cresmGeneric[T]) newV() any                              { return new(T) }
func (c cresmGeneric[T]) read(res *callResult, body io.Reader) { res.v = c.newV(); res.mread(body) }

var (
	resultsPool = sync.Pool{
		New: func() any { return new(sliceResults) },
	}
	callResPool = sync.Pool{
		New: func() any { return new(callResult) },
	}
	callRes0 callResult
)

func allocCR() *callResult {
	a := callResPool.Get().(*callResult)
	debug.Assert(a.si == nil)
	return a
}

func freeCR(res *callResult) {
	*res = callRes0
	callResPool.Put(res)
}

func allocBcastRes(n int) sliceResults {
	a := resultsPool.Get().(*sliceResults)
	sr := *a
	if cap(sr) < n {
		sr = make(sliceResults, 0, n)
	}
	sr = sr[:0]
	return sr
}

func freeBcastRes(results sliceResults) {
	for _, res := range results {
		freeCR(res)
	}
	results = results[:0] // to reuse
	resultsPool.Put(&results)
}

////////////////
// callResult //
////////////////

// intra: size comes from a cluster peer (see htrun.call)
func (res *callResult) read(body io.Reader, size int64, intra bool) {
	if intra {
		res.bytes, res.err = cmn.ReadAllIntra(body, size)
	} else {
		res.bytes, res.err = cmn.ReadAllN(body, size)
	}
}

func (res *callResult) jread(body io.Reader) {
	res.err = jsoniter.NewDecoder(body).Decode(res.v)
}

func (res *callResult) mread(body io.Reader) {
	vv, ok := res.v.(msgp.Decodable)
	debug.Assert(ok)
	buf, slab := memsys.PageMM().AllocSize(cmn.MsgpLsoBufSize)
	res.err = vv.DecodeMsg(msgp.NewReaderBuf(body, buf))
	slab.Free(buf)
}

//
// error helpers for intra-cluster calls
//

func (res *callResult) unwrap() (err error) {
	err = errors.Unwrap(res.err)
	if err == nil {
		err = res.err
	}
	return
}

func (res *callResult) toErr() error {
	if res.err == nil {
		return nil
	}
	// is cmn.ErrHTTP
	if herr := cmn.AsErrHTTP(res.err); herr != nil {
		debug.Assert(herr.Status == res.status, "herr status: ", herr.Status, " vs http status: ", res.status)
		if herr.Message == "" {
			herr.Message = res.details
		}
		return herr
	}
	// res => cmn.ErrHTTP
	if res.status >= http.StatusBadRequest {
		var detail string
		if res.details != "" {
			detail = "[" + res.details + "]"
		}
		return res.herr(nil, fmt.Sprintf("%v%s", res.err, detail))
	}
	if res.details == "" {
		return res.err
	}
	return cmn.NewErrFailedTo(nil, "call "+res.si.StringEx(), res.details, res.err)
}

// (compare w/ cmn.CheckResp())
func (res *callResult) herr(r *http.Request, msg string) *cmn.ErrHTTP {
	orig := &cmn.ErrHTTP{}
	if err := jsoniter.Unmarshal(cos.UnsafeB(msg), orig); err == nil {
		if orig.Status >= http.StatusBadRequest {
			debug.Assert(orig.Status == res.status, "herr status: ", orig.Status, " vs http status: ", res.status)
			return orig
		}
		// valid json w/ bad status - use http status (unlikely)
	}

	nherr := cmn.NewErrHTTP(r, errors.New(msg), res.status)
	if res.si != nil {
		nherr.Node = res.si.StringEx()
	}
	return nherr
}

func (res *callResult) errorf(format string, a ...any) error {
	debug.Assert(res.err != nil)
	// add formatted
	msg := fmt.Sprintf(format, a...)
	if herr := cmn.AsErrHTTP(res.err); herr != nil {
		herr.Message = msg + ": " + herr.Message
		res.err = herr
	} else {
		res.err = errors.New(msg + ": " + res.err.Error())
	}
	return res.toErr()
}

////////////////
// nlogWriter //
////////////////

const tlsHandshakeErrorPrefix = "http: TLS handshake error"

func (*nlogWriter) Write(p []byte) (int, error) {
	s := string(p)
	// Ignore TLS handshake errors (see: https://github.com/golang/go/issues/26918).
	if strings.Contains(s, tlsHandshakeErrorPrefix) {
		return len(p), nil
	}

	nlog.Errorln(s)

	stacktrace := rdebug.Stack()
	nlog.Errorln(string(stacktrace))
	return len(p), nil
}

///////////////
// netServer //
///////////////

func isSelfJoin(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Path == apc.URLPathCluAutoReg.S
}

// dispatch request to the handler with the closest matching URL
func (server *netServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case server.reqNet != reqNetPub:
		// intra-cluster listener
		server.muxers._serveHTTP(w, r)

	case isSelfJoin(r):
		// self-join: remove intra-cluster headers
		delete(r.Header, apc.HdrSenderID)
		delete(r.Header, apc.HdrSenderName)
		server.muxers._serveHTTP(w, r)

	default:
		// pub listener: reject spoofed intra-cluster header
		// (and note: apc.HdrSenderName cannot stand alone)
		if v := cos.GetHdr(r.Header, apc.HdrSenderID); v != "" {
			err := fmt.Errorf("unexpected intra-cluster header on pub: '%s=%s'", apc.HdrSenderID, v)
			cmn.WriteErr(w, r, err, http.StatusForbidden)
			return
		}
		server.muxers._serveHTTP(w, r)
	}
}

const (
	dfltIdleTimeout = cmn.DfltMaxIdleTimeout
)

func (server *netServer) listen(addr string, logger *log.Logger, tlsConf *tls.Config, config *cmn.Config) error {
	server.Lock()
	server.s = &http.Server{
		Addr:              addr,
		Handler:           server,
		ErrorLog:          logger,
		ReadHeaderTimeout: apc.ReadHeaderTimeout,
		IdleTimeout:       dfltIdleTimeout,
		ConnContext:       server.connContext,
	}
	if timeout, isSet := cmn.ParseReadHeaderTimeout(); isSet { // optional env var
		server.s.ReadHeaderTimeout = timeout
	}

	// NOTE: socket-level options (SO_RCVBUF / SO_SNDBUF, IP_TOS / IPV6_TCLASS)
	// are currently applied via http.Server.ConnState at StateNew, which
	// requires the connection to be a *net.TCPConn - to obtain syscall.RawConn.
	// When HTTPS is enabled, the connection passed to ConnState is *tls.Conn
	// (wrapped TCP), making a direct TCP assertion invalid.
	//
	// TODO: for HTTPS, consider moving the code to the Accept() path _or_ using
	// net.ListenConfig.Control before TLS wrapping.
	// (the kTLS-tx listener already does the former - see _listenAndServeKtls)

	if (server.sndRcvBufSize > 0 || server.lowLatencyToS) && !config.Net.HTTP.UseHTTPS {
		server.s.ConnState = server.connStateListener
	}

	server.s.TLSConfig = tlsConf
	server.Unlock()

	return server._listen(config)
}

// executes before the TLS handshake (later, the stored kTLS state is
// updated when the connection is armed)
func (server *netServer) connContext(ctx context.Context, conn net.Conn) context.Context {
	ctx = context.WithValue(ctx, keyReqNet, server.reqNet)
	if state, ok := conn.(ktlsState); ok {
		ctx = context.WithValue(ctx, keyKtls, state)
	}
	return ctx
}

func (server *netServer) _listen(config *cmn.Config) (err error) {
	var (
		tag     string
		retried bool
	)

retry:
	switch {
	case config.Net.HTTP.UseHTTPS && server.ktlsTx:
		tag = "HTTPS(kTLS-tx)"
		err = server._listenAndServeKtls()

	case config.Net.HTTP.UseHTTPS:
		tag = "HTTPS"
		err = server.s.ListenAndServeTLS("", "")

	default:
		tag = "HTTP"
		err = server.s.ListenAndServe()
	}

	if err == http.ErrServerClosed {
		return nil
	}

	if errors.Is(err, syscall.EADDRINUSE) && !retried {
		nlog.Warningf("%q - shutting-down-and-restarting or else? retrying just once...", err)
		time.Sleep(max(5*time.Second, config.Timeout.MaxKeepalive.D()))
		retried = true
		goto retry
	}

	nlog.Errorf("%s terminated with error: %v", tag, err)
	return err
}

func (server *netServer) _listenAndServeKtls() error {
	var (
		lc           net.ListenConfig
		configureTCP func(*net.TCPConn)
	)
	ln, err := lc.Listen(context.Background(), "tcp", server.s.Addr)
	if err != nil {
		return err
	}

	// unlike the non-kTLS HTTPS path, socket options are applied at Accept
	// (see the note in (*netServer).listen)
	if server.sndRcvBufSize > 0 || server.lowLatencyToS {
		configureTCP = server.configureTCP
	}

	listener, err := newKtlsListener(ln, server.s.TLSConfig, configureTCP)
	if err != nil {
		ln.Close()
		return err
	}

	return server.s.Serve(listener)
}

// reuse server.connStateListener (see below)
func (server *netServer) configureTCP(tcp *net.TCPConn) { server.connStateListener(tcp, http.StateNew) }

func newTLS(conf *cmn.TLSConf, cl *certloader.CertLoader) (tlsConf *tls.Config, err error) {
	var (
		pool       *x509.CertPool
		caCert     []byte
		clientAuth = tls.ClientAuthType(conf.ClientAuthTLS)
	)
	tlsConf = &tls.Config{
		ClientAuth: clientAuth,
	}
	if clientAuth >= tls.VerifyClientCertIfGiven {
		if caCert, err = os.ReadFile(conf.ClientCA); err != nil {
			return nil, fmt.Errorf("new-tls: failed to read PEM %q, err: %w", conf.ClientCA, err)
		}

		// from https://github.com/golang/go/blob/master/src/crypto/x509/cert_pool.go:
		// "On Unix systems other than macOS the environment variables SSL_CERT_FILE and
		// SSL_CERT_DIR can be used to override the system default locations for the SSL
		// certificate file and SSL certificate files directory, respectively. The
		// latter can be a colon-separated list."
		pool, err = x509.SystemCertPool()
		if err != nil {
			return nil, fmt.Errorf("new-tls: failed to load system cert pool, err: %w", err)
		}
		if ok := pool.AppendCertsFromPEM(caCert); !ok {
			return nil, fmt.Errorf("new-tls: failed to append CA certs from PEM %q", conf.ClientCA)
		}
		tlsConf.ClientCAs = pool
	}
	tlsConf.GetCertificate, err = cl.GetCert()
	return tlsConf, err
}

func (server *netServer) connStateListener(c net.Conn, cs http.ConnState) {
	if cs != http.StateNew {
		return
	}
	tcpconn, ok := c.(*net.TCPConn)
	debug.Assert(ok)

	// detect actual IP version from the connection
	// (may differ from config in misconfigurations (or future dual-stack))
	useIPv6 := server.useIPv6
	if ra, ok := tcpconn.RemoteAddr().(*net.TCPAddr); ok && ra.IP != nil {
		useIPv6 = ra.IP.To4() == nil
	}

	rawconn, err := tcpconn.SyscallConn()
	if err != nil {
		nlog.Errorln("FATAL tcpconn.SyscallConn err:", err) // (unlikely)
		return
	}
	args := cmn.TransportArgs{SndRcvBufSize: server.sndRcvBufSize, LowLatencyToS: server.lowLatencyToS, PreferIPv6: useIPv6}
	args.ServerControl(rawconn)
}

func (server *netServer) shutdown(config *cmn.Config) {
	server.Lock()
	defer server.Unlock()
	if server.s == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), config.Timeout.MaxHostBusy.D())
	if err := server.s.Shutdown(ctx); err != nil {
		nlog.Warningln("http server shutdown err:", err)
	}
	cancel()
}

////////////////
// httpMuxers //
////////////////

// interface guard
var (
	_ http.Handler = (*netServer)(nil)
)

func newMuxers(enableTracing bool) httpMuxers {
	m := make(httpMuxers, len(htverbs))
	for _, v := range htverbs {
		m[v] = mux.NewServeMux(enableTracing)
	}
	return m
}

func (m httpMuxers) _serveHTTP(w http.ResponseWriter, r *http.Request) {
	if sm, ok := m[r.Method]; ok {
		sm.ServeHTTP(w, r)
		return
	}
	cmn.WriteErr405(w, r)
}

/////////////////
// clusterInfo //
/////////////////

func (p *proxy) fillNsti(nsti *cos.NodeStateInfo) {
	p.htrun.fill(nsti)
	onl := true
	flt := nlFilter{Kind: apc.ActRebalance, OnlyRunning: &onl}
	if nl := p.notifs.find(flt); nl != nil {
		nsti.Flags = nsti.Flags.Set(cos.Rebalancing)
	}
}

func (t *target) fillNsti(nsti *cos.NodeStateInfo) {
	t.htrun.fill(nsti)
	marked := xreg.GetRebMarked()

	// (running | interrupted | ok)
	if xreb := marked.Xact; xreb != nil {
		nsti.Flags = nsti.Flags.Set(cos.Rebalancing)
	} else if marked.Interrupted {
		nsti.Flags = nsti.Flags.Set(cos.RebalanceInterrupted)
	}

	// node restarted
	if marked.Restarted {
		nsti.Flags = nsti.Flags.Set(cos.NodeRestarted)
	}

	marked = xreg.GetResilverMarked()
	if marked.Xact != nil {
		nsti.Flags = nsti.Flags.Set(cos.Resilvering)
	}
	if marked.Interrupted {
		nsti.Flags = nsti.Flags.Set(cos.ResilverInterrupted)
	}
}

func (h *htrun) fill(nsti *cos.NodeStateInfo) {
	var (
		smap = h.owner.smap.get()
		bmd  = h.owner.bmd.get()
		rmd  = h.owner.rmd.get()
		etl  = h.owner.etl.get()
	)
	smap.fill(nsti)
	nsti.BMD.Version = bmd.version()
	nsti.BMD.UUID = bmd.UUID
	nsti.RMD.Version = rmd.Version
	nsti.Config.Version = h.owner.config.version()
	nsti.EtlMD.Version = etl.version()
	if h.ClusterStarted() {
		nsti.Flags = nsti.Flags.Set(cos.ClusterStarted)
	}
	if h.NodeStarted() {
		nsti.Flags = nsti.Flags.Set(cos.NodeStarted)
	}
}

func (smap *smapX) fill(nsti *cos.NodeStateInfo) {
	nsti.Smap.Version = smap.version()
	nsti.Smap.UUID = smap.UUID
	if smap.Primary != nil {
		nsti.Smap.Primary.CtrlURL = smap.Primary.URL(cmn.NetIntraControl)
		nsti.Smap.Primary.PubURL = smap.Primary.URL(cmn.NetPublic)
		nsti.Smap.Primary.ID = smap.Primary.ID()
		if voteInProgress() != nil {
			nsti.Flags = nsti.Flags.Set(cos.VoteInProgress)
		}
	}
}

///////////////
// getMaxCii //
///////////////

func (c *getMaxCii) do(si *meta.Snode, wg cos.WG, smap *smapX) {
	var nsti *cos.NodeStateInfo
	body, _, err := c.h.reqHealth(si, c.timeout, c.query, smap, false /*retry pub-addr*/)
	if err != nil {
		goto ret
	}
	if nsti = extractCii(body, smap, c.h.si, si); nsti == nil {
		goto ret
	}
	if nsti.Smap.UUID != smap.UUID {
		if nsti.Smap.UUID == "" {
			goto ret
		}
		if smap.UUID != "" {
			// FATAL: cluster integrity error (cie)
			cos.ExitLogf("%s: split-brain uuid [%s %s] vs %+v", ciError(cieMetadataUUID), c.h, smap.StringEx(), nsti.Smap)
		}
	}
	c.mu.Lock()
	if nsti.Smap.Primary.ID == smap.Primary.ID() {
		c.cntPrimary++
	} else if nsti.Smap.Version > smap.version() && (c.other == nil || nsti.Smap.Version > c.other.Smap.Version) {
		c.other = nsti
	}
	c.voting = c.voting || nsti.Flags.IsSet(cos.VoteInProgress)

	if c.maxNsti.Smap.Version < nsti.Smap.Version {
		// reset confirmation count if there's any sign of disagreement
		if c.maxNsti.Smap.Primary.ID != nsti.Smap.Primary.ID || nsti.Flags.IsSet(cos.VoteInProgress) {
			c.cnt = 1
		} else {
			c.cnt++
		}
		c.maxNsti = nsti
	} else if c.maxNsti.SmapEqual(nsti) {
		c.cnt++
	}
	if c.maxConfVer < nsti.Config.Version {
		c.maxConfVer = nsti.Config.Version
	}
	c.mu.Unlock()
ret:
	wg.Done()
}

// have enough confirmations?
func (c *getMaxCii) haveEnough() (yes bool) {
	c.mu.Lock()
	yes = c.cnt >= maxVerConfirmations
	c.mu.Unlock()
	return
}

func extractCii(body []byte, smap *smapX, self, si *meta.Snode) *cos.NodeStateInfo {
	var nsti cos.NodeStateInfo
	if err := jsoniter.Unmarshal(body, &nsti); err != nil {
		nlog.Errorf("%s: failed to unmarshal clusterInfo, err: %v", self, err)
		return nil
	}
	if smap.UUID != nsti.Smap.UUID {
		nlog.Errorf("%s: Smap have different UUIDs: %s and %s from %s", self, smap.UUID, nsti.Smap.UUID, si)
		return nil
	}
	return &nsti
}

////////////////
// apiRequest //
////////////////

type apiRequest struct {
	bck *meta.Bck // out: initialized bucket

	// URL query: the conventional/slow and
	// the fast alternative tailored exclusively for the datapath (either/or)
	dpq   *dpq
	query url.Values

	prefix []string // in: URL must start with these items
	items  []string // out: URL items after the prefix

	after  int // in: the number of items after the prefix
	bckIdx int // TODO: used only httpecget() - optimize out
}

var (
	apiReqPool sync.Pool
	apireq0    apiRequest
)

func apiReqAlloc(after int, prefix []string, useDpq bool) (a *apiRequest) {
	if v := apiReqPool.Get(); v != nil {
		a = v.(*apiRequest)
	} else {
		a = &apiRequest{}
	}
	a.after, a.prefix = after, prefix
	if useDpq {
		a.dpq = dpqAlloc()
	}
	return a
}

func apiReqFree(a *apiRequest) {
	if a.dpq != nil {
		dpqFree(a.dpq)
	}
	*a = apireq0
	apiReqPool.Put(a)
}

// validates the POST object name at its action-defined wire location
func validateObjPostName(msg *apc.ActMsg, apireq *apiRequest) error {
	switch {
	case msg.Action == apc.ActBlobDl:
		debug.Assert(apireq.after == 1)
		return cos.ValidateOname(msg.Name)
	case apireq.after == 2:
		return cos.ValidateOname(apireq.items[1])
	default:
		return nil // bucket-only action (promote or unsupported)
	}
}

//
// misc helpers
//

// http response: xaction ID most of the time but may be any string
func writeXid(w http.ResponseWriter, xid string) {
	debug.Assert(xid != "")
	w.Header().Set(cos.HdrContentLength, strconv.Itoa(len(xid)))
	w.Write(cos.UnsafeB(xid))
}

func newBckFromQ(bckName string, query url.Values, dpq *dpq) (*meta.Bck, error) {
	bck := _bckFromQ(bckName, query, dpq)
	normp, err := cmn.NormalizeProvider(bck.Provider)
	if err == nil {
		bck.Provider = normp
		err = bck.Validate()
	}
	return bck, err
}

func qbckFromDpq(bckName string, dpq *dpq) (*cmn.QueryBcks, error) {
	qbck := (*cmn.QueryBcks)(_bckFromQ(bckName, nil, dpq))
	err := qbck.Validate()
	return qbck, err
}

func _bckFromQ(bckName string, query url.Values, dpq *dpq) *meta.Bck {
	var (
		provider  string
		namespace cmn.Ns
	)
	if query != nil {
		debug.Assert(dpq == nil)
		provider = query.Get(apc.QparamProvider)
		namespace = cmn.ParseNsUname(query.Get(apc.QparamNamespace))
	} else {
		provider = dpq.bck.provider
		namespace = cmn.ParseNsUname(dpq.bck.namespace)
	}
	return &meta.Bck{Name: bckName, Provider: provider, Ns: namespace}
}

func newBckFromQuname(query url.Values, required bool) (*meta.Bck, error) {
	uname := query.Get(apc.QparamBckTo)
	if uname == "" {
		if required {
			return nil, fmt.Errorf("missing %q query parameter", apc.QparamBckTo)
		}
		return nil, nil
	}
	bck, _, err := meta.ParseUname(uname, false)
	return bck, err
}

func _reMirror(bprops, nprops *cmn.Bprops) bool {
	if !bprops.Mirror.Enabled && nprops.Mirror.Enabled {
		return true
	}
	if bprops.Mirror.Enabled && nprops.Mirror.Enabled {
		return bprops.Mirror.Copies != nprops.Mirror.Copies
	}
	return false
}

// return true when changing the bucket policy changes object ownership
func _rePlacement(bprops, nprops *cmn.Bprops, smap *smapX) bool {
	if _uniformPlacement(bprops) == _uniformPlacement(nprops) {
		return false
	}
	var first int64
	for _, tsi := range smap.Tmap {
		if tsi.InMaintOrDecomm() {
			continue
		}
		w := tsi.PlacementWeight()
		if first == 0 {
			first = w
		} else if w != first {
			return true
		}
	}
	return false
}

func _uniformPlacement(props *cmn.Bprops) bool {
	return props.Placement != nil && props.Placement.Weighting == cmn.WeightingUniform
}

// moving a sliced EC object's owner may displace a slice to a spare target
func checkECPlacement(bck *meta.Bck, props *cmn.Bprops, smap *smapX) error {
	ec := &props.EC
	if !ec.Enabled || ec.ObjSizeLimit == cmn.ObjSizeToAlwaysReplicate {
		return nil
	}
	required, available := ec.DataSlices+ec.ParitySlices+2, smap.CountActiveTs()
	if available < required {
		return cmn.NewErrNotEnoughTargets(fmt.Sprintf("changing placement of %s with EC %d:%d requires %d active targets (including a spare), have %d",
			bck.Cname(""), ec.DataSlices, ec.ParitySlices, required, available))
	}
	return nil
}

func _reEC(bprops, nprops *cmn.Bprops, bck *meta.Bck, smap *smapX) (targetCnt int, yes bool) {
	if !nprops.EC.Enabled {
		if bprops.EC.Enabled {
			// abort running ec-encode xaction, if exists
			flt := xreg.Flt{Kind: apc.ActECEncode, Bck: bck}
			xreg.DoAbort(&flt, errors.New("ec-disabled"))
		}
		return
	}
	if smap != nil {
		targetCnt = smap.CountActiveTs()
	}
	if !bprops.EC.Enabled ||
		(bprops.EC.DataSlices != nprops.EC.DataSlices || bprops.EC.ParitySlices != nprops.EC.ParitySlices) {
		yes = true
	}
	return
}
