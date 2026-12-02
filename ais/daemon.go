// Package ais provides AIStore's proxy and target nodes.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package ais

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/feat"
	"github.com/NVIDIA/aistore/cmn/k8s"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/space"
	"github.com/NVIDIA/aistore/sys"
	"github.com/NVIDIA/aistore/tracing"
	"github.com/NVIDIA/aistore/xact/xs"

	"golang.org/x/sys/unix"
)

const usecli = " -role=<proxy|target> -config=</dir/config.json> -local_config=</dir/local-config.json> ..."

type (
	daemonCtx struct {
		rg        *rungroup
		version   string // major.minor.build (see cmd/aisnode)
		buildTime string // YYYY-MM-DD HH:MM:SS-TZ
		EP        string // env "AIS_PRIMARY_EP"
		runAt     int64  // mono.NanoTime() when the runners start
		resilver  struct {
			reason   string // Reason why resilver needs to be run.
			required bool   // Determines if the resilver needs to be started.
		}
		cli cliFlags
	}
	cliFlags struct {
		localConfigPath  string // path to local config
		globalConfigPath string // path to global config
		role             string // proxy | target
		daemonID         string // daemon ID to assign
		daemonIDSource   string // node ID derivation mode
		confCustom       string // "key1=value1,key2=value2" formatted to override selected entries in config
		primary          struct {
			ntargets    int  // expected number of targets in a starting-up cluster
			skipStartup bool // determines if primary should skip waiting for targets to join
		}
		transient bool // true: keep command-line provided `-config-custom` settings in memory only
		target    struct {
			// do not try to auto-join cluster upon startup - stand by and wait for admin request
			standby bool
			// force starting up with a lost or missing mountpath
			startWithLostMountpath bool
			// use loopback devices
			useLoopbackDevs bool
		}
		usage bool // show usage and exit
	}
	runRet struct {
		err  error
		name string
	}
	rungroup struct {
		rs    map[string]cos.Runner
		errCh chan runRet
	}
)

var daemon = daemonCtx{}

func initFlags(flset *flag.FlagSet) {
	// role aka `DaeType`
	flset.StringVar(&daemon.cli.role, "role", "", "_role_ of this aisnode: 'proxy' OR 'target'")
	flset.StringVar(&daemon.cli.daemonID, daemonIDFlag, "", "user-specified node ID (advanced usage only!)")
	flset.StringVar(&daemon.cli.daemonIDSource, daemonIDSourceFlag, "",
		"node ID source: k8s-pod or k8s-pod:<scope> (overrides "+daemonIDSourceEnv+")")

	// config itself and its command line overrides
	flset.StringVar(&daemon.cli.globalConfigPath, "config", "",
		"config filename: local file that stores the global cluster configuration")
	flset.StringVar(&daemon.cli.localConfigPath, "local_config", "",
		"config filename: local file that stores daemon's local configuration")
	flset.StringVar(&daemon.cli.confCustom, "config_custom", "",
		"\"key1=value1,key2=value2\" formatted string to override selected entries in config")
	flset.BoolVar(&daemon.cli.transient, "transient", false, "false: store customized (via '-config_custom') configuration\n"+
		"true: keep '-config_custom' settings in memory only (non-persistent)")
	flset.BoolVar(&daemon.cli.usage, "h", false, "show usage and exit")

	// target-only
	flset.BoolVar(&daemon.cli.target.standby, "standby", false,
		"when starting up, do not try to auto-join cluster - stand by and wait for admin request (target-only)")
	flset.BoolVar(&daemon.cli.target.useLoopbackDevs, "loopback", false,
		"use loopback devices (local playground, target-only)")
	flset.BoolVar(&daemon.cli.target.startWithLostMountpath, "start_with_lost_mountpath", false,
		"force starting up with a lost or missing mountpath (target-only)")

	// primary-only:
	flset.IntVar(&daemon.cli.primary.ntargets, "ntargets", 0,
		"number of storage targets expected to be joining at startup (optional, primary-only)")
	flset.BoolVar(&daemon.cli.primary.skipStartup, "skip_startup", false,
		"whether primary, when starting up, should skip waiting for target joins (used only in tests)")
}

func initDaemon(version, buildTime string) cos.Runner {
	const erfm = "Missing `%s` flag pointing to configuration file (must be provided via command line)\n"
	var (
		flset  *flag.FlagSet
		config *cmn.Config
	)
	// flags
	flset = flag.NewFlagSet(os.Args[0], flag.ExitOnError) // discard flags of imported packages
	initFlags(flset)
	flset.Parse(os.Args[1:])
	if daemon.cli.usage || len(os.Args) == 1 {
		fmt.Fprintln(os.Stderr, "  Usage: "+os.Args[0]+usecli+"\n")
		flset.PrintDefaults()
		fmt.Fprintln(os.Stderr, "  ---")
		fmt.Fprintf(os.Stderr, "  Version %s (build: %s)\n", version, buildTime)
		fmt.Fprintln(os.Stderr, "  Usage:\n\t"+os.Args[0]+usecli)
		os.Exit(0)
	}
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Fprintf(os.Stderr, "version %s (build: %s)\n", version, buildTime)
		os.Exit(0)
	}
	os.Args = []string{os.Args[0]}
	flag.Parse() // so that imported packages don't complain

	// validation
	if daemon.cli.role != apc.Proxy && daemon.cli.role != apc.Target {
		cos.ExitLogf("invalid node's role %q, expecting %q or %q", daemon.cli.role, apc.Proxy, apc.Target)
	}
	if err := validatePodIDSource(); err != nil {
		cos.ExitLog(err)
	}
	if daemon.cli.globalConfigPath == "" {
		cos.ExitLogf(erfm, "config")
	}
	if daemon.cli.localConfigPath == "" {
		cos.ExitLogf(erfm, "local-config")
	}

	// config; once loaded can use nlog
	config = &cmn.Config{}
	if err := cmn.LoadConfig(daemon.cli.globalConfigPath, daemon.cli.localConfigPath, daemon.cli.role, config); err != nil {
		cos.ExitLog(err)
	}
	cmn.GCO.Put(config)

	// Examples overriding default configuration at a node startup via command line:
	// 1) set client timeout to 13s and store the updated value on disk:
	// $ aisnode -config=/etc/ais.json -local_config=/etc/ais_local.json -role=target \
	//   -config_custom="client.client_timeout=13s"
	//
	// 2) same as above except that the new timeout will remain transient
	//    (won't persist across restarts):
	// $ aisnode -config=/etc/ais.json -local_config=/etc/ais_local.json -role=target -transient=true \
	//   -config_custom="client.client_timeout=13s"
	// 3) e.g. updating log level:
	//   -config_custom="log.level=4611"
	//   (once done, `ais config node ... inherited log` will show "3 (modules: ec,xs)")
	if daemon.cli.confCustom != "" {
		var (
			toUpdate = &cmn.ConfigToSet{}
			kvs      = strings.Split(daemon.cli.confCustom, ",")
		)
		if err := toUpdate.FillFromKVS(kvs); err != nil {
			cos.ExitLog(err)
		}
		if err := setConfigInMem(toUpdate, config, apc.Daemon, true /*transient*/); err != nil {
			cos.ExitLogf("failed to update config in memory: %v", err)
		}

		overrideConfig := cmn.GCO.MergeOverride(toUpdate)
		if !daemon.cli.transient {
			if err := cmn.SaveOverrideConfig(config.ConfigDir, overrideConfig); err != nil {
				cos.ExitLogf("failed to save 'override' config: %v", err)
			}
		}
	}

	daemon.version, daemon.buildTime = version, buildTime

	contForced := config.Features.IsSet(feat.ForceContainerCPUMem)
	contTag := sys.Init(contForced)
	loghdr := _loghdr(contTag)

	daemon.rg = &rungroup{rs: make(map[string]cos.Runner, 6)}
	hk.Init(true /*run*/)
	daemon.rg.add(hk.HK)

	// K8s
	k8s.Init()

	// primary 'host[:port]' endpoint or URL from the environment
	if daemon.EP = os.Getenv(env.AisPrimaryEP); daemon.EP != "" {
		scheme := "http"
		if config.Net.HTTP.UseHTTPS {
			scheme = "https"
		}
		if strings.Contains(daemon.EP, "://") {
			u, err := url.Parse(daemon.EP)
			if err != nil {
				cos.ExitLogf("invalid environment %s=%s: %v", env.AisPrimaryEP, daemon.EP, err)
			}
			if u.Path != "" && u.Path != "/" {
				cos.ExitLogf("invalid environment %s=%s (not expecting path %q)",
					env.AisPrimaryEP, daemon.EP, u.Path)
			}
			// reassemble and compare
			ustr := scheme + "://" + u.Hostname()
			if port := u.Port(); port != "" {
				ustr += ":" + port
			}
			if ustr != daemon.EP {
				nlog.Warningln("environment-set primary URL mismatch:", daemon.EP, "vs", ustr)
				daemon.EP = ustr
			}
		} else {
			daemon.EP = scheme + "://" + daemon.EP
		}
	}

	// fork (proxy | target)
	co := newConfigOwner(config)
	if daemon.cli.role == apc.Proxy {
		xs.Pinit()
		p := newProxy(co)
		p.init(config)
		title := _loghdr2(p.si, loghdr)
		nlog.Infoln(title)

		// aux plumbing
		nlog.SetTitle(title)
		cmn.Init(p.si.Name(), nil, p.toggleSignVerify)

		// init distributed tracing
		tracing.Init(config.Tracing, p.si, nil, version)

		// check ulimits
		checkUlimits(apc.UlimitProxy, config.TestingEnv())

		return p
	}

	t := newTarget(co)
	t.init(config)

	// reg xaction factories
	xs.Tinit(t)
	space.Xreg()

	title := _loghdr2(t.si, loghdr)
	nlog.Infoln(title)

	// aux plumbing
	nlog.SetTitle(title)
	cmn.Init(t.si.Name(), fs.CleanPathErr, t.toggleSignVerify)

	// init distributed tracing
	tracing.Init(config.Tracing, t.si, nil, version)

	cmn.InitObjProps2Hdr()

	// check ulimits
	checkUlimits(apc.UlimitTarget, config.TestingEnv())

	return t
}

func _loghdr2(si *meta.Snode, loghdr string) string {
	var (
		sb cos.SB
		l  = 5 + len(si.Name()) + 2 + len(loghdr) + 2
	)
	sb.Init(l)
	sb.WriteString("Node ")
	sb.WriteString(si.Name())
	sb.WriteString(", ")
	sb.WriteString(loghdr)
	sb.WriteString("\n")
	return sb.String()
}

func _loghdr(contTag string) (loghdr string) {
	var (
		sb cos.SB
		l  = 160
	)
	sb.Init(l)
	sb.WriteString("Version ")
	sb.WriteString(daemon.version)
	if debug.ON() {
		sb.WriteString(", DEBUG build ")
	} else {
		sb.WriteString(", build ")
	}
	sb.WriteString(daemon.buildTime)
	sb.WriteString(", ")
	sb.WriteString(runtime.Version())

	cpus := sys.NumCPU()
	sb.WriteString(", CPUs(")
	sb.WriteInt(cpus)
	sb.WriteString(", runtime=")
	sb.WriteInt(runtime.NumCPU())
	sb.WriteUint8(')')

	if contTag != "" {
		sb.WriteString(", container:")
		sb.WriteString(contTag)
	}
	loghdr = sb.String()
	nlog.Infoln(loghdr) // redundant (see below), prior to start/init
	return loghdr
}

func newProxy(co *configOwner) *proxy {
	p := &proxy{}
	p.owner.config = co
	return p
}

func newTarget(co *configOwner) *target {
	t := &target{}
	t.owner.bmd = newBMDOwnerTgt()
	t.owner.etl = newEtlMDOwnerTgt()
	t.owner.config = co
	return t
}

func checkUlimits(expectMax uint64, testingEnv bool) {
	lim := unix.Rlimit{}
	err := unix.Getrlimit(unix.RLIMIT_NOFILE, &lim)
	if err != nil {
		nlog.Errorln("failed to get file descriptor limit:", err)
		return
	}
	if lim.Cur >= expectMax {
		return
	}
	// warn
	s := fmt.Sprintf("file descriptor limit is low (%d); hard limit (%d); recommended %d+",
		lim.Cur, lim.Max, expectMax)
	if testingEnv {
		nlog.Infoln("Warning:", s)
	} else {
		nlog.Warningln(s, "for production")
	}
}

// Run is the 'main' where everything gets started
func Run(version, buildTime string) int {
	signal.Ignore(syscall.SIGHUP) // see also runAll below

	rmain := initDaemon(version, buildTime)
	daemon.runAt = mono.NanoTime()
	err := daemon.rg.runAll(rmain)

	// stop traceprovider, if running.
	tracing.Shutdown()

	if err == nil {
		nlog.Infoln("Terminated OK")
		return 0
	}
	if e, ok := err.(*cos.ErrSignal); ok {
		nlog.Infoln("Terminated OK via", e)
		return e.ExitCode()
	}
	if errors.Is(err, cmn.ErrStartupTimeout) {
		// NOTE:
		// stats and keepalive runners wait for the ClusterStarted() - i.e., for the primary
		// to reach the corresponding stage. There must be an external "restarter" (e.g. K8s)
		// to restart the daemon if the primary gets killed or panics prior (to reaching that state)
		nlog.Errorln("Timed-out while starting up")
	}
	nlog.Errorln("Terminated with err:", err)
	return 1
}

//////////////
// rungroup //
//////////////

func (g *rungroup) add(r cos.Runner) {
	debug.AssertFunc(func() bool { return r.Name() != "" })
	_, exists := g.rs[r.Name()]
	debug.Assert(!exists)

	g.rs[r.Name()] = r
}

func (g *rungroup) run(r cos.Runner) {
	err := r.Run()
	if err != nil {
		nlog.Warningf("runner [%s] exited with err [%v]", r.Name(), err)
	}
	g.errCh <- runRet{err, r.Name()}
}

func (g *rungroup) runAll(mainRunner cos.Runner) error {
	g.errCh = make(chan runRet, len(g.rs))

	termCh := make(chan os.Signal, 1)
	signal.Notify(termCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)

	// run all, housekeeper first
	go g.run(hk.HK)
	runtime.Gosched()
	hk.WaitStarted()
	for _, r := range g.rs {
		if r.Name() != hk.HK.Name() {
			go g.run(r)
		}
	}

	var (
		ret     runRet
		pending = len(g.rs) // runner completions still to collect
	)
	select {
	case ret = <-g.errCh:
		pending--
	case s := <-termCh:
		ret = runRet{
			err:  cos.NewSignalError(s.(syscall.Signal)),
			name: "signal",
		}
	}
	signal.Stop(termCh)

	// Stop all runners, target (or proxy) first.
	nlog.SetStopping()
	if ret.name != mainRunner.Name() {
		mainRunner.Stop(ret.err)
	}
	for _, r := range g.rs {
		if r.Name() != mainRunner.Name() {
			r.Stop(ret.err)
		}
	}

	for range pending {
		<-g.errCh
	}
	return ret.err
}

///////////////
// daemon ID //
///////////////

const (
	daemonIDEnv  = "AIS_DAEMON_ID"
	daemonIDFlag = "daemon_id"

	daemonIDSourceEnv  = "AIS_DAEMON_ID_SOURCE"
	daemonIDSourceFlag = "daemon_id_source"
)

func podIDSource() (source, option string) {
	source, option = daemon.cli.daemonIDSource, "-"+daemonIDSourceFlag
	if source == "" {
		source, option = os.Getenv(daemonIDSourceEnv), daemonIDSourceEnv
	}
	return source, option
}

// validate syntax at startup, whether or not derivation is needed
func validatePodIDSource() error {
	source, option := podIDSource()
	if source == "" {
		return nil
	}
	if _, ok := parsePodIDSource(source); !ok {
		return fmt.Errorf("invalid %s %q: expected k8s-pod or k8s-pod:<scope>", option, source)
	}
	return nil
}

func podDaemonID(daemonType string) (id string) {
	source, option := podIDSource()
	if source == "" {
		return ""
	}
	scope, ok := parsePodIDSource(source)
	debug.Assert(ok, source) // see validatePodIDSource
	pod, ns := os.Getenv(env.AisK8sPod), os.Getenv(env.AisK8sNamespace)
	if pod == "" || ns == "" {
		cos.ExitLogf("%s requires %s and %s", option, env.AisK8sPod, env.AisK8sNamespace)
	}

	id = derivePodID(daemonType, ns, pod, scope)
	name := meta.Pname(id)
	if daemonType == apc.Target {
		name = meta.Tname(id)
	}
	nlog.Infof("derived %s from %s=%q (pod %s/%s)", name, option, source, ns, pod)
	return id
}

// parse "k8s-pod" or "k8s-pod:<scope>"
func parsePodIDSource(source string) (scope string, ok bool) {
	mode, scope, scoped := strings.Cut(source, ":")
	return scope, mode == "k8s-pod" && (!scoped || scope != "")
}

// keep the encoding stable across restarts and upgrades
// (same length and alphabet as cos.GenDaemonID)
func derivePodID(daemonType, ns, pod, scope string) string {
	sum := sha256.Sum256([]byte("ais-k8s-pod-v1\x00" + daemonType + "\x00" + ns + "\x00" + pod + "\x00" + scope))
	return cos.HashDaemonID(binary.BigEndian.Uint64(sum[:cos.SizeofI64]))
}

func envDaemonID(daemonType string) (daemonID string) {
	if daemon.cli.daemonID != "" {
		nlog.Warningf("%s[%q] ID from command-line", daemonType, daemon.cli.daemonID)
		return daemon.cli.daemonID
	}
	if daemonID = os.Getenv(daemonIDEnv); daemonID != "" {
		nlog.Warningf("%s[%q] ID from env", daemonType, daemonID)
	}
	return
}

func genDaemonID(daemonType string, config *cmn.Config) string {
	if !config.TestingEnv() {
		return cos.GenDaemonID()
	}
	switch daemonType {
	case apc.Target:
		return cos.GenTestingDaemonID(fmt.Sprintf("t%d", config.HostNet.Port))
	case apc.Proxy:
		return cos.GenTestingDaemonID(fmt.Sprintf("p%d", config.HostNet.Port))
	}
	cos.AssertMsg(false, daemonType)
	return ""
}
