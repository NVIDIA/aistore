// Package aisloader
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */

// `aisloader` is a benchmarking tool to measure storage performance. It's a load
// generator that can be used to benchmark and stress-test AIStore
// or any S3-compatible backend.
//
// In fact, aisloader can list, write, and read S3(*) buckets _directly_, which
// makes it quite useful, convenient, and easy to use benchmark tool to compare
// storage performance with AIStore in front of S3 vs _without_.
//
// (*) aisloader can be further easily extended to work directly with any
// Cloud storage including, but not limited to, AIS-supported GCP, OCI, and Azure.
//
// In addition, `aisloader` generates synthetic workloads that mimic training and
// inference workloads - the capability that allows to run benchmarks in isolation
// avoiding compute-side bottlenecks and the associated complexity (to analyze those).
//
// For usage, run: `aisloader`, or `aisloader usage`, or `aisloader --help`,
// or see examples.go in this package.

package aisloader

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/authn"
	"github.com/NVIDIA/aistore/bench/tools/aisloader/namegetter"
	"github.com/NVIDIA/aistore/bench/tools/aisloader/stats"
	"github.com/NVIDIA/aistore/bench/tools/aisloader/stats/statsd"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/atomic"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/ext/etl"
	"github.com/NVIDIA/aistore/hk"
	"github.com/NVIDIA/aistore/memsys"
	"github.com/NVIDIA/aistore/tools/readers"
	"github.com/NVIDIA/aistore/xact"

	onexxh "github.com/OneOfOne/xxhash"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	myName           = "loader"
	randomObjNameLen = 32

	wo2FreeSize  = 4096
	wo2FreeDelay = 3*time.Second + time.Millisecond

	ua = "aisloader"

	defaultClusterIP   = "localhost"
	defaultClusterIPv4 = "127.0.0.1"

	randomReadOff = "random" // -readoff=random

	cachedText = "--cached option (to list \"cached\" objects only) "
)

type (
	// sts records accumulated puts/gets information.
	sts struct {
		statsd       stats.Metrics
		put          stats.HTTPReq
		get          stats.HTTPReq
		getBatch     stats.HTTPReq
		putMPU       stats.HTTPReq // multipart upload operations
		getMpdStream stats.HTTPReq // multipart download stream operations
	}

	jsonStats struct {
		Start      time.Time     `json:"start_time"`   // time current stats started
		Cnt        int64         `json:"count,string"` // total # of requests
		Bytes      int64         `json:"bytes,string"` // total bytes by all requests
		Errs       int64         `json:"errors"`       // number of failed requests
		Latency    int64         `json:"latency"`      // Average request latency in nanoseconds
		Duration   time.Duration `json:"duration"`
		MinLatency int64         `json:"min_latency"`
		MaxLatency int64         `json:"max_latency"`
		Throughput int64         `json:"throughput,string"`
	}
)

var (
	runParams        *params
	rnd              *rand.Rand
	readOffRnd       *rand.Rand // -readoff=random
	intervalStats    sts
	accumulatedStats sts
	objnameGetter    namegetter.Basic
	objSizes         map[string]int64
	putNames         []string // successful PUTs to delete upon cleanup (nil when not tracking)
	statsPrintHeader = "%-10s%-6s%-22s\t%-22s\t%-36s\t%-22s\t%-10s\n"
	statsdC          *statsd.Client

	// ===========================================================
	// NOTE: the following non-atomic counters are updated/read exclusively
	// by the single-threaded producer (main) loop. Do NOT access from
	// worker goroutines - or switch to atomics or refactor accordingly.
	// ===========================================================
	getPending       int64  // main-loop only
	putPending       int64  // main-loop only
	totalWOs         uint64 // main-loop only (used for deterministic hashing)
	getBatchPending  int64  // main-loop only
	mpdStreamPending int64  // main-loop only
	epochReadsPosted int64  // main-loop only: object reads posted toward `-epochs`

	traceHTTPSig atomic.Bool

	flagUsage   bool
	flagVersion bool
	flagQuiet   bool

	etlInitSpec *etl.ETLSpecMsg
	etlName     string

	useRandomObjName bool
	objNameCnt       atomic.Uint64

	suffixIDMaskLen uint
	suffixID        uint64

	gmm      *memsys.MMSA
	stopping atomic.Bool

	ip          string
	port        string
	envEndpoint string

	s3svc *s3.Client // s3 client - see s3ListObjects

	s3Endpoint     string
	s3Profile      string
	s3UsePathStyle bool

	loggedUserToken string
)

var (
	workCh  chan *workOrder
	resCh   chan *workOrder
	wo2Free []*workOrder
)

var _version, _buildtime string

// main function
func Start(version, buildtime string) (err error) {
	_version, _buildtime = version, buildtime

	// global and parsed/validated
	runParams = &params{}

	// discard flags of imported packages
	// define and add aisloader's own flags
	// parse flags
	f := flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	addCmdLine(f, runParams)
	parseCmdLine(f)
	if err = loadConfig(f, runParams.configPath); err != nil {
		return err
	}

	// capture supplied values before initialization assigns defaults and normalizes flags
	repeatFlags := runParams.repeatableNameFlags()
	var custom string
	// TODO: refactor dry-run so that all actions it needs to take exist in one location
	if runParams.dryRun {
		custom = customSettings(f)
	}

	// validate and finish initialization
	if err = initParams(runParams); err != nil {
		return err
	}

	// print arguments unless quiet
	if !flagQuiet && !runParams.getLoaderID && !runParams.dryRun {
		printArguments(f)
	}

	// TODO: Make -getloaderid and -dry-run mutually exclusive.
	if runParams.getLoaderID {
		fmt.Printf("0x%x\n", suffixID)
		if useRandomObjName {
			fmt.Fprintf(os.Stderr, "Warning: loaderID 0x%x used only for StatsD, not for object names!\n", suffixID)
		}
		return nil
	}

	// usage is currently limited to selecting a random proxy (gateway)
	// to access AIStore (done for every I/O request)
	if runParams.randomProxy {
		runParams.smap, err = api.GetClusterMap(runParams.bp)
		if err != nil {
			return fmt.Errorf("failed to get cluster map: %v", err)
		}
	}
	loggedUserToken, err = authn.LoadToken(runParams.tokenFile)
	if err != nil && runParams.tokenFile != "" {
		return err
	}
	runParams.bp.Token = loggedUserToken
	runParams.bp.UA = ua

	if runParams.listOut != "" {
		if err := runParams.checkListOut(); err != nil {
			return err
		}
		names, _, _, err := listObjects()
		if err != nil {
			return err
		}
		return runParams.writeObjList(names)
	}

	if runParams.duration.Val == 0 {
		runParams.duration.Val = time.Duration(math.MaxInt64)
	}

	if runParams.readerType == readers.File && runParams.putPct > 0 {
		if err := cos.CreateDir(runParams.tmpDir + "/" + myName); err != nil {
			return fmt.Errorf("failed to create local test directory %q, err = %s", runParams.tmpDir, err.Error())
		}
	}

	// check stats destination before creating benchmark bucket
	if runParams.statsOutputObj != "" {
		if err := runParams.checkStatsOutputObj(); err != nil {
			return err
		}
	}

	output, err := runParams.openStatsOutput()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, output.closeAndRemoveTemp()) }()
	statsWriter := output.writer

	var created bool
	if err := setupBucket(runParams, &created); err != nil {
		return err
	}
	if !created {
		if runParams.putPct > 0 && runParams.subDir == "" {
			fmt.Fprintln(os.Stderr, "Warning: use '-subdir' with an unused prefix to keep this run's PUTs separate from existing objects.")
		}
		if len(repeatFlags) > 0 {
			fmt.Fprintf(os.Stderr, "Warning: PUT object names can repeat across runs with %s and overwrite existing objects.\n", strings.Join(repeatFlags, ", "))
			if runParams.cleanUp.Val {
				fmt.Fprintf(os.Stderr, "Cleanup deletes any objects those PUTs overwrite in %s.\n", runParams.bck.Cname(""))
			}
		}
		// a bucket created by this run is destroyed as a whole - no need to track names
		if runParams.cleanUp.Val {
			putNames = []string{}
		}
	}

	if isDirectS3() {
		if err := initS3Svc(); err != nil {
			return err
		}
	} else {
		if s3UsePathStyle {
			return errors.New("cannot use '-s3-use-path-style' without '-s3endpoint'")
		}
	}

	if runParams.dryRun {
		rt := dryRunRuntime{Proxy: runParams.proxyURL, DurationSet: runParams.duration.IsSet}
		if runParams.bck.Provider == apc.AIS {
			rt.BckExists = apc.Ptr(!created)
		}
		if runParams.putPct > 0 {
			// other namegetters require listing, which is skipped in dry-run
			rt.NameGetter = apc.Ptr(randomGetterLabel)
		}
		if runParams.statsOutputObjName != "" {
			rt.StatsBucket = runParams.statsBck.Cname("")
			rt.StatsObjectName = runParams.statsOutputObjName
		}
		return printDryRun(f, runParams, rt, custom)
	}

	// list objects, or maybe not
	switch {
	case created:
		objnameGetter = &namegetter.Random{}
		objnameGetter.Init([]string{}, rnd)

		// note that "'-skiplist' option is ignored when '-filelist' or '-filelist-obj' is specified"
	case !runParams.skipList:
		names, sizes, fcnt, err := listObjects()
		if err != nil {
			return err
		}
		numListed := len(names)
		if runParams.splitReads {
			names, fcnt = loaderShare(names, runParams.loaderIdx, runParams.loaderCnt)
		}

		// validate the names to GET
		var (
			l               = len(names)
			ng, isPermBased = newNameGetter(names)
		)
		if isPermBased && l < 2 {
			msg := fmt.Sprintf("need at least 2 objects to GET from, got %d", l)
			if runParams.splitReads {
				msg += fmt.Sprintf(" (loader %d of %d's '-split-reads' share of %d names)", runParams.loaderIdx, runParams.loaderCnt, numListed)
			}
			return errors.New(msg)
		}
		if runParams.getBatchSize > l {
			return fmt.Errorf("batch size (%d) exceeds dataset size (%d)", runParams.getBatchSize, l)
		}
		runParams.epochReadLimit = int64(runParams.numEpochs) * int64(l)

		// initialize global name-getter and announce
		objnameGetter = ng
		objnameGetter.Init(names, rnd)
		objSizes = sizes
		switch fcnt {
		case 0:
			fmt.Printf("Found %s existing object%s\n\n", cos.FormatBigInt(l), cos.Plural(l))
		case l:
			fmt.Printf("Found %s archived file%s\n\n", cos.FormatBigInt(l), cos.Plural(l))
		default:
			plainCnt := l - fcnt
			archPct := (fcnt * 100) / l
			fmt.Printf("Found %s plain object%s and %s archived file%s (%d%% archived)\n\n",
				cos.FormatBigInt(plainCnt), cos.Plural(plainCnt),
				cos.FormatBigInt(fcnt), cos.Plural(fcnt),
				archPct)
		}

	default:
		objnameGetter = &namegetter.Random{}
		objnameGetter.Init([]string{}, rnd)
	}

	printRunParams(runParams)

	if runParams.cleanUp.Val {
		if created {
			fmt.Printf("Cleanup is enabled: bucket %s created by this run will be destroyed upon termination.\n", runParams.bck.String())
		} else {
			fmt.Printf("Cleanup is enabled: only objects PUT by this run will be deleted from %s upon termination.\n", runParams.bck.String())
		}
		time.Sleep(time.Second)
	}

	host, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("failed to get host name: %s", err.Error())
	}
	prefixC := fmt.Sprintf("aisloader.%s-%x", host, suffixID)
	statsdC, err = statsd.New(runParams.statsdIP, runParams.statsdPort, prefixC, runParams.statsdProbe)
	if err != nil {
		fmt.Printf("%s", "Failed to connect to StatsD server")
		time.Sleep(time.Second)
	}
	defer statsdC.Close()

	// init housekeeper and memsys;
	// empty config to use memsys constants;
	// alternatively: "memsys": { "min_free": "2gb", ... }
	hk.Init(true /*run*/)
	go hk.HK.Run()
	hk.WaitStarted()

	config := &cmn.Config{}
	// materialize default-omittable sections: a bare cmn.Config{} never goes through GCO
	if err := config.ClusterConfig.HydrateOmittables(); err != nil {
		return err
	}
	config.Log.Level = "3"
	// memsys.Init(prefixC, prefixC, config) // TODO: revisit
	gmm = memsys.PageMM()
	gmm.RegWithHK()

	if etlInitSpec != nil {
		fmt.Println(now(), "Starting ETL...")
		_, err = api.ETLInit(runParams.bp, etlInitSpec)
		if err != nil {
			return fmt.Errorf("failed to initialize ETL: %v", err)
		}
		etlName = etlInitSpec.Name()
		fmt.Println(now(), etlName, "started")

		defer func() {
			fmt.Println(now(), "Deleting ETL", etlName)
			if err := api.ETLDelete(runParams.bp, etlName); err != nil {
				fmt.Printf("%s Failed to delete ETL %s: %v\n", now(), etlName, err)
				return
			}
			fmt.Println(now(), etlName, "deleted")
		}()
	}

	workCh = make(chan *workOrder, runParams.numWorkers)
	resCh = make(chan *workOrder, runParams.numWorkers)
	wg := &sync.WaitGroup{}
	for range runParams.numWorkers {
		wg.Add(1)
		go worker(workCh, resCh, wg)
	}
	if runParams.putPct != 0 {
		wo2Free = make([]*workOrder, 0, wo2FreeSize)
	}

	timer := time.NewTimer(runParams.duration.Val)

	var statsTicker *time.Ticker
	if runParams.statsShowInterval == 0 {
		statsTicker = time.NewTicker(math.MaxInt64)
	} else {
		statsTicker = time.NewTicker(time.Second * time.Duration(runParams.statsShowInterval))
	}

	tsStart := time.Now()
	intervalStats = newStats(tsStart)
	accumulatedStats = newStats(tsStart)

	osSigChan := make(chan os.Signal, 2)
	if runParams.stoppable {
		signal.Notify(osSigChan, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	} else {
		signal.Notify(osSigChan, syscall.SIGHUP)
	}

	preWriteStats(statsWriter, runParams.jsonFormat)
	if err := statsWriter.Flush(); err != nil {
		goto Done
	}

	// Get the workers started
	for range runParams.numWorkers {
		if runParams.numEpochs > 0 && epochLimitReached() {
			break
		}
		if err = postNewWorkOrder(); err != nil {
			goto Done
		}
	}

MainLoop:
	for runParams.putSizeUpperBound == 0 || accumulatedStats.put.TotalBytes() < runParams.putSizeUpperBound {
		if runParams.numEpochs > 0 && epochLimitReached() {
			break
		}

		// Prioritize showing stats otherwise we will dropping the stats intervals.
		select {
		case <-statsTicker.C:
			showIntervalStats(statsWriter)
			if err := statsWriter.Flush(); err != nil {
				break MainLoop
			}
		default:
		}

		select {
		case <-timer.C:
			break MainLoop
		case wo := <-resCh:
			completeWorkOrder(wo, false)
			freeWO(wo)
			if runParams.statsShowInterval == 0 && runParams.putSizeUpperBound != 0 {
				accumulatedStats.aggregate(&intervalStats)
				intervalStats = newStats(time.Now())
			}
			if err := postNewWorkOrder(); err != nil {
				fmt.Fprintln(os.Stderr, err.Error())
				break MainLoop
			}
		case <-statsTicker.C:
			showIntervalStats(statsWriter)
			if err := statsWriter.Flush(); err != nil {
				break MainLoop
			}
		case sig := <-osSigChan:
			switch sig {
			case syscall.SIGHUP:
				msg := "Detailed latency info is "
				if traceHTTPSig.Toggle() {
					msg += "disabled"
				} else {
					msg += "enabled"
				}
				fmt.Println(msg)
			default:
				if runParams.stoppable {
					break MainLoop
				}
			}
		}
	}

Done:
	timer.Stop()
	statsTicker.Stop()
	close(workCh)
	wg.Wait() // wait until all workers complete their work

	// Process left over work orders
	close(resCh)
	for wo := range resCh {
		completeWorkOrder(wo, true)
	}

	finalizeStats(statsWriter)
	if errFlush := statsWriter.Flush(); errFlush != nil {
		fmt.Fprintln(os.Stderr, "\nFinal statistics (failed to write statistics output):")
		writeFinalStats(os.Stderr, runParams.jsonFormat, &accumulatedStats)
		fmt.Fprintln(os.Stderr)
		err = errors.Join(err, output.closeAndRetain(errFlush))
	} else {
		err = errors.Join(err, output.closeAndUpload(runParams.bp))
	}

	if runParams.cleanUp.Val {
		cleanup(created)
	}

	fmt.Printf("\nActual run duration: %v\n", time.Since(tsStart))

	return err
}

func epochLimitReached() bool {
	return epochReadsPosted >= runParams.epochReadLimit
}

func showIntervalStats(to io.Writer) {
	accumulatedStats.aggregate(&intervalStats)
	writeStats(to, runParams.jsonFormat, false /* final */, &intervalStats, &accumulatedStats)
	sendStatsdStats(&intervalStats)
	intervalStats = newStats(time.Now())
}

func isDirectS3() bool {
	debug.AssertFunc(flag.Parsed)
	return s3Endpoint != ""
}

func loaderMaskFromTotalLoaders(totalLoaders uint64) uint {
	// take first bigger power of 2, then take first bigger or equal number
	// divisible by 4. This makes loaderID more visible in hex object name
	return ceilAlign(fastLog2Ceil(totalLoaders), 4)
}

func printArguments(set *flag.FlagSet) {
	w := tabwriter.NewWriter(os.Stdout, 0, 8, 1, '\t', 0)

	fmt.Fprint(w, "==== COMMAND LINE ARGUMENTS ====\n")
	fmt.Fprint(w, "=========== DEFAULTS ===========\n")
	set.VisitAll(func(f *flag.Flag) {
		if f.Value.String() == f.DefValue {
			_, _ = fmt.Fprintf(w, "%s:\t%s\n", f.Name, f.Value.String())
		}
	})
	fmt.Fprint(w, "============ CUSTOM ============\n")
	set.VisitAll(func(f *flag.Flag) {
		if f.Value.String() != f.DefValue {
			_, _ = fmt.Fprintf(w, "%s:\t%s\n", f.Name, f.Value.String())
		}
	})
	fmt.Fprintf(w, "HTTP trace:\t%v\n", runParams.traceHTTP)
	fmt.Fprint(w, "=================================\n\n")
	w.Flush()
}

// newStats returns a new stats object with given time as the starting point
func newStats(t time.Time) sts {
	return sts{
		put:          stats.NewHTTPReq(t),
		get:          stats.NewHTTPReq(t),
		putMPU:       stats.NewHTTPReq(t),
		getBatch:     stats.NewHTTPReq(t),
		getMpdStream: stats.NewHTTPReq(t),
		// StatsD is deprecated
		statsd: stats.NewStatsdMetrics(t),
	}
}

// aggregate adds another sts to self
func (s *sts) aggregate(other *sts) {
	s.get.Aggregate(other.get)
	s.put.Aggregate(other.put)
	s.putMPU.Aggregate(other.putMPU)
	s.getBatch.Aggregate(other.getBatch)
	s.getMpdStream.Aggregate(other.getMpdStream)
}

func setupBucket(runParams *params, created *bool) error {
	var err error
	runParams.bck, err = parseBucket(runParams.bck)
	if err != nil {
		return err
	}

	if isDirectS3() {
		if apc.ToScheme(runParams.bck.Provider) != apc.S3Scheme {
			return fmt.Errorf("option --s3endpoint requires s3 bucket (have %s)", runParams.bck.String())
		}
		if runParams.cached {
			return errors.New(cachedText + "cannot be used together with --s3endpoint (direct S3 access)")
		}
	}
	if runParams.putPct == 100 && runParams.cached {
		return errors.New(cachedText + "is incompatible with 100% PUT workload")
	}
	if runParams.bck.Provider != apc.AIS {
		// TODO: check a named cloud bucket exists during dry-run
		return nil
	}
	if err := runParams.validateListFlags(runParams.bck); err != nil {
		return err
	}

	//
	// ais:// or ais://@remais
	//
	var exists bool
	if runParams.bck.Name != "" {
		_, err = api.HeadBucket(runParams.bp, runParams.bck, true /*dontAddRemote*/)
		if err != nil && !cmn.IsErrHTTPNotFound(err) {
			if herr := cmn.AsErrHTTP(err); herr != nil {
				return herr
			}
			return fmt.Errorf("%v (bucket %s)", err, runParams.bck.String())
		}
		exists = err == nil
	}
	if !exists && runParams.putPct < 100 {
		return errors.New("new bucket, expecting 100% PUT")
	}
	*created = !exists
	if runParams.dryRun {
		// TODO: validate '-bprops' against returned properties during dry-run
		return nil
	}

	if !exists {
		if runParams.bck.Name == "" {
			runParams.bck.Name = cos.CryptoRandS(8)
		}
		if err := api.CreateBucket(runParams.bp, runParams.bck, nil); err != nil {
			return fmt.Errorf("failed to create %s: %v", runParams.bck.String(), err)
		}
	}

	if runParams.bPropsStr == "" {
		return nil
	}
	propsToUpdate := cmn.BpropsToSet{}
	// update bucket props if bPropsStr is set
	oldProps, err := api.HeadBucket(runParams.bp, runParams.bck, true /* don't add */)
	if err != nil {
		return fmt.Errorf("failed to read bucket %s properties: %v", runParams.bck.String(), err)
	}
	requested := bpropsToSet(&runParams.bProps)
	change := false
	if runParams.bProps.EC.Enabled != oldProps.EC.Enabled {
		propsToUpdate.EC = requested.EC
		change = true
	}
	if runParams.bProps.Mirror.Enabled != oldProps.Mirror.Enabled {
		propsToUpdate.Mirror = requested.Mirror
		change = true
	}
	if change {
		if _, err = api.SetBucketProps(runParams.bp, runParams.bck, &propsToUpdate); err != nil {
			return fmt.Errorf("failed to enable EC for the bucket %s properties: %v", runParams.bck.String(), err)
		}
	}
	return nil
}

func parseBucket(bck cmn.Bck) (cmn.Bck, error) {
	if !strings.Contains(bck.Name, apc.BckProviderSeparator) {
		return bck, nil
	}
	parsed, objName, err := cmn.ParseBckObjectURI(bck.Name, cmn.ParseURIOpts{})
	if err != nil {
		return bck, err
	}
	if objName != "" {
		return bck, fmt.Errorf("expecting bucket name or a bucket URI with no object name in it: %s => [%v, %s]",
			bck.String(), parsed.String(), objName)
	}
	if bck.Provider != apc.AIS /*cmdline default*/ && bck.Provider != parsed.Provider {
		return bck, fmt.Errorf("redundant and different bucket provider: %q vs %q in %s",
			bck.Provider, parsed.Provider, parsed.String())
	}
	return parsed, nil
}

func getIDFromString(val string, hashLen uint) uint64 {
	hash := onexxh.Checksum64S(cos.UnsafeB(val), cos.MLCG32)
	// keep just the loaderIDHashLen bytes
	hash <<= 64 - hashLen
	hash >>= 64 - hashLen
	return hash
}

func sendStatsdStats(s *sts) {
	s.statsd.SendAll(statsdC)
}

func cleanup(bucketCreatedByRun bool) {
	stopping.Store(true)
	time.Sleep(time.Second)
	fmt.Println(now() + " Cleaning up...")
	if bucketCreatedByRun {
		api.DestroyBucket(runParams.bp, runParams.bck)
	} else if len(putNames) > 0 {
		// existing bucket: delete only the objects PUT by this run
		var (
			w       = runParams.numWorkers
			objs    = putNames
			objsLen = len(objs)
			n       = objsLen / w
			wg      = &sync.WaitGroup{}
		)
		for i := range w {
			wg.Add(1)
			go cleanupObjs(objs[i*n:(i+1)*n], wg)
		}
		if objsLen%w != 0 {
			wg.Add(1)
			go cleanupObjs(objs[n*w:], wg)
		}
		wg.Wait()
	}
	fmt.Println(now() + " Done")
}

func cleanupObjs(objs []string, wg *sync.WaitGroup) {
	defer wg.Done()

	t := len(objs)
	if t == 0 {
		return
	}

	b := min(t, runParams.evictBatchSize)
	n := t / b
	for i := range n {
		evdMsg := &apc.EvdMsg{ListRange: apc.ListRange{ObjNames: objs[i*b : (i+1)*b]}}
		xid, err := api.DeleteMultiObj(runParams.bp, runParams.bck, evdMsg)
		if err != nil {
			fmt.Fprintln(os.Stderr, "delete multi-obj err:", err)
		}
		args := xact.ArgsMsg{ID: xid, Kind: apc.ActDeleteObjects}
		if _, err = api.WaitForXactionIC(runParams.bp, &args); err != nil {
			fmt.Fprintln(os.Stderr, "wait for xaction err:", err)
		}
	}

	if t%b != 0 {
		evdMsg := &apc.EvdMsg{ListRange: apc.ListRange{ObjNames: objs[n*b:]}}
		xid, err := api.DeleteMultiObj(runParams.bp, runParams.bck, evdMsg)
		if err != nil {
			fmt.Fprintln(os.Stderr, "delete err:", err)
		}
		args := xact.ArgsMsg{ID: xid, Kind: apc.ActDeleteObjects}
		if _, err = api.WaitForXactionIC(runParams.bp, &args); err != nil {
			fmt.Fprintln(os.Stderr, "wait for xaction err:", err)
		}
	}

	if runParams.readerType == readers.File && runParams.putPct > 0 {
		for _, obj := range objs {
			if err := os.Remove(runParams.tmpDir + "/" + obj); err != nil {
				fmt.Println("delete local file err:", err)
			}
		}
	}
}

func objNamesFromList(r io.Reader) (names []string, err error) {
	names = make([]string, 0, 1024)
	scanner := bufio.NewScanner(r)
	regex := regexp.MustCompile(`\s`)
	for scanner.Scan() {
		n := strings.TrimSpace(scanner.Text())
		if n == "" || strings.Contains(n, " ") || regex.MatchString(n) {
			continue
		}
		names = append(names, n)
	}
	return names, scanner.Err()
}

func listObjects() (names []string, sizes map[string]int64, fcnt int, err error) {
	switch {
	case runParams.fileList != "":
		names, err = objNamesFromFile(runParams.fileList)
	case runParams.fileListObj != "":
		names, err = objNamesFromObj(runParams)
	case isDirectS3():
		names, err = s3ListObjects()
	default:
		names, sizes, fcnt, err = listObjectData(runParams)
	}
	return names, sizes, fcnt, err
}

func loaderShare(names []string, loaderID, loaderCnt uint64) ([]string, int) {
	var (
		share = make([]string, 0, len(names)/int(loaderCnt)+1)
		fcnt  int
	)
	for _, name := range names {
		// hash the shard name, so that all files in a shard (with '-arch.list') go to the same loader
		shard, archpath := decodeArchName(name)
		if onexxh.Checksum64S(cos.UnsafeB(shard), cos.MLCG32)%loaderCnt != loaderID {
			continue
		}
		share = append(share, name)
		// count files inside shards in this share only, so Start() reports this loader's counts
		if archpath != "" {
			fcnt++
		}
	}
	return share, fcnt
}

func objNamesFromFile(path string) ([]string, error) {
	fh, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("failed to open '-filelist=%s': %w", path, err)
	}
	defer cos.Close(fh)
	names, err := objNamesFromList(fh)
	if err != nil {
		return nil, fmt.Errorf("failed to read '-filelist=%s': %w", path, err)
	}
	return names, nil
}

func objNamesFromObj(p *params) ([]string, error) {
	uri := p.fileListObj
	r, _, err := api.GetObjectReader(p.bp, p.fileListBck, p.fileListObjName, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to get '-filelist-obj=%s': %w", uri, err)
	}
	defer cos.Close(r)
	names, err := objNamesFromList(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read '-filelist-obj=%s': %w", uri, err)
	}
	return names, nil
}

func newNameGetter(names []string) (ng namegetter.Basic, isPermBased bool) {
	var (
		addsNames = runParams.putPct > 0 // new PUTs add names at runtime ('-pctupdate' only overwrites existing ones)
		threshold = runParams.permShuffleMax
		n         = len(names)
	)
	switch {
	case addsNames:
		ng = &namegetter.Random{}
	case n > int(threshold) && n > namegetter.AffineMinN:
		// O(1) memory, strict per-epoch
		ng = &namegetter.PermAffinePrime{}
		isPermBased = true
	default:
		// Fisher-Yates shuffle: https://en.wikipedia.org/wiki/Fisher%E2%80%93Yates_shuffle
		ng = &namegetter.PermShuffle{}
		isPermBased = true
	}
	return
}

// returns smallest number divisible by `align` that is greater or equal `val`
func ceilAlign(val, align uint) uint {
	mod := val % align
	if mod != 0 {
		val += align - mod
	}
	return val
}
