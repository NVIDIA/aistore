// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2021-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/cmn/mono"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/sys"
	"github.com/NVIDIA/aistore/xact"

	"github.com/urfave/cli"
)

type bsummCtx struct {
	c       *cli.Context
	units   string
	xid     string
	qbck    cmn.QueryBcks
	msg     apc.BsummCtrlMsg
	args    api.BsummArgs
	started int64
	l       int
	n       int
	res     cmn.AllBsummResults
}

const scrubUsage = "Validate in-cluster content for inconsistencies and data placement issues.\n" +
	indent1 + "The scrub operation checks for:\n" +
	indent1 + "\t- misplaced objects;\n" +
	indent1 + "\t- insufficient number of replicas or EC slices;\n" +
	indent1 + "\t- zero-size or otherwise invalid objects;\n" +
	indent1 + "\t- stale or orphaned metadata.\n" +
	indent1 + "\n" +
	indent1 + "Typical use cases:\n" +
	indent1 + "\t- verifying cluster health after failures or maintenance;\n" +
	indent1 + "\t- validating data placement after mountpath or disk operations;\n" +
	indent1 + "\t- diagnosing unexpected object access errors.\n" +
	indent1 + "\n" +
	indent1 + "Examples:\n" +
	indent1 + "\t- 'ais storage validate'\t- validate all in-cluster buckets;\n" +
	indent1 + "\t- 'ais scrub'\t- same as above;\n" +
	indent1 + "\t- 'ais scrub ais://bucket'\t- validate a specific AIS bucket;\n" +
	indent1 + "\t- 'ais scrub gs://abc/images/'\t- validate part of the GCP bucket under \"images/\";\n" +
	indent1 + "\t- 'ais scrub gs://abc --prefix images/'\t- same as above using an explicit prefix."

// {verb}-mountpath usage:
const (
	mpathDisableUsage = "Disable mountpath (deactivate but keep in target's volume for future re-enable).\n" +
		indent1 + "\n" +
		indent1 + "Disabling a mountpath temporarily removes it from active use while preserving its\n" +
		indent1 + "registration in the target's volume configuration. By default, data is resilvered\n" +
		indent1 + "(relocated) to remaining mountpaths to maintain redundancy.\n" +
		indent1 + "\n" +
		indent1 + "Use cases:\n" +
		indent1 + "\t- temporary disk maintenance or diagnostics;\n" +
		indent1 + "\t- isolating a failing disk before replacement;\n" +
		indent1 + "\t- testing cluster behavior with reduced capacity.\n" +
		indent1 + "\n" +
		indent1 + "Examples:\n" +
		indent1 + "\t- 'ais storage mountpath disable t[abc]=/mnt/disk1'\t- disable and resilver;\n" +
		indent1 + "\t- 'ais storage mountpath disable t[abc]=/mnt/disk1 --no-resilver'\t- disable without resilvering (caution: data may be at risk);\n" +
		indent1 + "\t- 'ais storage mountpath disable t[abc]=/mnt/disk1 t[abc]=/mnt/disk2'\t- disable multiple.\n" +
		indent1 + "\n" +
		indent1 + "To reactivate, use 'ais storage mountpath enable'.\n" +
		indent1 + "For permanent removal, use 'ais storage mountpath detach' instead.\n" +
		nvUsageRef

	mpathDetachUsage = "Detach mountpath from a target (disable and remove from target's volume).\n" +
		indent1 + "\n" +
		indent1 + "Detaching permanently removes the mountpath from the target's configuration.\n" +
		indent1 + "By default, data is resilvered to remaining mountpaths before removal.\n" +
		indent1 + "\n" +
		indent1 + "Use cases:\n" +
		indent1 + "\t- permanent disk removal or replacement;\n" +
		indent1 + "\t- decommissioning storage capacity;\n" +
		indent1 + "\t- hardware upgrade (remove old, attach new).\n" +
		indent1 + "\n" +
		indent1 + "Examples:\n" +
		indent1 + "\t- 'ais storage mountpath detach t[abc]=/mnt/disk1'\t- detach and resilver;\n" +
		indent1 + "\t- 'ais storage mountpath detach t[abc]=/mnt/disk1 --no-resilver'\t- detach without resilvering (caution: data loss if not replicated);\n" +
		indent1 + "\t- 'ais storage mountpath detach t[abc]=/mnt/disk1 t[abc]=/mnt/disk2'\t- detach multiple.\n" +
		indent1 + "\n" +
		indent1 + "Unlike 'disable', detached mountpaths must be re-attached (not re-enabled).\n" +
		indent1 + "To add back, use 'ais storage mountpath attach'.\n" +
		nvUsageRef

	mpathEnableUsage = "Re-enable a previously disabled mountpath.\n" +
		indent1 + "\n" +
		indent1 + "Enabling reactivates a disabled mountpath and triggers resilvering to restore\n" +
		indent1 + "proper data placement and redundancy.\n" +
		indent1 + "\n" +
		indent1 + "Examples:\n" +
		indent1 + "\t- 'ais storage mountpath enable t[abc]=/mnt/disk1'\t- enable and resilver;\n" +
		indent1 + "\t- 'ais storage mountpath enable t[abc]=/mnt/disk1 t[abc]=/mnt/disk2'\t- enable multiple.\n" +
		indent1 + "\n" +
		indent1 + "Note: only works for mountpaths that were previously disabled.\n" +
		indent1 + "For newly attached disks, use 'ais storage mountpath attach'.\n" +
		nvUsageRef

	mpathAttachUsage = "Attach a new mountpath to a target node.\n" +
		indent1 + "\n" +
		indent1 + "Attaching adds a new disk (mountpath) to the target's storage pool and triggers\n" +
		indent1 + "resilvering to populate it with data according to bucket configurations.\n" +
		indent1 + "\n" +
		indent1 + "Use cases:\n" +
		indent1 + "\t- expanding storage capacity;\n" +
		indent1 + "\t- replacing a detached disk;\n" +
		indent1 + "\t- adding disks to a new target.\n" +
		indent1 + "\n" +
		indent1 + "Examples:\n" +
		indent1 + "\t- 'ais storage mountpath attach t[abc]=/mnt/disk1'\t- attach and resilver;\n" +
		indent1 + "\t- 'ais storage mountpath attach t[abc]=/mnt/disk1 --label ssd'\t- attach with label;\n" +
		indent1 + "\t- 'ais storage mountpath attach t[abc]=/mnt/disk1 t[abc]=/mnt/disk2'\t- attach multiple.\n" +
		indent1 + "\n" +
		indent1 + "The mountpath must be a valid mounted filesystem accessible by the target.\n" +
		nvUsageRef
)

var (
	mpathCmdsFlags = map[string][]cli.Flag{
		cmdMpathAttach: {
			mountpathLabelFlag,
		},
		"default": {
			noResilverFlag,
		},
	}

	mpathCmd = cli.Command{
		Name:   cmdMountpath,
		Usage:  "Show and attach/detach target mountpaths",
		Action: showMpathHandler,
		Subcommands: []cli.Command{
			makeAlias(&showCmdMpath, &mkaliasOpts{newName: commandShow}),
			{
				Name:         cmdMpathAttach,
				Usage:        mpathAttachUsage,
				ArgsUsage:    nodeMountpathPairArgument,
				Flags:        sortFlags(mpathCmdsFlags[cmdMpathAttach]),
				Action:       mpathAttachHandler,
				BashComplete: suggestTargets,
			},
			{
				Name:         cmdMpathEnable,
				Usage:        mpathEnableUsage,
				ArgsUsage:    nodeMountpathPairArgument,
				Action:       mpathEnableHandler,
				BashComplete: suggestMpathEnable,
			},
			{
				Name:         cmdMpathDetach,
				Usage:        mpathDetachUsage,
				ArgsUsage:    nodeMountpathPairArgument,
				Flags:        sortFlags(mpathCmdsFlags["default"]),
				Action:       mpathDetachHandler,
				BashComplete: suggestMpathDetach,
			},
			{
				Name:         cmdMpathDisable,
				Usage:        mpathDisableUsage,
				ArgsUsage:    nodeMountpathPairArgument,
				Flags:        sortFlags(mpathCmdsFlags["default"]),
				Action:       mpathDisableHandler,
				BashComplete: suggestMpathActive,
			},
			//
			// advanced usage
			//
			{
				Name: cmdMpathRescanDisks,
				Usage: "Re-resolve (mountpath, filesystem) to its underlying disk(s) and revalidate the disks\n" +
					indent1 + "\t" + advancedUsageOnly,
				ArgsUsage:    nodeMountpathPairArgument,
				Flags:        sortFlags(mpathCmdsFlags["default"]),
				Action:       mpathRescanHandler,
				BashComplete: suggestMpathActive,
			},
			{
				Name:         cmdMpathFshc,
				Usage:        "Run filesystem health checker (FSHC) to test selected mountpath for read and write errors",
				ArgsUsage:    nodeMountpathPairArgument,
				Action:       mpathFshcHandler,
				BashComplete: suggestMpathActive,
			},
		},
	}
)

var (
	cleanupFlags = []cli.Flag{
		forceClnFlag,
		rmZeroSizeFlag,
		keepMisplacedFlag,
		waitFlag,
		waitJobXactFinishedFlag,
	}
	cleanupCmd = cli.Command{
		Name: cmdStgCleanup,
		Usage: "Remove:\n" +
			indent4 + "\t- deleted objects and buckets;\n" +
			indent4 + "\t- old/obsolete workfiles;\n" +
			indent4 + "\t- misplaced objects (see command line option below);\n" +
			indent4 + "\t- orphan chunks and partial chunk manifests;\n" +
			indent4 + "\t- optionally, remove zero-size objects as well.\n" +
			"\n" +
			indent1 + "\tBy default, any stored content with invalid or unrecognized FQN is treated as obsolete and is removed.\n" +
			indent1 + "\tTo preserve, use the cluster feature flag 'Keep-Unknown-FQN'.",
		ArgsUsage:    lsAnyCommandArgument,
		Flags:        sortFlags(cleanupFlags),
		Action:       cleanupStorageHandler,
		BashComplete: bucketCompletions(bcmplop{}),
	}
)

var (
	storageSummFlags = append(
		longRunFlags,
		bsummPrefixFlag,
		listCachedFlag,
		unitsFlag,
		verboseFlag,
		dontWaitFlag,
		noHeaderFlag,
		bsummPerTargetFlag,
		jsonFlag,
	)
	storageFlags = map[string][]cli.Flag{
		commandStorage: append(
			longRunFlags,
			jsonFlag,
		),
		cmdShowDisk: append(
			longRunFlags,
			noHeaderFlag,
			unitsFlag,
			regexColsFlag,
			diskSummaryFlag,
		),
		cmdMountpath: append(
			longRunFlags,
			jsonFlag,
		),
	}

	//
	// `show storage` sub-commands
	//
	showCmdDisk = cli.Command{
		Name:         cmdShowDisk,
		Usage:        "Show disk utilization and read/write statistics",
		ArgsUsage:    optionalTargetIDArgument,
		Flags:        sortFlags(storageFlags[cmdShowDisk]),
		Action:       showDisksHandler,
		BashComplete: suggestTargets,
	}
	showCmdStgSummary = cli.Command{
		Name: cmdSummary,
		Usage: "Show bucket object counts, sizes, and used capacity; optionally, break down by target.\n" +
			indent1 + "e.g.:\n" +
			indent1 + "\t- 'ais storage summary ais://bucket --per-target'\t- show content distribution across targets;\n" +
			indent1 + "\t- 'ais storage summary ais://bucket/prefix --per-target --json'\t- summarize a prefix as JSON;",
		ArgsUsage:    "[BUCKET[/PREFIX] | PROVIDER] [JOB_ID]",
		Flags:        sortFlags(storageSummFlags),
		Action:       summaryStorageHandler,
		BashComplete: bucketCompletions(bcmplop{}),
	}
	scrubCmd = cli.Command{
		Name:         cmdScrub,
		Usage:        scrubUsage,
		ArgsUsage:    lsAnyCommandArgument,
		Flags:        sortFlags(scrubFlags),
		Action:       scrubHandler,
		BashComplete: bucketCompletions(bcmplop{}),
	}
	showCmdMpath = cli.Command{
		Name:         cmdMountpath,
		Usage:        "Show target mountpaths",
		ArgsUsage:    optionalTargetIDArgument,
		Flags:        sortFlags(storageFlags[cmdMountpath]),
		Action:       showMpathHandler,
		BashComplete: suggestTargets,
	}

	storageCmd = cli.Command{
		Name:  commandStorage,
		Usage: "Monitor and manage clustered storage",
		Subcommands: []cli.Command{
			makeAlias(&showCmdStorage, &mkaliasOpts{newName: commandShow}),
			showCmdStgSummary,
			scrubCmd,
			mpathCmd,
			showCmdDisk,
			cleanupCmd,
			makeAlias(&jobStartResilver, &mkaliasOpts{
				replace: cos.StrKVs{
					"ais job start resilver": "ais storage resilver",
				},
			}),
		},
	}
)

func showStorageHandler(c *cli.Context) (err error) {
	return showDiskStats(c, "") // all targets, all disks
}

//
// cleanup space: remove deleted, misplaced
//

func cleanupStorageHandler(c *cli.Context) error {
	var bck cmn.Bck
	if c.NArg() != 0 {
		var err error
		bck, err = parseBckURI(c, c.Args().Get(0), false)
		if err != nil {
			return err
		}
		if _, err = headBucket(bck, true /* don't add */); err != nil {
			return err
		}
	}

	// xargs
	force := flagIsSet(c, forceClnFlag)
	xargs := xact.ArgsMsg{Kind: apc.ActStoreCleanup, Bck: bck, Force: force}

	if flagIsSet(c, rmZeroSizeFlag) {
		xargs.Flags |= xact.FlagZeroSize
	}
	if flagIsSet(c, keepMisplacedFlag) {
		xargs.Flags |= xact.FlagKeepMisplaced
	}

	// do
	xid, err := xstart(&xargs, "")
	if err != nil {
		return err
	}

	if force {
		actionWarnf(c, "running with %s: will remove misplaced objects despite (possibly) ongoing or interrupted rebalance/resilver...\n",
			qflprn(forceClnFlag))
	}

	xargs.ID = xid
	if !flagIsSet(c, waitFlag) && !flagIsSet(c, waitJobXactFinishedFlag) {
		if xid != "" {
			actionX(c, &xargs, "")
		} else {
			fmt.Fprintln(c.App.Writer, "Started storage cleanup")
		}
		return nil
	}

	fmt.Fprintf(c.App.Writer, "Started storage cleanup %s...\n", xid)
	if flagIsSet(c, waitJobXactFinishedFlag) {
		xargs.Timeout = parseDurationFlag(c, waitJobXactFinishedFlag)
	}
	if err := waitXact(&xargs); err != nil {
		return err
	}
	fmt.Fprint(c.App.Writer, fmtXactSucceeded)
	return nil
}

//
// disk
//

func showDisksHandler(c *cli.Context) error {
	var (
		tid             string
		tsi, sname, err = arg0Node(c)
	)
	if err != nil {
		return err
	}
	if tsi != nil {
		if tsi.IsProxy() {
			const s = "(AIS gateways do not store user data and do not have any data drives)"
			return fmt.Errorf("%s is a 'proxy' aka gateway %s", sname, s)
		}
		tid = tsi.ID()
	}
	return showDiskStats(c, tid)
}

func showDiskStats(c *cli.Context, tid string) error {
	var (
		regex       *regexp.Regexp
		regexStr    = parseStrFlag(c, regexColsFlag)
		hideHeader  = flagIsSet(c, noHeaderFlag)
		summary     = flagIsSet(c, diskSummaryFlag)
		units, errU = parseUnitsFlag(c, unitsFlag)
	)
	if errU != nil {
		return errU
	}
	setLongRunParams(c, 72)

	smap, err := getClusterMap(c)
	if err != nil {
		return err
	}
	numTs := smap.CountActiveTs()
	if numTs == 0 {
		return cmn.NewErrNoNodes(apc.Target, smap.CountTargets())
	}
	if tid != "" {
		numTs = 1
	}
	if regexStr != "" {
		regex, err = compileColsRegex(regexStr)
		if err != nil {
			return err
		}
	}

	dsh, withCap, err := getDiskStats(c, smap, tid)
	if err != nil {
		return err
	}

	// collapse target disks
	if summary {
		collapseDisks(dsh, numTs)
	}

	// tally up
	// TODO: check config.TestingEnv (or DeploymentType == apc.DeploymentDev)
	var totalsHdr string
	if l := int64(len(dsh)); l > 1 {
		totalsHdr = teb.ClusterTotal
		if tid != "" {
			totalsHdr = teb.TargetTotal
		}
		tally := teb.DiskStatsHelper{TargetID: totalsHdr}
		for _, ds := range dsh {
			tally.Stat.RBps += ds.Stat.RBps
			tally.Stat.Ravg += ds.Stat.Ravg
			tally.Stat.WBps += ds.Stat.WBps
			tally.Stat.Wavg += ds.Stat.Wavg
			tally.Stat.Util += ds.Stat.Util
		}
		tally.Stat.Ravg = cos.DivRoundI64(tally.Stat.Ravg, l)
		tally.Stat.Wavg = cos.DivRoundI64(tally.Stat.Wavg, l)
		tally.Stat.Util = cos.DivRoundI64(tally.Stat.Util, l)

		dsh = append(dsh, &tally)
	}

	table := teb.NewDiskTab(dsh, smap, regex, units, totalsHdr, withCap)
	out := table.Template(hideHeader)
	return teb.Print(dsh, out)
}

// storage summary (a.k.a. bucket summary)
// NOTE:
// - compare with `listBckTableWithSummary` - fast
// - currently, only in-cluster buckets - TODO

func summaryStorageHandler(c *cli.Context) error {
	if c.NArg() > 2 {
		return incorrectUsageMsg(c, "", c.Args()[2:])
	}
	if xid := c.Args().Get(1); xid != "" {
		if !cos.IsValidUUID(xid) {
			return incorrectUsageMsg(c, "invalid job ID %q", xid)
		}
		if !flagIsSet(c, dontWaitFlag) {
			return incorrectUsageMsg(c, "JOB_ID requires %s", qflprn(dontWaitFlag))
		}
	}
	uri := preparseBckObjURI(c.Args().Get(0))
	qbck, pref, errV := parseQueryBckURI(uri)
	if errV != nil {
		return errV
	}

	// embedded prefix vs '--prefix'
	prefix := parseStrFlag(c, bsummPrefixFlag)
	switch {
	case pref != "" && prefix != "":
		s := fmt.Sprintf(": via '%s' and %s option", uri, qflprn(bsummPrefixFlag))
		if pref != prefix {
			return errors.New("two different prefix values" + s)
		}
		actionWarn(c, "redundant and duplicated prefix assignment"+s)
	case pref != "":
		prefix = pref
	}

	bckPresent := true // TODO: currently, only in-cluster buckets
	perTarget := flagIsSet(c, bsummPerTargetFlag)
	ctx, err := newBsummCtxMsg(c, qbck, prefix, perTarget || flagIsSet(c, listCachedFlag), bckPresent)
	if err != nil {
		return err
	}
	usejs := flagIsSet(c, jsonFlag)
	ctx.msg.PerTarget = perTarget
	setLongRunParams(c)
	if params := getLongRunParams(c); params != nil && (usejs || flagIsSet(c, noHeaderFlag)) {
		params.lfooter = 0
	}

	var news = true
	if xid := c.Args().Get(1); xid != "" {
		ctx.msg.UUID = xid
		news = false
	}

	// execute
	err = ctx.get()
	xid, summaries := ctx.xid, ctx.res

	f := func() string {
		verb := "has started"
		if !news {
			verb = "is running"
		}
		flags := flprn(dontWaitFlag)
		if perTarget {
			flags += " " + flprn(bsummPerTargetFlag)
		}
		if ctx.msg.ObjCached && !perTarget {
			flags += " " + flprn(listCachedFlag)
		}
		if prefix != "" {
			flags += " " + flprn(bsummPrefixFlag) + " '" + strings.ReplaceAll(prefix, "'", "'\\''") + "'"
		}
		bucket := "'" + strings.ReplaceAll(qbck.String(), "'", "'\\''") + "'"
		return fmt.Sprintf("Job %s[%s] %s. To monitor, run:\n  ais storage summary %s %s %s\nor 'ais show job %s';\n"+
			"see %s for more options",
			cmdSummary, xid, verb, bucket, xid, flags, xid, qflprn(cli.HelpFlag))
	}
	dontWait := flagIsSet(c, dontWaitFlag)
	if err == nil && dontWait && len(summaries) == 0 {
		if usejs {
			return teb.Print(xid, "", teb.Jopts(true))
		}
		actionDone(c, f())
		return nil
	}

	var status int
	if err != nil {
		if herr := cmn.AsErrHTTP(err); herr != nil {
			status = herr.Status
		}
		if dontWait && status == http.StatusAccepted {
			if usejs {
				return teb.Print(xid, "", teb.Jopts(true))
			}
			actionDone(c, f())
			return nil
		}
		if dontWait && status == http.StatusPartialContent {
			msg := fmt.Sprintf("%s[%s] is still running - showing partial results:", cmdSummary, ctx.msg.UUID)
			actionNote(c, msg)
			err = nil
		}
	}
	if err != nil {
		// failure path only: a pre-5.2 proxy rejects the unknown field
		if perTarget && proxiesOlderThan(c, cmn.MinVerBsummPerTarget) {
			return fmt.Errorf("%s requires v%s or later: %v", qflprn(bsummPerTargetFlag), cmn.MinVerBsummPerTarget, err)
		}
		return err
	}

	sort.Sort(summaries)
	if usejs {
		return teb.Print(summaries, "", teb.Jopts(true))
	}
	altMap := teb.FuncMapUnits(ctx.units, false /*incl. calendar date*/)
	opts := teb.Opts{AltMap: altMap}
	hideHeader := flagIsSet(c, noHeaderFlag)
	switch {
	case perTarget && hideHeader: // one row shape: per-target only
		return printBsummPerTarget(summaries, opts, true)
	case hideHeader:
		return teb.Print(summaries, teb.BucketsSummariesBody, opts)
	}
	if err := teb.Print(summaries, teb.BucketsSummariesTmpl, opts); err != nil || !perTarget {
		return err
	}
	fmt.Fprintln(c.App.Writer)
	return printBsummPerTarget(summaries, opts, false)
}

func printBsummPerTarget(summaries cmn.AllBsummResults, opts teb.Opts, hideHeader bool) error {
	rows := teb.NewBsummPerTarget(summaries)
	if len(rows) == 0 {
		return nil
	}
	if hideHeader {
		return teb.Print(rows, teb.BsummPerTargetBody, opts)
	}
	return teb.Print(rows, teb.BsummPerTargetTmpl, opts)
}

func newBsummCtxMsg(c *cli.Context, qbck cmn.QueryBcks, prefix string, objCached, bckPresent bool) (*bsummCtx, error) {
	units, errU := parseUnitsFlag(c, unitsFlag)
	if errU != nil {
		return nil, errU
	}
	ctx := &bsummCtx{
		c:       c,
		units:   units,
		qbck:    qbck,
		started: mono.NanoTime(),
	}
	ctx.msg.Prefix = prefix
	ctx.msg.ObjCached = objCached
	ctx.msg.BckPresent = bckPresent

	if ctx.args.DontWait = flagIsSet(c, dontWaitFlag); ctx.args.DontWait {
		if showProgress := flagIsSet(c, progressFlag); showProgress {
			return nil, fmt.Errorf(errFmtExclusive, qflprn(dontWaitFlag), qflprn(progressFlag))
		}
		return ctx, nil
	}

	// keep structured and headerless output free of progress text
	if !flagIsSet(c, jsonFlag) && !flagIsSet(c, noHeaderFlag) {
		ctx.args.CallAfter = _refreshRate(c)
		ctx.args.Callback = ctx.progress
	}
	return ctx, nil
}

func (ctx *bsummCtx) get() (err error) {
	ctx.xid, ctx.res, err = api.GetBucketSummary(apiBP, ctx.qbck, &ctx.msg, ctx.args)
	return
}

// re-print line per bucket
func (ctx *bsummCtx) progress(summaries *cmn.AllBsummResults, done bool) {
	if done {
		if ctx.n > 0 {
			fmt.Fprintln(ctx.c.App.Writer)
		}
		return
	}
	if summaries == nil {
		return
	}
	results := *summaries
	if len(results) == 0 {
		return
	}
	ctx.n++

	// format out
	elapsed := mono.SinceNano(ctx.started)
	for i, res := range results {
		s := res.Bck.Cname("") + ": "
		if res.ObjCount.Present == 0 && res.ObjCount.Remote == 0 {
			s += "is empty"
			goto emit
		}
		if res.Bck.IsAIS() {
			debug.Assert(res.ObjCount.Remote == 0 && res.ObjCount.Present != 0)
			s += fmt.Sprintf("(%s, size=%s)", cos.FormatBigI64(int64(res.ObjCount.Present)),
				teb.FmtSize(int64(res.TotalSize.PresentObjs), ctx.units, 2))
			goto emit
		}

		// cloud bucket
		if res.ObjCount.Present == 0 {
			s += "[cluster: none"
		} else {
			s += fmt.Sprintf("[cluster: (%s, size=%s)",
				cos.FormatBigI64(int64(res.ObjCount.Present)), teb.FmtSize(int64(res.TotalSize.PresentObjs), ctx.units, 2))
		}
		if res.ObjCount.Remote == 0 {
			s += "]"
		} else {
			s += fmt.Sprintf(", remote: (%s, size=%s)]",
				cos.FormatBigI64(int64(res.ObjCount.Remote)), teb.FmtSize(int64(res.TotalSize.RemoteObjs), ctx.units, 2))
		}
		s += ", " + teb.FmtDuration(elapsed, ctx.units)

	emit:
		if ctx.l < len(s) {
			ctx.l = len(s) + 4
		}
		s += strings.Repeat(" ", ctx.l-len(s))
		fmt.Fprintf(ctx.c.App.Writer, "\r%s", s)

		if len(results) > 1 {
			if i < len(results)-1 {
				briefPause(3)
			}
		}
	}
}

//
// mountpath
//

func showMpathHandler(c *cli.Context) error {
	type (
		targetMpath struct {
			DaemonID string
			Mpl      *apc.MountpathList
			Tcdf     fs.Tcdf
		}
	)
	var (
		nodes           []*meta.Snode
		tsi, sname, err = arg0Node(c)
	)
	if err != nil {
		return err
	}
	if tsi != nil {
		if tsi.IsProxy() {
			return fmt.Errorf("node %s is a proxy (expecting target)", sname)
		}
	}
	setLongRunParams(c)

	smap, tstatusMap, _, err := fillNodeStatusMap(c, apc.Target)
	if err != nil {
		return err
	}
	if tsi != nil {
		nodes = []*meta.Snode{tsi}
	} else {
		nodes = make(meta.Nodes, 0, len(smap.Tmap))
		for _, tgt := range smap.Tmap {
			nodes = append(nodes, tgt)
		}
	}

	var (
		l    = len(nodes)
		wg   = cos.NewLimitedWaitGroup(sys.NumCPU(), l)
		mpCh = make(chan *targetMpath, l)
		erCh = make(chan error, l)
	)
	for _, node := range nodes {
		wg.Add(1)
		go func(node *meta.Snode) {
			mpl, err := api.GetMountpaths(apiBP, node)
			if err != nil {
				erCh <- err
			} else {
				mpCh <- &targetMpath{
					DaemonID: node.ID(),
					Mpl:      mpl,
					Tcdf:     tstatusMap[node.ID()].Tcdf,
				}
			}
			wg.Done()
		}(node)
	}
	wg.Wait()
	close(erCh)
	close(mpCh)
	for err := range erCh {
		return err
	}

	mpls := make([]*targetMpath, 0, len(nodes))
	for mp := range mpCh {
		mpls = append(mpls, mp)
	}
	sort.Slice(mpls, func(i, j int) bool {
		return mpls[i].DaemonID < mpls[j].DaemonID // ascending by node id
	})
	usejs := flagIsSet(c, jsonFlag)
	return teb.Print(mpls, teb.MpathListTmpl, teb.Jopts(usejs))
}

func mpathAttachHandler(c *cli.Context) error  { return mpathAction(c, apc.ActMountpathAttach) }
func mpathEnableHandler(c *cli.Context) error  { return mpathAction(c, apc.ActMountpathEnable) }
func mpathDetachHandler(c *cli.Context) error  { return mpathAction(c, apc.ActMountpathDetach) }
func mpathDisableHandler(c *cli.Context) error { return mpathAction(c, apc.ActMountpathDisable) }
func mpathRescanHandler(c *cli.Context) error  { return mpathAction(c, apc.ActMountpathRescan) }
func mpathFshcHandler(c *cli.Context) error    { return mpathAction(c, apc.ActMountpathFSHC) }

func mpathAction(c *cli.Context, action string) error {
	if c.NArg() == 0 {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	smap, err := getClusterMap(c)
	if err != nil {
		return err
	}
	// ordered pairs: a target may repeat with different mountpaths
	pairs, err := parseNVPairs(c.Args(), nil)
	if err != nil {
		// check whether user typed target ID with no mountpath
		var (
			nodeID      string
			first, tail = c.Args().Get(0), c.Args().Tail()
		)
		if len(tail) == 0 {
			nodeID = first
		} else {
			nodeID = tail[len(tail)-1]
		}
		nodeID = meta.N2ID(nodeID)
		if nodeID != "" && smap.GetTarget(nodeID) != nil {
			return fmt.Errorf("target %s: missing mountpath to %s", first, action)
		}
		return err
	}
	for _, pair := range pairs {
		var (
			err       error
			acted     string
			nodeID    = meta.N2ID(pair.Name)
			mountpath = pair.Value
		)
		si := smap.GetTarget(nodeID)
		if si == nil {
			si = smap.GetProxy(nodeID)
			if si == nil {
				return &errDoesNotExist{what: "node", name: nodeID}
			}
			return fmt.Errorf("node %q is a proxy "+
				"(hint: press <TAB-TAB> or run 'ais show cluster target' to select)", nodeID)
		}
		switch action {
		case apc.ActMountpathAttach:
			acted = "attached"
			label := parseStrFlag(c, mountpathLabelFlag)
			err = api.AttachMountpath(apiBP, si, mountpath, cos.MountpathLabel(label))
		case apc.ActMountpathEnable:
			acted = "enabled"
			err = api.EnableMountpath(apiBP, si, mountpath)
		case apc.ActMountpathDetach:
			acted = "detached"
			err = api.DetachMountpath(apiBP, si, mountpath, flagIsSet(c, noResilverFlag))
		case apc.ActMountpathDisable:
			acted = "disabled"
			err = api.DisableMountpath(apiBP, si, mountpath, flagIsSet(c, noResilverFlag))
		case apc.ActMountpathRescan:
			acted = "re-scanned for attached and/or lost disks (found neither)"
			err = api.RescanMountpath(apiBP, si, mountpath, flagIsSet(c, noResilverFlag))
		case apc.ActMountpathFSHC:
			err = api.FshcMountpath(apiBP, si, mountpath)
			if err == nil {
				done := fmt.Sprintf("%s: started filesystem health check on mountpath %q", si.StringEx(), mountpath)
				actionDone(c, done)
			}
		default:
			return incorrectUsageMsg(c, "invalid mountpath action %q", action)
		}
		if err != nil {
			return err
		}
		if acted != "" {
			done := fmt.Sprintf("%s: mountpath %q is now %s", si.StringEx(), mountpath, acted)
			actionDone(c, done)
		}
	}
	return nil
}
