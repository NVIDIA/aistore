// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/xact"

	"github.com/urfave/cli"
)

const (
	fmtRebalanceStarted = "Started rebalance %q (to monitor, run 'ais show rebalance').\n"

	roleProxyShort  = "p"
	roleTargetShort = "t"
)

// (compare with getLogUsage)
const getCluLogsUsage = "Download log archives from all clustered nodes (one TAR.GZ per node),\n" +
	indent1 + "e.g.:\n" +
	indent1 + "\t - 'ais cluster download-logs /tmp/www'\t- save log archives to /tmp/www directory\n" +
	indent1 + "\t - 'ais cluster download-logs --severity w'\t- errors and warnings to /tmp directory\n" +
	indent1 + "see related:\n" +
	indent1 + "\t - 'ais log get --help'"

const membershipUsage = "Manage cluster membership: add nodes, remove them temporarily or permanently.\n" +
	indent1 + "All lifecycle subcommands, with the single exception of 'join', accept 'NODE_ID [NODE_ID...]' - a batch of nodes,\n" +
	indent1 + "comma- or space-separated - and execute it as one coordinated operation.\n" +
	indent1 + "When required, the cluster runs one global rebalance for the whole batch."

const startMaintUsage = "Put one or more nodes in maintenance mode, temporarily suspending their operation.\n" +
	indent1 + "Nodes in maintenance remain in the cluster map; use 'stop-maintenance' to reactivate.\n" +
	indent1 + "\te.g.:\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdStartMaint + " t[QrmZvKdN]'\t- single target;\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdStartMaint + " t[QrmZvKdN] t[HbjTwLpS]'\t- two targets, one rebalance for the batch;\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdStartMaint + " QrmZvKdN,HbjTwLpS'\t- same, comma-separated;\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdStartMaint + " <TAB-TAB>'\t- tab-complete remaining (not yet selected) nodes.\n" +
	indent1 + "Note: the request is rejected while global rebalance is running; see 'ais show rebalance'."

const stopMaintUsage = "Take one or more nodes out of maintenance mode - activate.\n" +
	indent1 + "Runs at most one global rebalance for the entire batch.\n" +
	indent1 + "\te.g.:\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdStopMaint + " t[QrmZvKdN] t[HbjTwLpS]'\t- reactivate both, one rebalance;\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdStopMaint + " <TAB-TAB>'\t- tab-complete remaining nodes currently in maintenance.\n" +
	indent1 + "Note: if a node was shut down, restart it first and let it re-register with the primary."

const decommissionNodeUsage = "Safely and permanently remove one or more nodes from the cluster.\n" +
	indent1 + "The operation cannot be undone: a decommissioned node must be re-joined or redeployed.\n" +
	indent1 + "\te.g.:\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdNodeDecommission + " t[QrmZvKdN] t[HbjTwLpS]'\t- both, one rebalance for the batch;\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdNodeDecommission + " QrmZvKdN,HbjTwLpS --rm-user-data --yes'\t- same, also remove user data.\n" +
	indent1 + "Note: the request is rejected while global rebalance is running; see 'ais show rebalance'."

const shutdownUsage = "Shutdown one or more nodes, gracefully or immediately.\n" +
	indent1 + "\tNote: upon shutdown, the node won't be decommissioned - it'll remain in the cluster map\n" +
	indent1 + "\tand can be manually restarted to rejoin the cluster at any later time;\n" +
	indent1 + "\tAccepts a batch: 'NODE_ID [NODE_ID...]', comma- or space-separated - one rebalance for all.\n" +
	indent1 + "\te.g.:\n" +
	indent1 + "\t- 'ais cluster " + cmdMembership + " " + cmdShutdown + " t[QrmZvKdN] t[HbjTwLpS] --yes'\t- shut down both with one rebalance;\n" +
	indent1 + "\tsee also: 'ais advanced " + cmdRmSmap + "'"

const setPrimaryUsage = "Select a new primary proxy/gateway.\n" +
	indent1 + "Without '--force': orderly handover within the same cluster; the request must hit the current primary,\n" +
	indent1 + "and NODE_ID must be an electable proxy in the current cluster.\n" +
	indent1 + "With '--force': advanced recovery operation; the request must still hit the source/current primary.\n" +
	indent1 + "If NODE_ID belongs to a different cluster, the source primary force-joins that destination cluster\n" +
	indent1 + "and then makes sure all source-cluster members do the same. This can be used (a) to grow the destination\n" +
	indent1 + "cluster by all nodes from the source cluster at once, and (b) to recover from split-brain.\n" +
	indent1 + "\te.g.:\n" +
	indent1 + "\torderly handover (no '--force'):\n" +
	indent1 + "\t- 'ais cluster set-primary p[abc]'\t- transfer primary role to p[abc];\n" +
	indent1 + "\t- 'ais cluster set-primary p[abc] http://10.0.0.5:51080 --yes'\t- use the direct URL and skip confirmation;\n" +
	indent1 + "\tsame-cluster primary change with '--force':\n" +
	indent1 + "\t- 'ais cluster set-primary p[abc] --force'\t- set p[abc] as primary, still subject to same-cluster validation;\n" +
	indent1 + "\tcross-cluster force-join ('--force'):\n" +
	indent1 + "\t  Force-joins all source-cluster nodes into a destination cluster in one shot.\n" +
	indent1 + "\t  Prerequisite: disable rebalance in the destination cluster:\n" +
	indent1 + "\t  'AIS_ENDPOINT=http://DST:PORT ais config cluster rebalance.enabled false'.\n" +
	indent1 + "\t- 'ais cluster set-primary p[dst] http://DST:PORT --force'\t- run against the source primary; force-join the source cluster\n" +
	indent1 + "\t       into the destination cluster led by p[dst] at DST:PORT;\n" +
	indent1 + "\t- 'AIS_ENDPOINT=http://SRC:PORT ais cluster set-primary p[dst] http://DST:PORT --force'\t- same, with the source endpoint explicit.\n" +
	indent1 + "After cross-cluster force-join, re-enable rebalance and consider 'ais start rebalance' and, for remote backends, 'ais prefetch'."

const remoteAttachUsage = "Attach remote ais cluster, e.g.:\n" +
	indent1 + "\t- 'ais cluster remote-attach remais=https://remais.example.com:51080'\t- attach under alias 'remais';\n" +
	indent1 + "\t- 'ais cluster remote-attach remais https://remais.example.com:51080'\t- same;\n" +
	indent1 + "\t- 'ais show remote-cluster'\t- show attached clusters.\n" +
	nvUsageRef

var (
	clusterCmdsFlags = map[string][]cli.Flag{
		cmdCluAttach: {},
		cmdCluDetach: {},
		cmdCluConfig: {
			transientFlag,
		},
		cmdShutdown: {
			yesFlag,
		},
		cmdPrimary: {
			forceFlag,
			yesFlag,
		},
		cmdJoin: {
			roleFlag,
			nonElectableFlag,
			joinWeightFlag,
		},
		cmdStartMaint: {
			noRebalanceFlag,
			yesFlag,
		},
		cmdStopMaint: {
			noRebalanceFlag,
			yesFlag,
		},
		cmdShutdown + ".node": {
			noRebalanceFlag,
			rmUserDataFlag,
			yesFlag,
		},
		cmdNodeDecommission + ".node": {
			noRebalanceFlag,
			noShutdownFlag,
			rmUserDataFlag,
			keepInitialConfigFlag,
			yesFlag,
		},
		cmdClusterDecommission: {
			rmUserDataFlag,
			yesFlag,
		},
		commandStart: {},
		commandStop:  {},
		commandShow: {
			allJobsFlag,
			noHeaderFlag,
		},
		cmdResetStats: {
			errorsOnlyFlag,
		},
	}

	startRebalance = cli.Command{
		Name:      commandStart,
		Usage:     jobStartRebalance.Usage,
		ArgsUsage: jobStartRebalance.ArgsUsage,
		Flags:     sortFlags(jobStartRebalance.Flags),
		Action:    jobStartRebalance.Action, // startRebHandler
	}
	stopRebalance = cli.Command{
		Name:   commandStop,
		Usage:  "Stop rebalancing ais cluster",
		Flags:  sortFlags(clusterCmdsFlags[commandStop]),
		Action: stopRebHandler,
	}

	clusterCmd = cli.Command{
		Name:  commandCluster,
		Usage: "Monitor and manage AIS cluster: add/remove nodes, change primary gateway, etc.",
		Subcommands: []cli.Command{
			makeAlias(&showCmdCluster, &mkaliasOpts{newName: commandShow}),
			makeAlias(&showCmdDashboard, &mkaliasOpts{
				aliasFor: joinCommandWords(commandShow, cmdDashboard),
			}),
			{
				Name:      cmdCluAttach,
				Usage:     remoteAttachUsage,
				ArgsUsage: attachRemoteAISArgument,
				Flags:     sortFlags(clusterCmdsFlags[cmdAttach]),
				Action:    attachRemoteAISHandler,
			},
			{
				Name:         cmdCluDetach,
				Usage:        "Detach remote ais cluster",
				ArgsUsage:    detachRemoteAISArgument,
				Flags:        sortFlags(clusterCmdsFlags[cmdDetach]),
				Action:       detachRemoteAISHandler,
				BashComplete: suggestRemote,
			},
			{
				Name:  cmdRebalance,
				Usage: "Administratively start and stop global rebalance; show global rebalance",
				Subcommands: []cli.Command{
					startRebalance,
					stopRebalance,
					{
						Name:         commandShow,
						Usage:        "Show global rebalance",
						Flags:        sortFlags(clusterCmdsFlags[commandShow]),
						BashComplete: rebalanceCompletions,
						Action:       showClusterRebalanceHandler,
					},
				},
			},
			{
				Name:         cmdPrimary,
				Usage:        setPrimaryUsage,
				ArgsUsage:    nodeIDArgument + " [URL]",
				Flags:        sortFlags(clusterCmdsFlags[cmdPrimary]),
				Action:       setPrimaryHandler,
				BashComplete: suggestProxies,
			},
			{
				Name: cmdSoftVersion,
				Usage: "Show node software versions observed by the primary or published in the cluster map.\n" +
					indent1 + "Use '--force' to publish now; every member, including nodes in maintenance, must run v" + cmn.Ver5_3 + " or later.\n" +
					indent1 + "Once published, nodes older than v" + cmn.Ver5_3 + " cannot join.",
				Flags:  sortFlags([]cli.Flag{forceFlag, jsonFlag}),
				Action: softVersionHandler,
			},
			{
				Name:      cmdDownloadLogs,
				Usage:     getCluLogsUsage,
				ArgsUsage: "[OUT_DIR]",
				Flags:     sortFlags([]cli.Flag{logSevFlag}),
				Action:    downloadAllLogs,
			},

			// cluster level (compare with the below)
			{
				Name:   cmdShutdown,
				Usage:  "Shut down entire cluster",
				Flags:  sortFlags(clusterCmdsFlags[cmdShutdown]),
				Action: clusterShutdownHandler,
			},
			{
				Name:   cmdClusterDecommission,
				Usage:  "Decommission entire cluster",
				Flags:  sortFlags(clusterCmdsFlags[cmdClusterDecommission]),
				Action: clusterDecommissionHandler,
			},
			// node level
			{
				Name:  cmdMembership,
				Usage: membershipUsage,
				Subcommands: []cli.Command{
					{
						Name:      cmdJoin,
						Usage:     "Add a node to the cluster",
						ArgsUsage: joinNodeArgument,
						Flags:     sortFlags(clusterCmdsFlags[cmdJoin]),
						Action:    joinNodeHandler,
					},
					{
						Name:         cmdStartMaint,
						Usage:        startMaintUsage,
						ArgsUsage:    nodeIDsArgument,
						Flags:        sortFlags(clusterCmdsFlags[cmdStartMaint]),
						Action:       nodeMaintShutDecommHandler,
						BashComplete: suggestAllNodesMulti,
					},
					{
						Name:         cmdStopMaint,
						Usage:        stopMaintUsage,
						ArgsUsage:    nodeIDsArgument,
						Flags:        sortFlags(clusterCmdsFlags[cmdStopMaint]),
						Action:       nodeMaintShutDecommHandler,
						BashComplete: suggestNodesInMaint,
					},
					{
						Name:         cmdNodeDecommission,
						Usage:        decommissionNodeUsage,
						ArgsUsage:    nodeIDsArgument,
						Flags:        sortFlags(clusterCmdsFlags[cmdNodeDecommission+".node"]),
						Action:       nodeMaintShutDecommHandler,
						BashComplete: suggestAllNodesMulti,
					},
					{
						Name:         cmdShutdown,
						Usage:        shutdownUsage,
						ArgsUsage:    nodeIDsArgument,
						Flags:        sortFlags(clusterCmdsFlags[cmdShutdown+".node"]),
						Action:       nodeMaintShutDecommHandler,
						BashComplete: suggestAllNodesMulti,
					},
				},
			},
			placementCmd,
			{
				Name:         cmdResetStats,
				Usage:        "Reset cluster or node stats (all cumulative metrics or only errors)",
				ArgsUsage:    optionalNodeIDArgument,
				Flags:        sortFlags(clusterCmdsFlags[cmdResetStats]),
				Action:       resetStatsHandler,
				BashComplete: suggestAllNodes,
			},
			{
				Name:         cmdDropLcache,
				Usage:        "Drop (discard) in-memory object metadata cache",
				ArgsUsage:    optionalTargetIDArgument,
				Action:       clearLcacheHandler,
				BashComplete: suggestTargets,
			},
			{
				Name:         cmdReloadCreds,
				Usage:        "Reload (updated) backend credentials",
				ArgsUsage:    "[PROVIDER]",
				Action:       reloadCredsHandler,
				BashComplete: suggestProvider,
			},
		},
	}
)

func attachRemoteAISHandler(c *cli.Context) (err error) {
	alias, url, err := parseRemAliasURL(c)
	if err != nil {
		return
	}
	if err = api.AttachRemoteAIS(apiBP, alias, url); err != nil {
		return
	}
	msg := fmt.Sprintf("Remote cluster (%s=%s) successfully attached", alias, url)
	actionDone(c, msg)
	return
}

func detachRemoteAISHandler(c *cli.Context) (err error) {
	if c.NArg() == 0 {
		err = missingArgumentsError(c, c.Command.ArgsUsage)
		return
	}
	alias := c.Args().Get(0)
	if err = api.DetachRemoteAIS(apiBP, alias); err != nil {
		return
	}
	msg := fmt.Sprintf("Remote cluster %s successfully detached", alias)
	actionDone(c, msg)
	return
}

// (compare with node-level `nodeMaintShutDecommHandler` operations)

func clusterShutdownHandler(c *cli.Context) error {
	smap, err := getClusterMap(c)
	if err != nil {
		return err
	}
	if !flagIsSet(c, yesFlag) {
		actionWarnf(c, "shutting down cluster (UUID=%s, primary=[%s, %s])",
			smap.UUID, smap.Primary.ID(), smap.Primary.PubNet.URL)
		if !confirm(c, "Proceed?") {
			return nil
		}
	}

	if err := api.ShutdownCluster(apiBP); err != nil {
		return V(err)
	}

	actionDone(c, "Cluster successfully shut down")
	return nil
}

func clusterDecommissionHandler(c *cli.Context) error {
	smap, err := getClusterMap(c)
	if err != nil {
		return err
	}
	if !flagIsSet(c, yesFlag) {
		actionWarnf(c, "about to permanently decommission cluster (UUID=%s, primary=[%s, %s]).",
			smap.UUID, smap.Primary.ID(), smap.Primary.PubNet.URL)
		if !confirm(c, "The operation cannot be undone. Proceed?") {
			return nil
		}
	}
	rmUserData := flagIsSet(c, rmUserDataFlag)

	if err := api.DecommissionCluster(apiBP, rmUserData); err != nil {
		return V(err)
	}
	actionDone(c, "Cluster successfully decommissioned")
	return nil
}

func joinNodeHandler(c *cli.Context) (err error) {
	var (
		daemonType, prefix string
		addr, rebID        string
		addrParts          []string
	)
	if c.NArg() < 1 {
		return missingArgumentsError(c, "public IPv4:PORT address to communicate with the node")
	}
	addr = c.Args().Get(0)
	addrParts = strings.Split(addr, ":")
	if len(addrParts) != 2 {
		return errors.New("invalid address, expecting 'IPv4:PORT'")
	}

	switch parseStrFlag(c, roleFlag) {
	case apc.Proxy, roleProxyShort:
		daemonType = apc.Proxy
	case apc.Target, roleTargetShort:
		daemonType = apc.Target
	default:
		return fmt.Errorf("invalid aisnode role, must be one of: %q (or %q), %q (or %q)",
			apc.Proxy, roleProxyShort, apc.Target, roleTargetShort)
	}

	if addrParts[0] == "localhost" {
		addrParts[0] = "127.0.0.1"
	}

	prefix = getPrefixFromPrimary()
	netInfo := meta.NetInfo{
		Hostname: addrParts[0],
		Port:     addrParts[1],
		URL:      prefix + addr,
	}
	nodeInfo := &meta.Snode{
		// once contacted, aisnode reports its ID (see also: `envDaemonID` and `genDaemonID`)
		DaeID: "",
		// (important to have it right)
		DaeType: daemonType,
		// for the primary to perform initial handshake, validation, and the rest of it (NOTE: control-net)
		ControlNet: netInfo,
	}

	var flags cos.BitFlags
	if flagIsSet(c, joinWeightFlag) {
		weight := c.Int64(joinWeightFlag.Name)
		if daemonType != apc.Target || weight <= 0 {
			return fmt.Errorf("option %s requires a positive target placement weight", qflprn(joinWeightFlag))
		}
		nodeInfo.SetPlacementWeight(weight)
	}
	if flagIsSet(c, nonElectableFlag) {
		if daemonType == apc.Target {
			return fmt.Errorf("option %s does not apply - targets are non-electable", qflprn(nonElectableFlag))
		}
		flags = meta.SnodeNonElectable
	}
	if rebID, nodeInfo.DaeID, err = api.JoinCluster(apiBP, nodeInfo, flags); err != nil {
		return err
	}

	// double check
	_, sname, errV := getNode(c, nodeInfo.DaeID)
	if errV != nil {
		return errV
	}
	fmt.Fprintf(c.App.Writer, "%s successfully joined the cluster\n", sname)

	if rebID != "" {
		fmt.Fprintf(c.App.Writer, fmtRebalanceStarted, rebID)
	}
	return nil
}

// (compare w/ cluster-level clusterDecommissionHandler & clusterShutdownHandler)
//
//nolint:staticcheck // `fmterr` with punctuation for usability
func nodeMaintShutDecommHandler(c *cli.Context) error {
	if c.NArg() < 1 {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	smap, err := getClusterMap(c)
	if err != nil {
		return err
	}
	action := c.Command.Name
	var (
		nodeArgs     = make([]string, 0, c.NArg())
		outOfService []string
		hasTarget    bool
	)
	for _, arg := range c.Args() {
		for _, nodeArg := range splitCsv(arg) {
			if nodeArg != "" {
				nodeArgs = append(nodeArgs, nodeArg)
			}
		}
	}
	if len(nodeArgs) == 0 {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	var (
		snames    = make([]string, 0, len(nodeArgs))
		daemonIDs = make([]string, 0, len(nodeArgs))
		seen      = make(cos.StrSet, len(nodeArgs))
	)
	for _, nodeArg := range nodeArgs {
		node, sname, err := getNode(c, nodeArg)
		if err != nil {
			return err
		}
		if smap.IsPrimary(node) {
			return fmt.Errorf("%s is primary (cannot %s the primary node)", sname, action)
		}
		if _, ok := seen[node.ID()]; ok {
			return fmt.Errorf("%s is specified more than once", sname)
		}
		seen[node.ID()] = struct{}{}
		snames = append(snames, sname)
		daemonIDs = append(daemonIDs, node.ID())
		hasTarget = hasTarget || node.IsTarget()
		if node.IsTarget() && node.InMaintOrDecomm() {
			// inactive and will not rebalance - see warning below
			outOfService = append(outOfService, sname)
		}
	}

	// make apc.ActValRmNode
	var (
		xid               string
		sname             = strings.Join(snames, ", ")
		skipRebalance     = flagIsSet(c, noRebalanceFlag) || !hasTarget
		noShutdown        = flagIsSet(c, noShutdownFlag)
		rmUserData        = flagIsSet(c, rmUserDataFlag)
		keepInitialConfig = flagIsSet(c, keepInitialConfigFlag)
		actValue          = &apc.ActValRmNode{
			SkipRebalance: skipRebalance,
			NoShutdown:    noShutdown,
		}
	)
	actValue.SetIDs(daemonIDs...)
	if skipRebalance && hasTarget {
		actionWarnf(c, "executing %q _and_ not running global rebalance may lead to a loss of data!", action)
		fmt.Fprintln(c.App.Writer,
			"To rebalance the cluster manually at a later time, run: `ais start rebalance`")
	}
	// removing (or shutting down) a node that is already out of service never rebalances:
	// the cluster has no active target to migrate from. If the node went out of service
	// with no rebalance, its data was never migrated and leaves with it.
	if len(outOfService) > 0 && (action == cmdNodeDecommission || action == cmdShutdown) {
		verb := "shut down"
		if action == cmdNodeDecommission {
			verb = "removed"
		}
		actionWarnf(c, "%s: already out of service - will be %s without migrating data; if %s was used "+
			"to take it out, run `ais start rebalance` first (and wait for it to finish)",
			strings.Join(outOfService, ", "), verb, qflprn(noRebalanceFlag))
	}

	if action == cmdNodeDecommission {
		actValue.NoShutdown = noShutdown
		actValue.RmUserData = rmUserData
		actValue.KeepInitialConfig = keepInitialConfig
	} else {
		const fmterr = "option %s is valid only for decommissioning\n"
		if noShutdown {
			return fmt.Errorf(fmterr, qflprn(noShutdownFlag))
		}
		if rmUserData {
			return fmt.Errorf(fmterr, qflprn(rmUserDataFlag))
		}
	}

	// confirm and execute
	switch action {
	case cmdStartMaint:
		if !flagIsSet(c, yesFlag) {
			warn := fmt.Sprintf("about to put %s in maintenance mode", sname)
			if !confirm(c, "Proceed?", warn) {
				return nil
			}
		}
		xid, err = api.StartMaintenance(apiBP, actValue)
	case cmdStopMaint:
		if !flagIsSet(c, yesFlag) {
			prompt := fmt.Sprintf("Take %s out of maintenance mode", sname)
			if !confirm(c, prompt) {
				return nil
			}
		}
		xid, err = api.StopMaintenance(apiBP, actValue)
	case cmdNodeDecommission:
		if !flagIsSet(c, yesFlag) {
			warn := "about to permanently decommission " + sname + ". The operation cannot be undone!"
			if !confirm(c, "Proceed?", warn) {
				return nil
			}
		}
		xid, err = api.DecommissionNode(apiBP, actValue)
	case cmdShutdown:
		if !flagIsSet(c, yesFlag) {
			prompt := "Shut down " + sname
			if !confirm(c, prompt) {
				return nil
			}
		}
		xid, err = api.ShutdownNode(apiBP, actValue)
	}
	if err != nil {
		return err
	}
	if xid != "" {
		fmt.Fprintf(c.App.Writer, fmtRebalanceStarted, xid)
	}

	// report
	for _, sname := range snames {
		switch action {
		case cmdStopMaint:
			fmt.Fprintf(c.App.Writer, "%s is now active\n", sname)
		case cmdNodeDecommission:
			if skipRebalance {
				fmt.Fprintf(c.App.Writer, "%s has been decommissioned (permanently removed from the cluster)\n", sname)
			} else {
				fmt.Fprintf(c.App.Writer,
					"%s is being decommissioned, please wait for cluster rebalancing to finish...\n", sname)
			}
		case cmdShutdown:
			if skipRebalance {
				fmt.Fprintf(c.App.Writer, "%s has been shut down\n", sname)
			} else {
				fmt.Fprintf(c.App.Writer,
					"%s is shutting down, please wait for cluster rebalancing to finish\n", sname)
			}
			fmt.Fprintf(c.App.Writer, "\nNote: the node %s is _not_ decommissioned - it remains in the cluster map and can be manually\n", sname)
			fmt.Fprintf(c.App.Writer, "restarted at any later time (and subsequently activated via '%s' operation).\n", cmdStopMaint)
		case cmdStartMaint:
			fmt.Fprintf(c.App.Writer, "%s is now in maintenance mode\n", sname)
		}
	}
	return nil
}

func softVersionHandler(c *cli.Context) error {
	if c.NArg() != 0 {
		return incorrectUsageMsg(c, "%s takes no arguments", cmdSoftVersion)
	}
	if flagIsSet(c, forceFlag) {
		if err := api.SetSoftVersion(apiBP); err != nil {
			return softVersionErr(c, err)
		}
	}
	versions, err := api.GetSoftVersions(apiBP)
	if err != nil {
		return softVersionErr(c, err)
	}
	if flagIsSet(c, jsonFlag) {
		return teb.Print(versions, "", teb.Jopts(true))
	}

	names := versions.Nodes.Keys()
	slices.Sort(names)
	tw := newTabWriter(c)
	fmt.Fprintln(tw, "NODE\tSOFTWARE VERSION")
	for _, name := range names {
		ver := versions.Nodes[name]
		if ver == "" {
			ver = "unknown"
		}
		fmt.Fprintf(tw, "%s\t%s\n", name, ver)
	}
	tw.Flush()
	if versions.Level != "" {
		fmt.Fprintln(c.App.Writer, "Published in the cluster map: nodes older than", versions.Level, "cannot join")
	} else {
		fmt.Fprintln(c.App.Writer, "Observed by the primary, pending publication")
	}
	return nil
}

// [backward compatibility] pre-5.3 primary: explain (failure path only)
// TODO: same for a pre-5.3 gateway at AIS_ENDPOINT (it rejects the query without forwarding to primary)
func softVersionErr(c *cli.Context, err error) error {
	smap, errV := getClusterMap(c)
	if errV != nil {
		return err
	}
	if ver, errV := api.GetSoftwareVersion(apiBP, smap.Primary); errV == nil && !cos.VersionAtLeast(ver, cmn.Ver5_3) {
		return fmt.Errorf("primary %s runs %s: '%s' requires v%s or later", smap.Primary.StringEx(), ver, cmdSoftVersion, cmn.Ver5_3)
	}
	return err
}

func setPrimaryHandler(c *cli.Context) error {
	if c.NArg() == 0 {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}

	toURL, errU := parsePrimaryURL(c)
	if errU != nil {
		return errU
	}

	force := flagIsSet(c, forceFlag)
	node, sname, err := arg0Node(c)
	if err != nil {
		// (split brain)
		if _, ok := err.(*errDoesNotExist); ok && force {
			if toURL == "" {
				return errors.New("force-joining source cluster to destination cluster requires destination primary URL")
			}
			pid := c.Args().Get(0)
			sname = meta.Pname(pid)

			if strings.HasPrefix(pid, meta.TnamePrefix) {
				return incorrectUsageMsg(c, "expecting proxy ID or name, got target %s", pid)
			}
			if strings.HasPrefix(pid, meta.PnamePrefix) {
				sname = pid
				pid = meta.N2ID(sname)
			}

			smap, e := getClusterMap(c)
			if e != nil {
				return V(e)
			}
			actionWarnf(c, "about to force-join cluster (UUID=%s, primary=[%s, %s]) to a different cluster where primary=[%s, %s]\n"+
				"Prerequisite: destination cluster rebalance must be disabled, e.g.:\n"+
				"  AIS_ENDPOINT=%s ais config cluster rebalance.enabled false",
				smap.UUID, smap.Primary.ID(), smap.Primary.PubNet.URL, pid, toURL, toURL,
			)
			if !flagIsSet(c, yesFlag) && !confirm(c, "The operation cannot be undone. Proceed?") {
				return nil
			}
			return psetForce(c, pid, sname, toURL)
		}
		return err
	}

	if !node.IsProxy() {
		return incorrectUsageMsg(c, "%s is not a proxy", sname)
	}
	if force {
		if !flagIsSet(c, yesFlag) && !confirm(c, "Force "+sname+" to become primary?") {
			return nil
		}
		return psetForce(c, node.ID(), sname, toURL) // same cluster
	}

	// regular
	switch {
	case node.Flags.IsSet(meta.SnodeMaint):
		return fmt.Errorf("%s is currently in maintenance", sname)
	case node.Flags.IsSet(meta.SnodeDecomm):
		return fmt.Errorf("%s is currently being decommissioned", sname)
	case node.Flags.IsSet(meta.SnodeNonElectable):
		return fmt.Errorf("%s is non-electable", sname)
	}

	if !flagIsSet(c, yesFlag) && !confirm(c, "Make "+sname+" the new primary?") {
		return nil
	}
	if err := api.SetPrimary(apiBP, node.ID(), toURL, false /*force*/); err != nil {
		return V(err)
	}

	actionDone(c, sname+" is now the primary")
	return nil
}

func parsePrimaryURL(c *cli.Context) (string, error) {
	if err := errTailArgsContainFlag(c.Args()); err != nil {
		return "", err
	}
	if c.NArg() > 2 {
		return "", incorrectUsageMsg(c, "too many arguments")
	}
	if c.NArg() < 2 {
		return "", nil
	}

	raw := c.Args().Get(1)
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("invalid URL %q: expecting full URL, e.g. http://host:port", raw)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("invalid URL %q: expecting http:// or https://", raw)
	}
	return raw, nil
}

func psetForce(c *cli.Context, pid, sname, toURL string) error {
	if err := cos.ValidateDaemonID(pid); err != nil {
		return fmt.Errorf("set primary with force: %v", err)
	}
	if err := api.SetPrimary(apiBP, pid, toURL, true /*force*/); err != nil {
		return V(err)
	}

	var s string
	if toURL != "" {
		s = " (at " + toURL + ")"
	}
	actionDonef(c, "%s%s is now the primary (set with force)", sname, s)
	return nil
}

func startRebHandler(c *cli.Context) (err error) {
	var prefix string
	if flagIsSet(c, verbObjPrefixFlag) {
		prefix = parseStrFlag(c, verbObjPrefixFlag)
	}

	xargs := xact.ArgsMsg{Kind: apc.ActRebalance}

	cleanup := flagIsSet(c, rebalanceCleanupModeFlag)

	// --force is meaningful only in cleanup mode. Without it, an object whose HRW peer
	// has a diverged copy (size/checksum/version mismatch) is kept locally; with it,
	// the local (misplaced) copy is removed.
	// See reb/cleanup.go (keepDiverged vs removeDiverged).

	if !cleanup && flagIsSet(c, rebalanceForceFlag) {
		return fmt.Errorf("%s is only valid with %s", qflprn(rebalanceForceFlag), qflprn(rebalanceCleanupModeFlag))
	}
	if cleanup {
		if flagIsSet(c, latestVerFlag) || flagIsSet(c, syncFlag) {
			return incorrectUsageMsg(c, "%s is incompatible with %s and %s",
				qflprn(rebalanceCleanupModeFlag), qflprn(latestVerFlag), qflprn(syncFlag))
		}
		// any running rebalance blocks --cleanup, regardless of scope on either side
		if running, xid := isRebRunning(); running {
			return fmt.Errorf("cannot 'start rebalance --cleanup': %q is currently running", xid)
		}
		xargs.Flags |= xact.FlagRemoveMisplaced
		xargs.Force = flagIsSet(c, rebalanceForceFlag)
	}

	if flagIsSet(c, latestVerFlag) {
		xargs.Flags |= xact.FlagLatestVer
	}
	if flagIsSet(c, syncFlag) {
		xargs.Flags |= xact.FlagSync
		if xargs.Flags&xact.FlagLatestVer != 0 {
			actionWarnf(c, "%s implies %s (the latter is redundant)", qflprn(syncFlag), qflprn(latestVerFlag))
		}
	}

	// limited-scope
	if c.NArg() > 0 {
		uri := preparseBckObjURI(c.Args().Get(0))
		bck, pref, err := parseBckObjURI(c, uri, true /*emptyObjnameOK*/)
		if err != nil {
			return err
		}
		if _, err := headBucket(bck, false /* don't add */); err != nil {
			return err
		}
		xargs.Bck = bck

		// embedded prefix vs '--prefix'
		switch {
		case pref != "" && prefix != "":
			s := fmt.Sprintf(": via '%s' and %s option", uri, qflprn(verbObjPrefixFlag))
			if pref != prefix {
				return errors.New("two different prefix values" + s)
			}
			actionWarn(c, "redundant and duplicated prefix assignment"+s)
		case pref != "":
			prefix = pref
		}
	}
	if xargs.Bck.IsEmpty() && prefix != "" {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}

	var extra string
	if !xargs.Bck.IsEmpty() {
		extra = prefix
		actionWarn(c, "limiting the scope of rebalance to only '"+xargs.Bck.Cname(extra)+"' is not recommended!")
		briefPause(2)
	}
	return startXaction(c, &xargs, extra)
}

func stopRebHandler(c *cli.Context) error {
	xargs := xact.ArgsMsg{Kind: apc.ActRebalance, OnlyRunning: true}
	_, snap, err := getAnyXactSnap(&xargs)
	if err != nil {
		return err
	}
	if snap == nil {
		return errors.New("rebalance is not running")
	}
	return stopReb(c, snap.ID)
}

func stopReb(c *cli.Context, xid string) error {
	xargs := xact.ArgsMsg{Kind: apc.ActRebalance, ID: xid, Force: flagIsSet(c, forceFlag)}
	if err := xstop(&xargs); err != nil {
		return V(err)
	}
	actionDonef(c, "Stopped %s[%s]\n", apc.ActRebalance, xid)
	return nil
}

func showClusterRebalanceHandler(c *cli.Context) error {
	var (
		xid      = c.Args().Get(0)
		daemonID = c.Args().Get(1)
	)
	if daemonID == "" && xid != "" {
		// either/or
		if strings.HasPrefix(xid, meta.PnamePrefix) {
			return fmt.Errorf("%s appears to be a 'proxy' (expecting 'target' or empty)", xid)
		}
		if strings.HasPrefix(xid, meta.TnamePrefix) {
			node, _, err := getNode(c, xid)
			if err != nil {
				return err
			}
			daemonID, xid = node.ID(), ""
		}
	}
	xargs := xact.ArgsMsg{
		ID:          xid,
		Kind:        apc.ActRebalance,
		DaemonID:    daemonID,
		OnlyRunning: !flagIsSet(c, allJobsFlag),
	}
	_, err := xactList(c, &xargs, false)
	return err
}

func resetStatsHandler(c *cli.Context) error {
	var (
		errorsOnly       = flagIsSet(c, errorsOnlyFlag)
		tag              = "stats"
		node, sname, err = arg0Node(c)
	)
	if err != nil {
		return err
	}
	if errorsOnly {
		tag = "error metrics"
	}
	// 1. node
	if node != nil {
		if err := api.ResetDaemonStats(apiBP, node, errorsOnly); err != nil {
			return V(err)
		}
		msg := fmt.Sprintf("%s %s successfully reset", sname, tag)
		actionDone(c, msg)
		return nil
	}
	// 2. or cluster
	if err := api.ResetClusterStats(apiBP, errorsOnly); err != nil {
		return V(err)
	}
	msg := fmt.Sprintf("Cluster %s successfully reset", tag)
	actionDone(c, msg)
	return nil
}

func clearLcacheHandler(c *cli.Context) error {
	var (
		node, sname, err = arg0Node(c)
		tid              string
	)
	if err != nil {
		return err
	}
	if node != nil {
		tid = node.ID()
	}
	err = api.ClearLcache(apiBP, tid)
	if err != nil {
		return err
	}
	msg := "Dropped in-memory object metadata caches cluster-wide"
	if node != nil {
		msg = fmt.Sprintf("Node %s: dropped in-memory object metadata cache", sname)
	}
	actionDone(c, msg)
	return nil
}

func reloadCredsHandler(c *cli.Context) error {
	p := c.Args().Get(0)
	if p == scopeAll {
		p = ""
	}
	return api.ReloadBackendCreds(apiBP, p)
}

func downloadAllLogs(c *cli.Context) error {
	sev, err := parseLogSev(c)
	if err != nil {
		return err
	}
	outFile := c.Args().Get(0)
	err = _getAllClusterLogs(c, sev, outFile)
	if err == nil {
		actionDone(c, "Done")
	}
	return err
}
