// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2021-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import "github.com/urfave/cli"

var remClusterCmd = cli.Command{
	Name:  cmdShowRemoteAIS,
	Usage: "Show attached AIS clusters",
	Subcommands: []cli.Command{
		makeAlias(&showCmdRemote, &mkaliasOpts{newName: commandShow}),
	},
}
