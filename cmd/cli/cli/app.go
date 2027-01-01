// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/cmd/cli/config"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/debug"

	"github.com/fatih/color"
	"github.com/urfave/cli"
)

const (
	cliName  = "ais"
	ua       = "ais/cli"
	metadata = "md"
)

const (
	cliDescr = `If <TAB-TAB> completion doesn't work:
   * download ` + cmn.GitHubHome + `/tree/main/cmd/cli/autocomplete
   * run 'cmd/cli/autocomplete/install.sh'
   To install CLI directly from GitHub: ` + cmn.GitHubHome + `/blob/main/scripts/install_from_binaries.sh`
)

const (
	// currently _required_ - e.g., `ais://mmm` cannot be reduced to `mmm`
	// in the future, we may fully support gcfg.DefaultProvider but not yet
	// * see also: cmd/cli/config/config.go
	providerRequired = true
)

type (
	acli struct {
		app       *cli.App
		outWriter io.Writer
		errWriter io.Writer
		longRun   *longRun
	}
	longRun struct {
		count            int
		lfooter          int
		iters            int
		refreshRate      time.Duration
		offset           int64
		mapBegin, mapEnd teb.NodeStatusMap
		outFile          *os.File
	}
)

var (
	gcfg      *config.Config
	buildTime string
)

// color
var (
	fred, fcyan, fblue, fgreen func(a ...any) string
)

func cliConfVerbose() bool { return gcfg.Verbose } // more warnings, errors with backtraces and details

// main method
func Run(version, buildtime string, args []string) error {
	a := acli{app: cli.NewApp(), outWriter: os.Stdout, errWriter: os.Stderr, longRun: &longRun{}}
	buildTime = buildtime

	// empty command line or 'ais help'
	debug.Func(func() {
		debug.Assert(filepath.Base(args[0]) == cliName, "expecting basename(arg0) '"+cliName+"'")
	})

	emptyCmdline := len(args) == 1 ||
		strings.Contains(args[1], "help") ||
		strings.Contains(args[1], "usage") ||
		args[1] == "-h" ||
		strings.Contains(args[1], fl1n(cli.HelpFlag.GetName()))

	a.init(version, emptyCmdline)

	teb.Init(os.Stdout, gcfg.NoColor)

	if err := errRemovedFlag(args[1:]); err != nil {
		return formatErr(err)
	}

	// run
	if err := a.runOnce(args); err != nil {
		return err
	}
	if !a.longRun.isSet() {
		if emptyCmdline {
			fmt.Println("\nALIASES:")
			fmt.Println(indent1 + gcfg.Aliases.Str(indent1))
		}
		return nil
	}
	a.longRun.iters = 1
	if a.longRun.outFile != nil {
		defer a.longRun.outFile.Close()
	}
	if a.longRun.isForever() {
		return a.runForever(args)
	}
	return a.runN(args)
}

func (a *acli) runOnce(args []string) error {
	err := a.app.Run(args)
	if err == nil {
		return nil
	}
	if isStartingUp(err) {
		fmt.Fprintln(a.app.Writer, "(waiting for cluster to start ...)")
		briefPause(1)
		for range 8 { // retry
			if err = a.app.Run(args); err == nil || !isStartingUp(err) {
				break
			}
			briefPause(1)
		}
	}
	return formatErr(err)
}

func (a *acli) runForever(args []string) error {
	rate := a.longRun.refreshRate
	for {
		time.Sleep(rate)
		printLongRunFooter(a.outWriter, a.longRun.lfooter)
		if err := a.runOnce(args); err != nil {
			return err
		}
		a.longRun.iters++
		a.longRun.mapBegin = a.longRun.mapEnd
		a.longRun.mapEnd = nil
	}
}

func printLongRunFooter(w io.Writer, repeat int) {
	if repeat > 0 {
		fmt.Fprintln(w, fcyan(strings.Repeat("-", repeat)))
	}
}

func (a *acli) runN(args []string) error {
	var delimLen int
	if a.longRun.lfooter > 0 {
		delimLen = 16
	}
	printLongRunFooter(a.outWriter, delimLen)
	for ; a.longRun.iters < a.longRun.count; a.longRun.iters++ {
		time.Sleep(a.longRun.refreshRate)
		if err := a.runOnce(args); err != nil {
			return err
		}
		if a.longRun.iters < a.longRun.count-1 {
			printLongRunFooter(a.outWriter, delimLen)
		}
	}
	return nil
}

func (a *acli) init(version string, emptyCmdline bool) {
	app := a.app

	if gcfg.NoColor {
		fcyan = fmt.Sprint
		fred = fmt.Sprint
		fblue = fmt.Sprint
		fgreen = fmt.Sprint
	} else {
		fcyan = color.New(color.FgHiCyan).SprintFunc()
		fred = color.New(color.FgHiRed).SprintFunc()
		fblue = color.New(color.FgHiBlue).SprintFunc()
		fgreen = color.New(color.FgHiGreen).SprintFunc()
	}

	app.Name = cliName
	app.Usage = "AIS CLI: command-line management utility for AIStore"
	app.Version = version
	app.EnableBashCompletion = true
	app.HideHelp = true

	cli.HelpFlag = &cli.BoolFlag{
		Name:  "help, h",
		Usage: "Show help",
	}
	app.Flags = []cli.Flag{cli.HelpFlag}

	app.CommandNotFound = commandNotFoundHandler
	app.OnUsageError = onUsageErrorHandler
	app.Metadata = map[string]any{metadata: a.longRun}
	app.Writer = a.outWriter
	app.ErrWriter = a.errWriter
	app.Description = cliDescr

	// paginate help via `more`
	if !gcfg.NoMore {
		cli.HelpPrinter = helpMorePrinter
	} else {
		cli.HelpPrinter = helpPrinter
	}

	// custom templates and help coloring
	if !gcfg.NoColor {
		cli.AppHelpTemplate = appColoredHelpTemplate
		cli.CommandHelpTemplate = commandColoredHelpTemplate
		cli.SubcommandHelpTemplate = subcommandColoredHelpTemplate
	} else {
		cli.AppHelpTemplate = appHelpTemplate
		cli.CommandHelpTemplate = commandHelpTemplate
		cli.SubcommandHelpTemplate = subcommandHelpTemplate
		funcColorMap = nil
	}

	a.setupCommands(emptyCmdline)
}

func (a *acli) setupCommands(emptyCmdline bool) {
	app := a.app

	// Note: order of commands below is the order shown in "ais help"
	appendJobSub(&jobCmd)
	app.Commands = []cli.Command{
		bucketCmd,
		objectCmd,
		clusterCmd,
		configCmd,
		etlCmd,
		jobCmd,
		authCmd,
		showCmd,
		helpCommand,
		advancedCmd,
		storageCmd,
		archCmd,
		logCmd,
		tlsCmd,
		showCmdPerformance,
		remClusterCmd,
		mlCmd,
		nbiCmd,
		a.getAliasCmd(),
	}

	// not adding aliases - showing them as part of `ais [--help]`
	if emptyCmdline {
		return
	}

	app.Commands = append(app.Commands, a.initAliases()...)

	setupCommandHelp(app.Commands)
	a.enableSearch()

	// finally, alphabetically
	sort.Slice(app.Commands, func(i, j int) bool {
		return app.Commands[i].Name < app.Commands[j].Name
	})
}

func (a *acli) enableSearch() {
	initSearch(a.app)
	a.app.Commands = append(a.app.Commands, searchCommands...)
}

func setupCommandHelp(commands []cli.Command) {
	helpName := fl1n(cli.HelpFlag.GetName())
	for i := range commands {
		command := &commands[i]

		// Get rid of 'h'/'help' subcommands
		// and add the help flag manually
		command.HideHelp = true
		// (but only if there isn't one already)
		if !hasHelpFlag(command.Flags, helpName) {
			command.Flags = append(command.Flags, cli.HelpFlag)
		}
		command.OnUsageError = onUsageErrorHandler

		// recursively
		setupCommandHelp(command.Subcommands)
	}
}

func hasHelpFlag(commandFlags []cli.Flag, helpName string) bool {
	for _, flag := range commandFlags {
		lst := splitCsv(flag.GetName())
		if slices.Contains(lst, helpName) {
			return true
		}
	}
	return false
}

//
// cli.App error callbacks
//

func commandNotFoundHandler(c *cli.Context, cmd string) {
	if cmd == "version" {
		fmt.Fprintf(c.App.Writer, "version %s (build %s)\n", c.App.Version, buildTime)
		return
	}
	err := commandNotFoundError(c, cmd)
	fmt.Fprint(c.App.ErrWriter, err)
	os.Exit(1)
}

func onUsageErrorHandler(c *cli.Context, err error, _ bool) error {
	if c == nil {
		return err
	}
	return cannotExecuteError(c, err, "")
}

/////////////
// longRun //
/////////////

func (p *longRun) isForever() bool {
	return p.count == countUnlimited
}

func (p *longRun) isSet() bool {
	return p.refreshRate != 0
}

func (p *longRun) init(c *cli.Context, runOnce bool) {
	if flagIsSet(c, refreshFlag) {
		p.refreshRate = parseDurationFlag(c, refreshFlag)
		p.count = countUnlimited // unless counted (below)
	} else if runOnce {
		p.count = 1 // unless --count spec-ed (below)
	}
	if flagIsSet(c, countFlag) {
		p.count = parseIntFlag(c, countFlag)
		if p.count <= 0 {
			n := flprn(countFlag)
			actionWarnf(c, "option '%s=%d' is invalid (must be >= 1). Proceeding with '%s=%d' (default).",
				n, p.count, n, countDefault)
			briefPause(2)
			p.count = countDefault
		}
	}
}

func isLongRun(c *cli.Context) bool {
	params := c.App.Metadata[metadata].(*longRun)
	return params.isSet()
}

func setLongRunParams(c *cli.Context, footer ...int) bool {
	params := c.App.Metadata[metadata].(*longRun)
	if params.isSet() {
		return false
	}
	params.lfooter = 8
	if len(footer) > 0 {
		params.lfooter = footer[0]
	}
	params.init(c, false)
	return true
}

func getLongRunParams(c *cli.Context) *longRun {
	params := c.App.Metadata[metadata].(*longRun)
	if !params.isSet() {
		return nil
	}
	return params
}

func addLongRunOffset(c *cli.Context, off int64) {
	params := c.App.Metadata[metadata].(*longRun)
	if params.isSet() {
		params.offset += off
	}
}

func getLongRunOffset(c *cli.Context) int64 {
	params := c.App.Metadata[metadata].(*longRun)
	return params.offset
}

func setLongRunOutfile(c *cli.Context, file *os.File) {
	params := c.App.Metadata[metadata].(*longRun)
	if params.isSet() {
		params.outFile = file
	}
}

func getLongRunOutfile(c *cli.Context) *os.File {
	params := c.App.Metadata[metadata].(*longRun)
	return params.outFile
}

func exitln(prompt string, err error) {
	fmt.Fprintln(os.Stderr, prompt, err)
	os.Exit(1)
}
