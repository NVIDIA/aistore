// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
// This file provides aliases to frequently used commands that are inside other top level commands.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2021-2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/NVIDIA/aistore/cmd/cli/config"
	"github.com/NVIDIA/aistore/cmd/cli/teb"
	"github.com/NVIDIA/aistore/cmn/cos"

	"github.com/urfave/cli"
)

// NOTE: for built-in aliases, see `DefaultAliasConfig` (cmd/cli/config/config.go)

//
// see also: actionIsHandler
//

const (
	aliasForPrefix = "(alias for "
	aliasForRegex  = `\s+\(alias for ".+"\)`

	invalidAlias = "alias must start with a letter and can only contain letters, numbers, hyphens (-), and underscores (_)"
)

func isAlias(c *cli.Context) bool {
	return strings.Contains(c.Command.Usage, aliasForPrefix)
}

func lastAliasedWord(c *cli.Context) string {
	alias, ok := gcfg.Aliases[c.Command.Name]
	if !ok {
		return ""
	}
	words := strings.Split(alias, " ")
	return words[len(words)-1]
}

func (a *acli) getAliasCmd() cli.Command {
	aliasCmd := cli.Command{
		Name:   commandAlias,
		Usage:  "Manage top-level aliases",
		Action: showAliasHandler,
		Subcommands: []cli.Command{
			{
				Name:   cmdAliasShow,
				Usage:  "Display list of aliases",
				Action: showAliasHandler,
			},
			{
				Name:      cmdAliasRm,
				Usage:     "Remove existing alias",
				ArgsUsage: aliasCmdArgument,
				Action:    rmAliasHandler,
			},
			{
				Name:   cmdAliasReset,
				Usage:  "Reset aliases to default",
				Action: resetAliasHandler,
			},
			{
				Name:      cmdAliasSet,
				Usage:     "Add new or update existing alias",
				ArgsUsage: aliasSetCmdArgument,
				Action:    a.setAliasHandler,
			},
		},
	}
	return aliasCmd
}

// initAliases reads gcfg.Aliases and returns all aliases.
// NOTE: for default alias config, see cmd/cli/config/config.go and `DefaultAliasConfig`
func (a *acli) initAliases() (aliasCmds []cli.Command) {
	for alias, orig := range gcfg.Aliases {
		cmd := a.resolveCmd(orig)

		if cmd != nil {
			aliasCmds = append(aliasCmds, makeAlias(cmd, &mkaliasOpts{newName: alias, aliasFor: orig}))
		}
	}
	return
}

func validateAlias(alias string) (matched bool) {
	matched, _ = regexp.MatchString(`^[a-zA-Z][a-zA-Z0-9_-]*$`, alias)
	return
}

// resolveCmd() traverses the command tree and returns the cli.Command matching `args`
// similar to cli.App.Command(), but looking through subcommands as well.
func (a *acli) resolveCmd(command string) *cli.Command {
	if command == "" {
		return nil
	}
	var (
		app      = a.app
		args     = strings.Split(command, " ")
		toplevel = args[0]
		tlCmd    = app.Command(toplevel)
	)
	if len(args) == 1 {
		return tlCmd
	}

	currCmd := tlCmd
	for _, token := range args[1:] {
		consumed := false
		for i := range currCmd.Subcommands {
			c := &currCmd.Subcommands[i]
			if c.HasName(token) {
				currCmd = c
				consumed = true
				break
			}
		}
		if !consumed {
			return nil
		}
	}
	return currCmd
}

func resetAliasHandler(c *cli.Context) (err error) {
	gcfg.Aliases = config.DefaultAliasConfig
	if err := config.Save(gcfg); err != nil {
		return err
	}

	actionDone(c, "Command aliases reset to all defaults:\n")
	return showAliasHandler(c)
}

// compare w/ AliasConfig.String()
func showAliasHandler(*cli.Context) (err error) {
	b := cos.StrKVs(gcfg.Aliases)
	keys := b.Keys()
	sort.Slice(keys, func(i, j int) bool { return b[keys[i]] < b[keys[j]] })

	aliases := make(nvpairList, 0, len(gcfg.Aliases))
	for _, k := range keys {
		aliases = append(aliases, nvpair{Name: k, Value: gcfg.Aliases[k]})
	}
	return teb.Print(aliases, teb.AliasTemplate)
}

func rmAliasHandler(c *cli.Context) (err error) {
	alias := c.Args().Get(0)
	if alias == "" {
		return missingArgumentsError(c, "alias")
	}
	if _, ok := gcfg.Aliases[alias]; !ok {
		return &errDoesNotExist{what: "alias", name: alias}
	}
	delete(gcfg.Aliases, alias)
	return config.Save(gcfg)
}

func (a *acli) setAliasHandler(c *cli.Context) (err error) {
	alias := c.Args().Get(0)
	if alias == "" {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	if !validateAlias(alias) {
		return errors.New(invalidAlias)
	}

	if c.NArg() < 2 {
		return missingArgumentsError(c, c.Command.ArgsUsage)
	}
	oldCmd, ok := gcfg.Aliases[alias]
	newCmd := ""
	for _, arg := range c.Args().Tail() {
		if newCmd != "" {
			newCmd += " "
		}
		newCmd += arg
	}
	if cmd := a.resolveCmd(newCmd); cmd == nil {
		return fmt.Errorf("%q is not AIS command", newCmd)
	}
	gcfg.Aliases[alias] = newCmd
	if ok {
		fmt.Fprintf(c.App.Writer, "Alias %q new command %q (was: %q)\n", alias, newCmd, oldCmd)
	} else {
		fmt.Fprintf(c.App.Writer, "Aliased %q = %q\n", newCmd, alias)
	}
	return config.Save(gcfg)
}
