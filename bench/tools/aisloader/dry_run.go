// Package aisloader
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package aisloader

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"

	jsoniter "github.com/json-iterator/go"
)

// dryRunRuntime is the runtime configuration for a workload derived from the parameters
type dryRunRuntime struct {
	Proxy           string  `json:"proxy"`
	BckExists       *bool   `json:"bckExists"`
	NameGetter      *string `json:"nameGetter"`
	DurationSet     bool    `json:"durationSet"`
	StatsBucket     string  `json:"statsBucket"`
	StatsObjectName string  `json:"statsObjectName"`
}

func customSettings(f *flag.FlagSet) string {
	var b strings.Builder
	f.Visit(func(fl *flag.Flag) {
		v := fl.Value.String()
		if v == fl.DefValue {
			return
		}
		// keep multiline values on one line so they cannot introduce the section header
		if strings.ContainsAny(v, "\r\n") {
			v = strconv.Quote(v)
		}
		// tab so "Custom:" header doesn't look like it is a parameter
		fmt.Fprintf(&b, "\t%s: %s\n", fl.Name, v)
	})
	return b.String()
}

func printDryRun(f *flag.FlagSet, p *params, runtime dryRunRuntime, custom string) error {
	config, err := marshalResolvedConfig(f, p, runtime)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "Custom:\n%s\nResolved Configuration:\n", custom)
	_, err = fmt.Printf("%s\n", config)
	return err
}

func marshalResolvedConfig(f *flag.FlagSet, p *params, runtime dryRunRuntime) ([]byte, error) {
	arch, err := p.resolvedArch()
	if err != nil {
		return nil, err
	}
	var bprops *cmn.BpropsToSet
	if p.bPropsStr != "" {
		bprops = bpropsToSet(&p.bProps)
	}
	valueOverrides := map[string]any{
		"bucket":       p.reportBucketURI(),
		"bprops":       bprops,
		"duration":     p.reportDuration(),
		"minsize":      p.minSize,
		"maxsize":      p.maxSize,
		"totalputsize": p.putSizeUpperBound,
		"pctmultipart": cos.Ternary(p.multipartChunks > 0, p.multipartPct, 0),
		"randomname":   useRandomObjName,
		"readlen":      p.readLen,
		"readoff":      cos.Ternary[any](p.readOffRandom, randomReadOff, p.readOff),
		"arch.format":  arch.Mime,
		"arch.minsize": arch.MinSize,
		"arch.maxsize": arch.MaxSize,
	}

	stream := jsoniter.NewStream(jsoniter.Config{IndentionStep: 4}.Froze(), nil, 2048)
	stream.WriteObjectStart()
	f.VisitAll(func(fl *flag.Flag) {
		if isCLIOnly(fl.Name) {
			return
		}
		v, ok := valueOverrides[fl.Name]
		if !ok {
			v = fl.Value.(flag.Getter).Get()
			if d, ok := v.(time.Duration); ok {
				v = d.String()
			}
		}
		stream.WriteObjectField(fl.Name)
		stream.WriteVal(v)
		stream.WriteMore()
	})

	stream.WriteObjectField("runtime")
	stream.WriteVal(runtime)
	stream.WriteObjectEnd()
	return stream.Buffer(), stream.Error
}
