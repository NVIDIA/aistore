// Package aisloader
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package aisloader

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/bench/tools/aisloader/namegetter"
	"github.com/NVIDIA/aistore/bench/tools/aisloader/stats/statsd"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/tools/tassert"
)

//
// client -------------------------------------------------------------------
//

// rangeObjSize: verifies the full object size is parsed from 206 and 416 Content-Range headers.
func TestRangeObjSize(t *testing.T) {
	tests := []struct {
		name string
		hdr  string // Content-Range value; empty means header not set
		want int64
	}{
		{name: "206 partial", hdr: "bytes 0-99/1000", want: 1000},
		{name: "206 tail", hdr: "bytes 900-999/1000", want: 1000},
		{name: "416 unsatisfiable", hdr: "bytes */500", want: 500},
		{name: "missing header", want: 0},
		{name: "unknown size", hdr: "bytes 0-99/*", want: 0},
		{name: "malformed", hdr: "garbage", want: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			hdr := http.Header{}
			if test.hdr != "" {
				hdr.Set(cos.HdrContentRange, test.hdr)
			}
			if got := rangeObjSize(hdr); got != test.want {
				t.Fatalf("rangeObjSize(%q) = %d, want %d", test.hdr, got, test.want)
			}
		})
	}
}

//
// config -------------------------------------------------------------------
//

func TestLoadConfig(t *testing.T) {
	missingPath := filepath.Join(t.TempDir(), "missing.yaml")
	tests := []struct {
		name, input string
		args        []string // success cases must end with numworkers=20, from config or CLI
		wantErr     string
		wantArchPct int
	}{
		{name: "empty config", input: "{}", args: []string{"-numworkers=20"}},
		{name: "explicit empty", args: []string{"-config="}, wantErr: "-config requires a nonempty path"},
		{name: "missing file", args: []string{"-config=" + missingPath}, wantErr: "open " + missingPath + ":"},
		{name: "partial config", input: "numworkers: 20"},
		{name: "CLI overrides bad config", input: "numworkers: broken", args: []string{"-numworkers=20"}},
		{name: "invalid duration", input: configYAML("# workload", "duration: broken"), wantErr: `line 2: duration="broken":`},
		{name: "quoted integer", input: "numworkers: '20'"},
		{name: "aliases", input: configYAML("numworkers: &count 20", "arch.pct: *count"), wantArchPct: 20},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, p := newConfigFlags(t)
			path := writeTestConfig(t, test.input)
			args := append([]string{"-config", path}, test.args...)
			err := f.Parse(args)
			if err == nil {
				err = loadConfig(f, p.configPath)
			}
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) {
					t.Fatalf("error = %v, want %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if p.numWorkers != 20 {
				t.Fatalf("workers = %d, want 20", p.numWorkers)
			}
			if p.archParams.pct != test.wantArchPct {
				t.Fatalf("archive percentage = %d, want %d", p.archParams.pct, test.wantArchPct)
			}
		})
	}

	t.Run("Load Sample Config", func(t *testing.T) {
		f, p := newConfigFlags(t)
		if err := f.Parse([]string{"-config", "config.yaml"}); err != nil {
			t.Fatal(err)
		}
		if err := loadConfig(f, p.configPath); err != nil {
			t.Fatal(err)
		}
		f.VisitAll(func(fl *flag.Flag) {
			if fl.Name == "config" {
				return
			}
			if got := fl.Value.String(); got != fl.DefValue {
				t.Errorf("sample %s = %q, want default %q", fl.Name, got, fl.DefValue)
			}
		})
		if p.duration.IsSet || p.cleanUp.IsSet || p.loaderID.IsSet {
			t.Errorf("sample set omitted options: duration=%+v, cleanup=%+v, loaderid=%+v", p.duration, p.cleanUp, p.loaderID)
		}
	})
}

func TestReadConfigRejectsInvalid(t *testing.T) {
	tests := []struct{ name, input, wantErr string }{
		{"unknown key", "unknown: value", "line 1: unknown config key \"unknown\""},
		{"duplicate key", configYAML("ip: null", "ip:"), "line 2: duplicate config key \"ip\""},
		{"scalar document", "value", "config must be a flat YAML mapping"},
		{"nested value", "bucket: [a, b]", "line 1: bucket: config values must be scalars"},
		{"multiple documents", configYAML("{}", "---", "ip: 127.0.0.1"), "config must contain exactly one YAML document"},
		{"cli-only flags", "dry-run: true", "line 1: \"dry-run\" is CLI-only"},
		{"cli-only list-out", "list-out: ais://lists/names.txt", "line 1: \"list-out\" is CLI-only"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f, _ := newConfigFlags(t)
			if _, err := readConfig(strings.NewReader(test.input), f); err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("error = %v, want %q", err, test.wantErr)
			}
		})
	}
}

func TestConfigPresence(t *testing.T) {
	t.Run("Null Leaves Unset", func(t *testing.T) {
		f, p := newConfigFlags(t)
		loadTestConfig(t, f, p, configYAML("duration: null", "cleanup: null"))
		if p.duration.IsSet || p.cleanUp.IsSet {
			t.Fatalf("null set options: duration=%+v, cleanup=%+v", p.duration, p.cleanUp)
		}
		f.Visit(func(fl *flag.Flag) {
			if fl.Name != "config" {
				t.Errorf("null flag %q was marked as supplied", fl.Name)
			}
		})
	})

	for _, test := range []struct {
		value string
		want  time.Duration
	}{
		{"0", 0},
		{"1m", time.Minute},
	} {
		t.Run("Explicit Duration "+test.value, func(t *testing.T) {
			f, p := newConfigFlags(t)
			loadTestConfig(t, f, p, configYAML("duration: "+test.value, "cleanup: false"))
			if !p.duration.IsSet || p.duration.Val != test.want || !p.cleanUp.IsSet || p.cleanUp.Val {
				t.Fatalf("explicit options lost presence: duration=%+v, cleanup=%+v", p.duration, p.cleanUp)
			}
		})
	}
}

func newConfigFlags(t *testing.T) (*flag.FlagSet, *params) {
	t.Helper()
	resetValidationGlobals(t)
	oldCargs, oldProfile, oldPathStyle := cargs, s3Profile, s3UsePathStyle
	oldUsage, oldVersion, oldQuiet := flagUsage, flagVersion, flagQuiet
	t.Cleanup(func() {
		cargs, s3Profile, s3UsePathStyle = oldCargs, oldProfile, oldPathStyle
		flagUsage, flagVersion, flagQuiet = oldUsage, oldVersion, oldQuiet
	})
	f := flag.NewFlagSet("aisloader", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	p := &params{}
	addCmdLine(f, p)
	return f, p
}

func configYAML(lines ...string) string { return strings.Join(lines, "\n") }

func writeTestConfig(t *testing.T, input string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(input), cos.PermRWR); err != nil {
		t.Fatal(err)
	}
	return path
}

func loadTestConfig(t *testing.T, f *flag.FlagSet, p *params, input string) {
	t.Helper()
	if err := f.Parse([]string{"-config", writeTestConfig(t, input)}); err != nil {
		t.Fatal(err)
	}
	if err := loadConfig(f, p.configPath); err != nil {
		t.Fatal(err)
	}
}

//
// params -------------------------------------------------------------------
//

// (*params).validate: verifies representative valid settings and incompatible combinations.
func TestParamsValidate(t *testing.T) {
	newValidParams := func() *params {
		return &params{
			bucketParams: bucketParams{
				bck: cmn.Bck{Provider: apc.AIS},
			},
			workloadParams: workloadParams{
				duration:   DurationExt{Val: time.Minute},
				putPct:     50,
				numWorkers: 10,
			},
			readParams: readParams{
				evictBatchSize: 1000,
			},
			sizeCksumParams: sizeCksumParams{
				minSize:   cos.KiB,
				maxSize:   cos.MiB,
				cksumType: cos.ChecksumOneXxh,
			},
			loaderParams: loaderParams{
				loaderID: StringExt{Val: "0"},
			},
		}
	}

	tests := []struct {
		name    string
		mutate  func(*params)
		wantErr string
		check   func(*testing.T, *params)
	}{
		{name: "valid"},
		{
			name: "file list object ignores skiplist",
			mutate: func(p *params) {
				p.fileListObj = "ais://lists/objects.txt"
				p.skipList = true
			},
			check: func(t *testing.T, p *params) {
				if p.skipList {
					t.Fatal("validate() must clear skipList when fileListObj is specified")
				}
			},
		},
		{
			name: "file list object with direct S3",
			mutate: func(p *params) {
				s3Endpoint = "http://localhost:9000"
				p.fileListObj = "s3://lists/objects.txt"
			},
			wantErr: "'-filelist-obj' with direct S3 access is not supported yet",
		},
		{
			name: "file list exclusive with file list obj",
			mutate: func(p *params) {
				p.fileListObj = "ais://lists/objects.txt"
				p.fileList = "/some/filelist.txt"
			},
			wantErr: "'-filelist' and '-filelist-obj' are mutually exclusive",
		},
		{
			name: "loaderid equal to loadernum",
			mutate: func(p *params) {
				p.loaderID, p.loaderCnt = StringExt{IsSet: true, Val: "4"}, 4
			},
			wantErr: "loaderid has to be smaller than loadernum",
		},
		{
			name: "split reads",
			mutate: func(p *params) {
				p.loaderID, p.loaderCnt, p.splitReads = StringExt{IsSet: true, Val: "3"}, 4, true
			},
			check: func(t *testing.T, p *params) {
				if p.loaderIdx != 3 {
					t.Fatalf("expected loaderIdx 3 (parsed '-loaderid'), got %d", p.loaderIdx)
				}
			},
		},
		{
			name: "split reads without loaderid",
			mutate: func(p *params) {
				p.loaderCnt, p.splitReads = 4, true
			},
			wantErr: "'-split-reads' requires both '-loaderid' and '-loadernum'",
		},
		{
			name: "split reads without loadernum",
			mutate: func(p *params) {
				p.loaderID, p.splitReads = StringExt{IsSet: true, Val: "0"}, true
			},
			wantErr: "'-split-reads' requires both '-loaderid' and '-loadernum'",
		},
		{
			name: "split reads with 100% PUT",
			mutate: func(p *params) {
				p.loaderID, p.loaderCnt, p.splitReads = StringExt{IsSet: true, Val: "0"}, 4, true
				p.putPct = 100
			},
			wantErr: "'-split-reads' requires a workload that reads",
		},
		{
			name: "zero workers",
			mutate: func(p *params) {
				p.numWorkers = 0
			},
			wantErr: "numworkers 0",
		},
		{
			name: "negative workers",
			mutate: func(p *params) {
				p.numWorkers = -1
			},
			wantErr: "numworkers -1",
		},
		{
			name: "size range",
			mutate: func(p *params) {
				p.minSize, p.maxSize = cos.MiB, cos.KiB
			},
			wantErr: "min and max size",
		},
		{
			name:    "PUT percentage",
			mutate:  func(p *params) { p.putPct = 101 },
			wantErr: "PUT percent 101",
		},
		{
			name:    "update percentage",
			mutate:  func(p *params) { p.updateExistingPct = -1 },
			wantErr: "invalid -1 percentage",
		},
		{
			name:    "multipart chunks",
			mutate:  func(p *params) { p.multipartChunks = -1 },
			wantErr: "multipart-chunks -1",
		},
		{
			name:    "multipart percentage",
			mutate:  func(p *params) { p.multipartPct = 101 },
			wantErr: "pctmultipart 101",
		},
		{
			name: "MPD stream with PUT",
			mutate: func(p *params) {
				p.mpdStreamPct = 10
			},
			wantErr: "cannot combine pctmpdstream 10 with pctput 50",
		},
		{
			name: "GetBatch with checksum verification",
			mutate: func(p *params) {
				p.getBatchSize = 16
				p.verifyHash = true
			},
			wantErr: "'--get-batchsize' cannot be used with verifyhash",
		},
		{
			name:    "GetBatch size",
			mutate:  func(p *params) { p.getBatchSize = 1001 },
			wantErr: "value 1001 (must be 1-1000)",
		},
		{
			name: "random read offset",
			mutate: func(p *params) {
				p.readOffRandom = true
				p.readLen = cos.KiB
			},
		},
		{
			name:    "random read offset without read length",
			mutate:  func(p *params) { p.readOffRandom = true },
			wantErr: "'-readoff=random' requires '-readlen' > 0",
		},
		{
			name: "random read offset with file list",
			mutate: func(p *params) {
				p.readOffRandom = true
				p.readLen = cos.KiB
				p.fileList = "/some/filelist.txt"
			},
			wantErr: "'-readoff=random' with '-filelist' or '-filelist-obj' is not supported yet",
		},
		{
			name: "random read offset with archive listing",
			mutate: func(p *params) {
				p.readOffRandom = true
				p.readLen = cos.KiB
				p.archParams.list = true
			},
			wantErr: "'-readoff=random' cannot be used with archive options",
		},
		{
			name: "random read offset with multipart download stream",
			mutate: func(p *params) {
				p.readOffRandom = true
				p.readLen = cos.KiB
				p.putPct = 0
				p.mpdStreamPct = 10
			},
			wantErr: "'-readoff=random' and '-pctmpdstream' are mutually exclusive",
		},
		{
			name: "random read offset with update existing",
			mutate: func(p *params) {
				p.readOffRandom = true
				p.readLen = cos.KiB
				p.updateExistingPct = 10
			},
			wantErr: "'-readoff=random' and '-pctupdate' are mutually exclusive",
		},
		{
			name: "random read offset ignored with 100% PUT",
			mutate: func(p *params) {
				p.readOffRandom = true
				p.readLen = cos.KiB
				p.putPct = 100
			},
			check: func(t *testing.T, p *params) {
				if p.readOffRandom {
					t.Fatal("validate() must clear readOffRandom for 100% PUT workloads")
				}
			},
		},
		{
			name:    "negative stats interval",
			mutate:  func(p *params) { p.statsShowInterval = -1 },
			wantErr: "stats show interval -1",
		},
		{
			name: "statistics object direct S3",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://results/stats.json"
				s3Endpoint = "http://localhost:9000"
			},
			wantErr: "'-stats-output-obj' with direct S3 access",
		},
		{
			name: "reject remote AIS statistics destination UUID",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://@Abcd12345/results/stats.json"
			},
			wantErr: "supports only local AIS buckets",
		},
		{
			name: "reject cloud statistics destination",
			mutate: func(p *params) {
				p.statsOutputObj = "s3://results/stats.json"
			},
			wantErr: "supports only local AIS buckets",
		},
		{
			name: "reject cleanup when stats use bucket URI",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://workload/stats.json"
				p.bck.Name = "ais://workload"
				p.cleanUp.Val = true
			},
			wantErr: "cannot target the benchmark bucket with '-cleanup=true'",
		},
		{
			name: "reject cleanup when stats use bucket name and provider",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://workload/stats.json"
				p.bck.Name, p.bck.Provider = "workload", apc.AIS
				p.cleanUp.Val = true
			},
			wantErr: "cannot target the benchmark bucket with '-cleanup=true'",
		},
		{
			name: "allow cleanup when stats use a different bucket",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://results/stats"
				p.bck.Name, p.bck.Provider = "workload", apc.AIS
				p.cleanUp.Val = true
			},
		},
		{
			name: "allow same statistics bucket without cleanup",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://workload/stats.json"
				p.bck.Name = "ais://workload"
			},
		},
		{
			name: "allow cleanup with same name in remote AIS UUID",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://workload/stats.json"
				p.bck.Name = "ais://@Abcd12345/workload"
				p.cleanUp.Val = true
			},
		},
		{
			name: "allow cleanup with same name in cloud provider",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://workload/stats.json"
				p.bck.Name = "s3://workload"
				p.cleanUp.Val = true
			},
		},
		{
			name: "allow cleanup with same name in different local namespace",
			mutate: func(p *params) {
				p.statsOutputObj = "ais://workload/stats.json"
				p.bck.Name = "ais://#tenant/workload"
				p.cleanUp.Val = true
			},
		},
		{
			name:    "reject no workload",
			mutate:  func(p *params) { p.duration.Val = 0 },
			wantErr: "no workload specified",
		},
		{
			name: "allow zero duration with total PUT size",
			mutate: func(p *params) {
				p.duration.Val = 0
				p.putSizeUpperBound = cos.MiB
			},
		},
		{
			name: "allow zero duration with epochs",
			mutate: func(p *params) {
				p.duration.Val = 0
				p.numEpochs = 1
				p.putPct = 0
			},
		},
		{
			name: "epochs with 100% PUT",
			mutate: func(p *params) {
				p.duration.Val = 0
				p.numEpochs = 1
				p.putPct = 75
			},
			wantErr: "cannot combine epochs flag with pctput 75 (epochs require a read-only workload)",
		},
		{
			name: "epochs with update existing",
			mutate: func(p *params) {
				p.numEpochs = 1
				p.putPct = 0
				p.updateExistingPct = 10
			},
			wantErr: "cannot combine epochs flag with pctupdate 10 (epochs require a read-only workload)",
		},
		{
			name: "allow zero duration with stoppable",
			mutate: func(p *params) {
				p.duration.Val = 0
				p.stoppable = true
			},
		},
		{
			name: "allow get loader ID with no workload",
			mutate: func(p *params) {
				p.duration.Val = 0
				p.getLoaderID = true
			},
		},
		{
			name:    "empty loader ID",
			mutate:  func(p *params) { p.loaderID = StringExt{IsSet: true} },
			wantErr: "loaderID can't be empty",
		},
		{
			name:    "too many virtual directories",
			mutate:  func(p *params) { p.numVirtDirs = 100_000 },
			wantErr: "'--num-subdirs' (100000)",
		},
		{
			name: "direct S3 with random proxy",
			mutate: func(p *params) {
				s3Endpoint = "http://localhost:9000"
				p.randomProxy = true
			},
			wantErr: "'-s3endpoint' and '-randomproxy' are mutually exclusive",
		},
		{
			name: "allow cleanup with updates",
			mutate: func(p *params) {
				p.cleanUp = BoolExt{IsSet: true, Val: true}
				p.updateExistingPct = 10
			},
		},
		{
			name: "reject cleanup with zero evict batch size",
			mutate: func(p *params) {
				p.cleanUp = BoolExt{IsSet: true, Val: true}
				p.evictBatchSize = 0
			},
			wantErr: "invalid option: evict-batchsize 0 (must be > 0 with '-cleanup=true')",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetValidationGlobals(t)

			p := newValidParams()
			if test.mutate != nil {
				test.mutate(p)
			}

			err := p.validate()
			if test.wantErr == "" {
				if err != nil {
					t.Fatalf("validate() unexpected error: %v", err)
				}
				if test.check != nil {
					test.check(t, p)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("validate() error = %v, expected substring %q", err, test.wantErr)
			}
		})
	}
}

func TestValidateListOut(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*params)
		wantErr string
		check   func(*testing.T, *params)
	}{
		{
			name: "valid",
			check: func(t *testing.T, p *params) {
				if p.bck.Name != "workload" || p.bck.Provider != apc.AIS {
					t.Fatalf("expected '-bucket' resolved to ais://workload, got %s", p.bck.String())
				}
				if p.listOutBck.Name != "lists" || p.listOutObjName != "names.txt" {
					t.Fatalf("expected '-list-out' resolved to ais://lists/names.txt, got %s", p.listOutBck.Cname(p.listOutObjName))
				}
			},
		},
		{
			// a list step that shares the benchmark run's config
			name: "ignore benchmark run options",
			mutate: func(p *params) {
				p.splitReads = true
				p.loaderCnt = 4
				p.duration.Val = 0
				p.putPct = 100
			},
		},
		{
			name:    "require bucket",
			mutate:  func(p *params) { p.bck.Name = "" },
			wantErr: "'-list-out' requires '-bucket'",
		},
		{
			name:    "reject invalid list-out URI",
			mutate:  func(p *params) { p.listOut = "ais://lists" },
			wantErr: "invalid '-list-out=ais://lists'",
		},
		{
			name:    "reject filelist",
			mutate:  func(p *params) { p.fileList = "names.txt" },
			wantErr: "'-list-out' cannot be combined with '-filelist' or '-filelist-obj'",
		},
		{
			name:    "reject filelist-obj",
			mutate:  func(p *params) { p.fileListObj = "ais://lists/names-2.txt" },
			wantErr: "'-list-out' cannot be combined with '-filelist' or '-filelist-obj'",
		},
		{
			name:    "reject direct S3",
			mutate:  func(_ *params) { s3Endpoint = "http://localhost:9000" },
			wantErr: "'-list-out' with direct S3 access is not supported",
		},
		{
			name:    "reject dry-run",
			mutate:  func(p *params) { p.dryRun = true },
			wantErr: "'-list-out' cannot be combined with '-dry-run'",
		},
		{
			name:    "reject getloaderid",
			mutate:  func(p *params) { p.getLoaderID = true },
			wantErr: "'-list-out' cannot be combined with '-getloaderid'",
		},
		{
			name:    "reject cached for local bucket",
			mutate:  func(p *params) { p.cached = true },
			wantErr: "applies to remote buckets only",
		},
		{
			name:    "reject nbi for local bucket",
			mutate:  func(p *params) { p.useNBI = true },
			wantErr: "--nbi option applies to remote buckets only",
		},
		{
			name: "allow nbi for remote bucket",
			mutate: func(p *params) {
				p.bck.Name = "s3://workload"
				p.useNBI = true
			},
		},
		{
			name:   "clean subdir",
			mutate: func(p *params) { p.subDir = "a/b/" },
			check: func(t *testing.T, p *params) {
				if p.subDir != "a/b" {
					t.Fatalf("expected subdir %q, got %q", "a/b", p.subDir)
				}
			},
		},
		{
			name:    "reject absolute subdir",
			mutate:  func(p *params) { p.subDir = "/a" },
			wantErr: "object name prefix can't start with /",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resetValidationGlobals(t)

			p := &params{
				bucketParams: bucketParams{bck: cmn.Bck{Name: "ais://workload", Provider: apc.AIS}},
				workloadParams: workloadParams{
					duration: DurationExt{Val: time.Minute},
					putPct:   50,
				},
			}
			p.listOut = "ais://lists/names.txt"
			if test.mutate != nil {
				test.mutate(p)
			}

			err := p.validateListOut()
			if test.wantErr == "" {
				if err != nil {
					t.Fatalf("validateListOut() unexpected error: %v", err)
				}
				if test.check != nil {
					test.check(t, p)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("validateListOut() error = %v, expected substring %q", err, test.wantErr)
			}
		})
	}
}

func TestRepeatableNameFlags(t *testing.T) {
	tests := []struct {
		name            string
		seed            int64
		loaderCnt       uint64
		loaderIDHashLen uint
		randomObjName   bool
		want            []string
	}{
		{name: "automatic seed", randomObjName: true},
		{name: "explicit seed", randomObjName: true, seed: 1, want: []string{"-seed"}},
		{name: "counter names", want: []string{"-randomname=false"}},
		{name: "loader count", randomObjName: true, loaderCnt: 2, want: []string{"-loadernum"}},
		{name: "loader hash", randomObjName: true, loaderIDHashLen: 8, want: []string{"-loaderidhashlen"}},
		{
			name: "loader count and seed", randomObjName: true, loaderCnt: 2, seed: 1,
			want: []string{"-loadernum", "-seed"},
		},
		{
			name: "counter names and loader hash", loaderIDHashLen: 8,
			want: []string{"-randomname=false", "-loaderidhashlen"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p := &params{
				workloadParams: workloadParams{putPct: 50, seed: test.seed},
				namingParams:   namingParams{randomObjName: test.randomObjName},
				loaderParams:   loaderParams{loaderCnt: test.loaderCnt, loaderIDHashLen: test.loaderIDHashLen},
			}
			if got := p.repeatableNameFlags(); !slices.Equal(got, test.want) {
				t.Fatalf("repeatableNameFlags() = %v, want %v", got, test.want)
			}
			p.putPct = 0
			if got := p.repeatableNameFlags(); len(got) != 0 {
				t.Fatalf("repeatableNameFlags() without PUTs = %v, want no flags", got)
			}
		})
	}
}

func resetValidationGlobals(t *testing.T) {
	t.Helper()

	oldS3Endpoint, oldIP, oldPort := s3Endpoint, ip, port
	oldRandomNames := useRandomObjName
	oldSuffixLen, oldSuffixID := suffixIDMaskLen, suffixID
	oldETLSpec := etlInitSpec

	s3Endpoint = ""
	ip = defaultClusterIP
	port = "8080"
	useRandomObjName = false
	suffixIDMaskLen, suffixID = 0, 0
	etlInitSpec = nil

	t.Cleanup(func() {
		s3Endpoint, ip, port = oldS3Endpoint, oldIP, oldPort
		useRandomObjName = oldRandomNames
		suffixIDMaskLen, suffixID = oldSuffixLen, oldSuffixID
		etlInitSpec = oldETLSpec
	})
}

//
// run ----------------------------------------------------------------------
//

// newNameGetter: verifies workload settings select the expected name-getter strategy.
func TestNewNameGetter(t *testing.T) {
	tests := []struct {
		name        string
		nameCount   int
		putPct      int
		threshold   uint
		expected    any
		isPermBased bool
	}{
		{
			name:      "mixed workload",
			putPct:    10,
			threshold: 100,
			expected:  &namegetter.Random{},
		},
		{
			name:        "read-only with count at or below permShuffleMax",
			threshold:   100,
			expected:    &namegetter.PermShuffle{},
			isPermBased: true,
		},
		{
			name:        "read-only with count above permShuffleMax",
			threshold:   namegetter.AffineMinN - 1,
			expected:    &namegetter.PermAffinePrime{},
			isPermBased: true,
		},
		{
			name:        "read-only with count above permShuffleMax but not above AffineMinN",
			nameCount:   namegetter.AffineMinN,
			expected:    &namegetter.PermShuffle{},
			isPermBased: true,
		},
	}

	oldRunParams := runParams
	t.Cleanup(func() { runParams = oldRunParams })

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			nameCount := test.nameCount
			if nameCount == 0 {
				nameCount = namegetter.AffineMinN + 1
			}
			runParams = &params{
				workloadParams: workloadParams{
					putPct:         test.putPct,
					permShuffleMax: test.threshold,
				},
			}

			actual, isPermBased := newNameGetter(make([]string, nameCount))
			if reflect.TypeOf(actual) != reflect.TypeOf(test.expected) {
				t.Fatalf("newNameGetter() type = %T, expected %T", actual, test.expected)
			}
			if isPermBased != test.isPermBased {
				t.Fatalf("newNameGetter() isPermBased = %t, expected %t", isPermBased, test.isPermBased)
			}
		})
	}
}

// TestMultipartStatsJSON verifies successes and failures survive JSON serialization
// independently of regular PUT statistics.
func TestMultipartStatsJSON(t *testing.T) {
	s := newStats(time.Now())
	s.put.Add(128, time.Millisecond)
	s.putMPU.Add(1024, time.Millisecond)
	s.putMPU.Add(2048, time.Millisecond)
	s.putMPU.AddErr()
	var output bytes.Buffer
	writeStatsJSON(&output, &s, false)
	var report map[string]jsonStats
	if err := json.Unmarshal(output.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	mpu, ok := report["put_multipart"]
	if !ok || mpu.Cnt != 2 || mpu.Bytes != 3072 || mpu.Errs != 1 {
		t.Fatalf("multipart statistics missing or incorrect: %s", output.Bytes())
	}
	put := report["put"]
	if put.Cnt != 1 || put.Bytes != 128 || put.Errs != 0 {
		t.Fatalf("regular PUT statistics changed: %s", output.Bytes())
	}
}

func TestObjNamesFromList(t *testing.T) {
	// covers blank lines, surrounding whitespace, names with spaces/tabs, and preserved ordering
	input := "\n  data/first.bin  \r\n \t \ninvalid name\n\tdata/second.tar\t\ninvalid\tname\ndata/first.bin"
	want := []string{"data/first.bin", "data/second.tar", "data/first.bin"}
	names, err := objNamesFromList(strings.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, want) {
		t.Fatalf("objNamesFromList() = %q, expected %q", names, want)
	}
}

// loaderShare: verifies every loader gets names, every name goes to exactly one loader,
// all files in a shard go to the same loader, and each share counts only its own files inside shards.
func TestLoaderShare(t *testing.T) {
	const numObjs, numArchive, loaderCnt = 1000, 100, 4
	objList := make([]string, 0, numObjs)
	for i := range numObjs {
		name := fmt.Sprintf("data/obj-%d", i)
		if i < numArchive {
			name = encodeArchName(fmt.Sprintf("data/shard-%d.tar", i%25), fmt.Sprintf("file-%d.txt", i))
		}
		objList = append(objList, name)
	}

	var (
		owned      = make([]string, 0, numObjs)
		fcnt       int                   // count of files inside shards
		shardOwner = map[string]uint64{} // shard name => loaderid
	)
	for id := range uint64(loaderCnt) {
		share, n := loaderShare(objList, id, loaderCnt)
		if len(share) == 0 {
			t.Fatalf("loaderid %d of loadernum %d owns no names", id, loaderCnt)
		}
		for _, name := range share {
			if shard, archpath := decodeArchName(name); archpath != "" {
				if owner, ok := shardOwner[shard]; ok && owner != id {
					t.Fatalf("shard %q split across loaderid %d and %d", shard, owner, id)
				}
				shardOwner[shard] = id
			}
		}
		owned = append(owned, share...)
		fcnt += n
	}
	want := slices.Clone(objList)
	slices.Sort(want)
	slices.Sort(owned)
	if !slices.Equal(owned, want) {
		t.Fatalf("shares hold %d names, expected each of the %d names exactly once", len(owned), numObjs)
	}
	if fcnt != numArchive {
		t.Fatalf("shares count %d files inside shards, expected %d", fcnt, numArchive)
	}
}

//
// stats output -------------------------------------------------------------
//

func TestStatsOutputCloseAndUpload(t *testing.T) {
	const stats = "test benchmark stats\n"
	for _, test := range []struct {
		name   string
		status int
	}{
		{name: "success", status: http.StatusOK},
		{name: "failure", status: http.StatusInternalServerError},
	} {
		t.Run(test.name, func(t *testing.T) {
			file, err := os.CreateTemp(t.TempDir(), "stats-*")
			tassert.CheckFatal(t, err)
			defer file.Close()
			_, err = file.WriteString(stats)
			tassert.CheckFatal(t, err)
			output := &statsOutput{
				file:     file,
				filePath: file.Name(),
				isTmp:    true,
				bck:      cmn.Bck{Name: "results", Provider: apc.AIS},
				objName:  "stats.txt",
			}

			var received atomic.Bool // test runs concurrently
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received.Store(true)
				data, err := io.ReadAll(r.Body)
				tassert.CheckError(t, err)
				tassert.Errorf(t, string(data) == stats, "received data = %q", data)
				w.WriteHeader(test.status)
			}))
			defer server.Close()

			err = output.closeAndUpload(api.BaseParams{Client: server.Client(), URL: server.URL})
			if test.status == http.StatusOK {
				tassert.CheckFatal(t, err)
			} else {
				tassert.Fatalf(t, err != nil && strings.Contains(err.Error(), file.Name()), "missing recovery path: %v", err)
			}
			tassert.Fatal(t, received.Load(), "upload did not reach the server")
			tassert.CheckFatal(t, output.closeAndRemoveTemp()) // deferred cleanup

			data, err := os.ReadFile(file.Name())
			if test.status == http.StatusOK {
				tassert.Fatalf(t, os.IsNotExist(err), "temporary file remains: %v", err)
			} else {
				tassert.CheckFatal(t, err)
				tassert.Fatalf(t, string(data) == stats, "retained data = %q", data)
			}
		})
	}
}

func TestStatsOutputCloseAndRetain(t *testing.T) {
	const stats = "incomplete benchmark stats"
	file, err := os.CreateTemp(t.TempDir(), "stats-*")
	tassert.CheckFatal(t, err)
	defer file.Close()
	_, err = file.WriteString(stats)
	tassert.CheckFatal(t, err)

	output := statsOutput{file: file, filePath: file.Name(), isTmp: true}
	err = output.closeAndRetain(io.ErrShortWrite)
	tassert.Fatalf(t, errors.Is(err, io.ErrShortWrite), "expected write error: %v", err)
	tassert.Fatalf(t, strings.Contains(err.Error(), file.Name()), "missing recovery path: %v", err)
	tassert.CheckFatal(t, output.closeAndRemoveTemp()) // deferred cleanup

	data, err := os.ReadFile(file.Name())
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(data) == stats, "retained data = %q", data)
}

// showIntervalStats and finalizeStats with a failing writer from openStatsOutput.
func TestStatsOutputBufferedWrites(t *testing.T) {
	oldRunParams, oldStatsdC := runParams, statsdC
	oldAccumulated, oldInterval := accumulatedStats, intervalStats
	t.Cleanup(func() {
		runParams, statsdC = oldRunParams, oldStatsdC
		accumulatedStats, intervalStats = oldAccumulated, oldInterval
	})

	statsdC = &statsd.Client{}

	newOutput := func(t *testing.T, jsonFormat bool) *statsOutput {
		t.Helper()
		runParams = &params{statsParams: statsParams{
			jsonFormat:  jsonFormat,
			statsOutput: filepath.Join(t.TempDir(), "stats"),
		}}
		output, err := runParams.openStatsOutput()
		tassert.CheckFatal(t, err)
		t.Cleanup(func() { tassert.CheckError(t, output.close()) })
		now := time.Now()
		accumulatedStats, intervalStats = newStats(now), newStats(now)
		return output
	}

	t.Run("Write Error During Interval", func(t *testing.T) {
		output := newOutput(t, false)
		tassert.CheckFatal(t, output.close()) // early close before writing interval stats
		intervalStats.put.Add(1024, time.Millisecond)
		showIntervalStats(output.writer)
		intervalErr := output.writer.Flush()
		tassert.Fatalf(t, errors.Is(intervalErr, os.ErrClosed), "interval flush returned %v", intervalErr)

		intervalStats.put.Add(1024, time.Millisecond)
		finalizeStats(output.writer)
		err := output.writer.Flush()
		tassert.Fatalf(t, err == intervalErr, "final flush lost the interval error: %v", err)
		tassert.Fatalf(t, accumulatedStats.put.Total() == 2, "PUT total = %d", accumulatedStats.put.Total())
	})

	t.Run("Write Error During Finalization", func(t *testing.T) {
		output := newOutput(t, true)
		intervalStats.put.Add(1024, time.Millisecond)
		showIntervalStats(output.writer)
		tassert.CheckFatal(t, output.writer.Flush())
		tassert.CheckFatal(t, output.close()) // early close before writing final stats

		intervalStats.put.Add(1024, time.Millisecond)
		finalizeStats(output.writer)
		err := output.writer.Flush()
		tassert.Fatalf(t, errors.Is(err, os.ErrClosed), "final flush returned %v", err)
		tassert.Fatalf(t, accumulatedStats.put.Total() == 2, "PUT total = %d", accumulatedStats.put.Total())
	})
}

//
// work ---------------------------------------------------------------------
//

func TestPostNewWorkOrderEpochs(t *testing.T) {
	oldParams, oldGetter, oldWorkCh := runParams, objnameGetter, workCh
	oldPosted, oldTotal := epochReadsPosted, totalWOs
	oldGet, oldBatch, oldMpd := getPending, getBatchPending, mpdStreamPending
	t.Cleanup(func() {
		runParams, objnameGetter, workCh = oldParams, oldGetter, oldWorkCh
		epochReadsPosted, totalWOs = oldPosted, oldTotal
		getPending, getBatchPending, mpdStreamPending = oldGet, oldBatch, oldMpd
	})

	names := []string{"a", "b", "c", "d"}
	runParams = &params{workloadParams: workloadParams{numEpochs: 1}}
	runParams.epochReadLimit = int64(runParams.numEpochs) * int64(len(names))

	objnameGetter = &namegetter.PermShuffle{}
	workCh = make(chan *workOrder, 1)

	for _, test := range []struct {
		name                  string
		op, batchSize, mpdPct int
		want                  []int
	}{
		{name: "GET", op: opGet, want: []int{1, 1, 1, 1}},
		{name: "MPD stream", op: opGetMpdStream, mpdPct: 100, want: []int{1, 1, 1, 1}},
		{name: "GetBatch with full batches", op: opGetBatch, batchSize: 2, want: []int{2, 2}},
		{name: "GetBatch with remainder", op: opGetBatch, batchSize: 3, want: []int{3, 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			runParams.getBatchSize = test.batchSize
			runParams.mpdStreamPct = test.mpdPct
			objnameGetter.Init(names, cos.NowRand())
			epochReadsPosted = 0 // postNewWorkOrder increments this counter.

			for i, want := range test.want {
				before := epochReadsPosted
				tassert.CheckFatal(t, postNewWorkOrder())
				wo := <-workCh
				defer freeWO(wo)
				tassert.Fatalf(t, wo.op == test.op, "operation = %d, want %d", wo.op, test.op)
				if wo.op == opGetBatch {
					got := len(wo.moss.In)
					tassert.Fatalf(t, got == want, "batch %d: got %d objects, want %d", i, got, want)
				}
				posted := epochReadsPosted - before
				tassert.Fatalf(t, posted == int64(want), "batch %d: posted %d reads, want %d", i, posted, want)
			}
			tassert.Fatalf(t, epochReadsPosted == runParams.epochReadLimit,
				"total reads: got %d, want %d", epochReadsPosted, runParams.epochReadLimit)
		})
	}
}

// shouldUsePercentage: verifies percentages outside the open interval (0, 100)
// short-circuit without consulting the hashed selection.
func TestShouldUsePercentage(t *testing.T) {
	for _, pct := range []int{-1, 0} {
		if shouldUsePercentage(pct) {
			t.Fatalf("shouldUsePercentage(%d) returned true", pct)
		}
	}
	for _, pct := range []int{100, 101} {
		if !shouldUsePercentage(pct) {
			t.Fatalf("shouldUsePercentage(%d) returned false", pct)
		}
	}
}

// encodeArchName/decodeArchName: verifies object and archive paths survive a round trip.
func TestArchiveNameRoundTrip(t *testing.T) {
	tests := []struct {
		name     string
		objName  string
		archPath string
	}{
		{name: "object only", objName: "object"},
		{name: "archive member", objName: "shards/data.tar", archPath: "images/001.jpg"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			encoded := encodeArchName(test.objName, test.archPath)
			objName, archPath := decodeArchName(encoded)
			if objName != test.objName || archPath != test.archPath {
				t.Fatalf("round trip = (%q, %q), expected (%q, %q)",
					objName, archPath, test.objName, test.archPath)
			}
		})
	}
}

// newGetWorkOrder: with '-readoff=random', objects not larger than readlen are read from offset 0;
// larger objects get offsets in [0, size-readlen] that are not always 0.
func TestNewGetWorkOrderRandReadOff(t *testing.T) {
	const readLen = cos.KiB
	oldParams, oldRnd, oldSizes, oldGetter := runParams, readOffRnd, objSizes, objnameGetter
	t.Cleanup(func() {
		runParams, readOffRnd, objSizes, objnameGetter = oldParams, oldRnd, oldSizes, oldGetter
	})
	runParams = &params{readParams: readParams{readOffRandom: true, readLen: readLen}}
	readOffRnd = cos.NowRand()
	objSizes = map[string]int64{"smaller": readLen / 2, "equal": readLen, "larger": 4 * readLen}
	objnameGetter = &namegetter.Random{}
	objnameGetter.Init([]string{"smaller", "equal", "larger"}, cos.NowRand())

	var nonZero bool
	for range 100 {
		wo, err := newGetWorkOrder(opGet)
		if err != nil {
			t.Fatal(err)
		}
		size := objSizes[wo.objName]
		switch {
		case size <= readLen:
			if wo.readOff != 0 {
				t.Fatalf("%s (size %d): offset %d, expected 0", wo.objName, size, wo.readOff)
			}
		case wo.readOff < 0 || wo.readOff > size-readLen:
			t.Fatalf("%s (size %d): offset %d out of range [0, %d]", wo.objName, size, wo.readOff, size-readLen)
		case wo.readOff > 0:
			nonZero = true
		}
		freeWO(wo)
	}
	if !nonZero {
		t.Fatal("expected at least one non-zero offset for objects larger than readlen")
	}
}
