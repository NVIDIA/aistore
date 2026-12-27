// Package cmn provides common types and utilities for AIStore.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cmn

import (
	"errors"
	"io"
	"io/fs"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/tools/tassert"

	jsoniter "github.com/json-iterator/go"
)

//
// config -------------------------------------------------------------------
//

// transport.rx_timeout: zero derives at use, explicit values must cover a healthy idle request
func TestTransportRxTimeout(t *testing.T) {
	tests := []struct {
		name     string
		rx       time.Duration
		sendFile time.Duration
		wantErr  bool
		want     time.Duration
	}{
		{name: "derived: send_file_time", sendFile: 5 * time.Minute, want: 7*time.Minute + 30*time.Second}, // 1.5*5m
		{name: "derived: idle term", sendFile: time.Second, want: 15 * time.Second},                        // 1.5*(2*4s + 2s)
		{name: "negative", rx: -time.Second, wantErr: true},
		{name: "too small", rx: 15 * time.Second, wantErr: true}, // 2/3*15s == 2*4s + 2s
		{name: "smallest", rx: 16 * time.Second, sendFile: time.Minute, want: 16 * time.Second},
		{name: "effectively off", rx: time.Hour, sendFile: time.Minute, want: time.Hour},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := TransportConf{RxTimeout: cos.Duration(test.rx)} // default idle_teardown (4s)
			err := c.Validate()
			if test.wantErr {
				if err == nil {
					t.Fatalf("expected error for rx_timeout %v", test.rx)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.RxTimeout.D() != test.rx {
				t.Fatalf("validate changed rx_timeout: %v", c.RxTimeout)
			}
			if got := c.rxTimeout(test.sendFile); got != test.want {
				t.Fatalf("rx timeout %v, want %v", got, test.want)
			}
		})
	}
}

//
// prune defaults -----------------------------------------------------------
//

// The authoritative set of ClusterConfig sections participating in sparse
// persistence. Adding a pointerized section does not implicitly join this set:
// it must implement defaultOmittable and be listed here.
var expectedOmittable = []string{
	"TCB", "TCO", "Arch", "Lso", "Chunks", "EC", "Mirror",
	"Cksum", "Disk", "Periodic", "Downloader", "RateLimit", "WritePolicy",
	"Transport", "Log", "Client", "Space",
	"GetBatch", "LRU", "FSHC", "Keepalive", "Rebalance",
}

func omittableNames(c *ClusterConfig) []string {
	var names []string
	c.rangeDefaultOmittable(func(sf *reflect.StructField, _ reflect.Value) {
		names = append(names, sf.Name)
	})
	return names
}

//
// versions -----------------------------------------------------------------
//

// remove obsolete node compatibility checks when raising MinVerNodeJoin
// - CLI and persisted metadata may still need the release constant
func TestMinVerNodeJoin(t *testing.T) {
	for _, ver := range []string{Ver5_1, Ver5_2, Ver5_3} {
		if cos.VersionAtLeast(MinVerNodeJoin, ver) {
			t.Errorf("MinVerNodeJoin is %s: remove pre-%s node compatibility checks", MinVerNodeJoin, ver)
		}
	}
	checkBackCompat(t)
}

// find "[backward compatibility] pre-X.Y" with X.Y <= MinVerNodeJoin
func checkBackCompat(t *testing.T) {
	marker := regexp.MustCompile(`\[backward compatibility\] pre-(\d+\.\d+)`)
	err := filepath.WalkDir("..", func(path string, de fs.DirEntry, err error) error {
		if err != nil || de.IsDir() || filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(b), "\n") {
			for _, m := range marker.FindAllStringSubmatch(line, -1) {
				if cos.VersionAtLeast(MinVerNodeJoin, m[1]) {
					t.Errorf("%s:%d: MinVerNodeJoin is %s: remove code marked %q", path, i+1, MinVerNodeJoin, m[0])
				}
			}
		}
		return nil
	})
	tassert.CheckFatal(t, err)
}

// Guards against:
//   - an expected section losing its defaultOmittable implementation;
//   - the omittable set changing without the corresponding compatibility review
//     and release disclaimer.
func TestOmittableCoverage(t *testing.T) {
	got := omittableNames(&ClusterConfig{})
	expected := slices.Clone(expectedOmittable)
	slices.Sort(got)
	slices.Sort(expected)

	if !slices.Equal(got, expected) {
		t.Fatalf("default-omittable set changed: got %v, expected %v\n"+
			"if intentional, update expectedOmittable and check the rolling-upgrade "+
			"window: an older node must hydrate the now-absent section from zero",
			got, expected)
	}
}

// Admission criterion: PruneOmittables shallow-copies a section before
// validating it and compares the result with reflect.DeepEqual. Reference-typed
// fields could let validation mutate the live section, while nil-versus-empty
// values could prevent otherwise-default sections from being stripped.
func TestOmittableValueTypesOnly(t *testing.T) {
	c := &ClusterConfig{}
	c.allocOmittables()

	c.rangeDefaultOmittable(func(sf *reflect.StructField, field reflect.Value) {
		var walk func(reflect.Type, string)
		walk = func(typ reflect.Type, path string) {
			switch typ.Kind() {
			case reflect.Map, reflect.Slice, reflect.Pointer, reflect.Interface,
				reflect.Func, reflect.Chan, reflect.UnsafePointer:
				t.Errorf("%s: %s is %v; default-omittable sections must be value-typed",
					sf.Name, path, typ.Kind())
			case reflect.Struct:
				for i := range typ.NumField() {
					f := typ.Field(i)
					walk(f.Type, path+"."+f.Name)
				}
			case reflect.Array:
				walk(typ.Elem(), path+"[]")
			}
		}
		walk(field.Type().Elem(), sf.Name)
	})
}

// An all-default config must persist with every omittable section absent.
func TestPruneAllDefault(t *testing.T) {
	c := &ClusterConfig{}
	c.allocOmittables()
	validateOmittable(t, c)

	c.PruneOmittables()

	c.rangeDefaultOmittable(func(sf *reflect.StructField, field reflect.Value) {
		if !field.IsNil() {
			t.Errorf("%s: all-default section not stripped", sf.Name)
		}
	})
}

// Mirrors _runPre: the value reaching _encode is not necessarily validated, so
// stripping must also work for zero-valued, unhydrated sections.
func TestPruneUnvalidated(t *testing.T) {
	c := &ClusterConfig{}
	c.allocOmittables() // zero-valued by construction: no validation here

	c.PruneOmittables()

	c.rangeDefaultOmittable(func(sf *reflect.StructField, field reflect.Value) {
		if !field.IsNil() {
			t.Errorf("%s: zero-valued section not stripped", sf.Name)
		}
	})
}

// A section with any non-default field survives intact, including its
// zero-valued siblings. Those are hydrated on load, not while pruning.
func TestPruneRetainsNonDefault(t *testing.T) {
	c := &ClusterConfig{}
	c.allocOmittables()
	c.Lso.WalkBuffer = lsoWalkBufDflt * 2

	c.PruneOmittables()

	if c.Lso == nil {
		t.Fatal("Lso: non-default section stripped")
	}
	if c.Lso.WalkBuffer != lsoWalkBufDflt*2 {
		t.Errorf("Lso.WalkBuffer: got %d, expected %d",
			c.Lso.WalkBuffer, lsoWalkBufDflt*2)
	}

	// PruneOmittables validates a scratch copy; it must not hydrate in place.
	if c.Lso.SbundleMult != 0 {
		t.Errorf("Lso.SbundleMult: got %d, expected 0 (in-place hydration)",
			c.Lso.SbundleMult)
	}
	if c.Lso.IdleTime != 0 {
		t.Errorf("Lso.IdleTime: got %v, expected 0 (in-place hydration)",
			c.Lso.IdleTime)
	}

	// Unrelated all-default sections must strip independently.
	if c.TCB != nil || c.TCO != nil || c.Arch != nil {
		t.Error("unrelated all-default sections were not stripped")
	}
}

// JSON round trip: prune -> encode -> decode -> materialize. This also
// exercises repeated validation and verifies that pruning a shallow config
// copy does not mutate the source.
func TestPruneRoundTrip(t *testing.T) {
	orig := &ClusterConfig{}
	orig.allocOmittables()
	validateOmittable(t, orig)

	// Deliberately shallow: PruneOmittables must not mutate shared sections.
	sparse := *orig
	sparse.PruneOmittables()

	b, err := jsoniter.Marshal(&sparse)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	loaded := &ClusterConfig{}
	if err := jsoniter.Unmarshal(b, loaded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	loaded.allocOmittables()
	validateOmittable(t, loaded)

	loaded.rangeDefaultOmittable(func(sf *reflect.StructField, field reflect.Value) {
		want := reflect.ValueOf(orig).Elem().FieldByName(sf.Name)
		if !reflect.DeepEqual(field.Elem().Interface(), want.Elem().Interface()) {
			t.Errorf("%s: round-trip mismatch\n got: %+v\nwant: %+v",
				sf.Name, field.Elem().Interface(), want.Elem().Interface())
		}
	})

	// The persisted representation must actually be sparse.
	for _, name := range expectedOmittable {
		field := reflect.ValueOf(&sparse).Elem().FieldByName(name)
		if !field.IsNil() {
			t.Errorf("%s: present in the persisted form", name)
		}
	}

	var raw map[string]jsoniter.RawMessage
	if err := jsoniter.Unmarshal(b, &raw); err != nil {
		t.Fatalf("unmarshal raw: %v", err)
	}
	typ := reflect.TypeOf(sparse)
	for _, name := range expectedOmittable {
		sf, ok := typ.FieldByName(name)
		if !ok {
			t.Fatalf("ClusterConfig.%s not found", name)
		}
		tag, _, _ := strings.Cut(sf.Tag.Get("json"), ",")
		if tag == "" || tag == "-" {
			t.Fatalf("ClusterConfig.%s: invalid JSON tag %q", name, sf.Tag.Get("json"))
		}
		if _, ok := raw[tag]; ok {
			t.Errorf("%s: %q present in the encoded form (missing `omitempty`?)", name, tag)
		}
	}
	// The source must remain fully materialized.
	orig.rangeDefaultOmittable(func(sf *reflect.StructField, field reflect.Value) {
		if field.IsNil() {
			t.Errorf("%s: PruneOmittables mutated the source config", sf.Name)
		}
	})
}

// An override may be merged into a freshly decoded sparse cluster config.
// The section may be entirely absent or explicitly present but empty.
// Hydrating first keeps a single-knob override from silently redefining the
// rest of its section.
func TestOverrideOntoSparseSections(t *testing.T) {
	tests := []struct {
		name string
		c    *ClusterConfig
	}{
		{
			name: "absent sections",
			c:    &ClusterConfig{},
		},
		{
			name: "present empty sections",
			c: &ClusterConfig{
				Disk: &DiskConf{},
				EC:   &ECConf{},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.c
			if err := c.HydrateOmittables(); err != nil {
				t.Fatalf("hydrate: %v", err)
			}

			// Startup and metasync-receive paths merge node overrides as
			// apc.Daemon with IgnoreScope.
			toUpdate := &ConfigToSet{
				Disk: &DiskConfToSet{DiskUtilHighWM: apc.Ptr[int64](85)},
				EC:   &ECConfToSet{DataSlices: apc.Ptr(4)},
			}
			if err := CopyProps(toUpdate, c, apc.Daemon, CopyPropsOpts{IgnoreScope: true}); err != nil {
				t.Fatalf("copy daemon props: %v", err)
			}
			validateOmittable(t, c)

			// Node-scoped override: merge onto hydrated defaults.
			if c.Disk.DiskUtilHighWM != 85 {
				t.Errorf("Disk.DiskUtilHighWM: got %d, expected 85",
					c.Disk.DiskUtilHighWM)
			}
			if c.Disk.DiskUtilLowWM != diskUtilLowWMDflt ||
				c.Disk.DiskUtilMaxWM != diskUtilMaxWMDflt {
				t.Errorf("Disk watermarks: got (%d, %d, %d), expected (%d, 85, %d)",
					c.Disk.DiskUtilLowWM, c.Disk.DiskUtilHighWM,
					c.Disk.DiskUtilMaxWM, diskUtilLowWMDflt,
					diskUtilMaxWMDflt)
			}

			// Cluster-scoped EC override from a node must be ignored.
			if c.EC.DataSlices != ecDataSlicesDflt {
				t.Errorf("EC.DataSlices: got %d, expected %d after ignored node override",
					c.EC.DataSlices, ecDataSlicesDflt)
			}
			if c.EC.ObjSizeLimit != ecObjSizeLimitDflt {
				t.Errorf("EC.ObjSizeLimit: got %d, expected %d",
					c.EC.ObjSizeLimit, ecObjSizeLimitDflt)
			}

			// The same update at cluster scope must change DataSlices without
			// reinterpreting zero ObjSizeLimit as "EC every object."
			toUpdate = &ConfigToSet{
				EC: &ECConfToSet{DataSlices: apc.Ptr(4)},
			}
			if err := CopyProps(toUpdate, c, apc.Cluster, CopyPropsOpts{}); err != nil {
				t.Fatalf("copy cluster props: %v", err)
			}
			validateOmittable(t, c)

			if c.EC.DataSlices != 4 {
				t.Errorf("EC.DataSlices: got %d, expected 4", c.EC.DataSlices)
			}
			if c.EC.ObjSizeLimit != ecObjSizeLimitDflt {
				t.Errorf("EC.ObjSizeLimit: got %d, expected inherited default %d",
					c.EC.ObjSizeLimit, ecObjSizeLimitDflt)
			}
		})
	}
}

// HydrateOmittables validates every omittable section, and Config.Validate
// then does it again - so the section validators must be idempotent.
// Note that ECConf.Validate keys off the section as a whole (`*c == ECConf{}`),
// which makes this more than a formality.
func TestOmittableValidateIdempotent(t *testing.T) {
	c := &ClusterConfig{}
	if err := c.HydrateOmittables(); err != nil {
		t.Fatalf("hydrate: %v", err)
	}

	c.rangeDefaultOmittable(func(sf *reflect.StructField, field reflect.Value) {
		first := reflect.New(field.Type().Elem())
		first.Elem().Set(field.Elem())

		o := field.Interface().(defaultOmittable)
		if err := o.Validate(); err != nil {
			t.Fatalf("%s: re-validate: %v", sf.Name, err)
		}
		if !reflect.DeepEqual(first.Elem().Interface(), field.Elem().Interface()) {
			t.Errorf("%s: Validate() is not idempotent\n first: %+v\nsecond: %+v",
				sf.Name, first.Elem().Interface(), field.Elem().Interface())
		}
	})
}

func TestHydratedOmittableDefaults(t *testing.T) {
	c := &ClusterConfig{}
	if err := c.HydrateOmittables(); err != nil {
		t.Fatalf("hydrate: %v", err)
	}

	tests := []struct {
		name string
		got  any
		want any
	}{
		{
			name: "GetBatch",
			got:  c.GetBatch,
			want: &GetBatchConf{
				XactConf: XactConf{
					Compression: apc.CompressNever,
					SbundleMult: 2,
					Burst:       512,
				},
				MaxWait:          cos.Duration(20 * time.Second),
				NumWarmupWorkers: -1,
				MaxSoftErrs:      8,
				MaxGFN:           5,
			},
		},
		{
			name: "LRU",
			got:  c.LRU,
			want: &LRUConf{
				DontEvictTime:   cos.Duration(2 * time.Hour),
				CapacityUpdTime: cos.Duration(10 * time.Minute),
				BatchSize:       32768,
				Enabled:         false,
			},
		},
		{
			name: "FSHC",
			got:  c.FSHC,
			want: &FSHCConf{
				TestFileCount: 4,
				HardErrs:      2,
				IOErrs:        10,
				IOErrTime:     cos.Duration(10 * time.Second),
				Enabled:       true,
			},
		},
		{
			name: "Keepalive",
			got:  c.Keepalive,
			want: &KeepaliveConf{
				Proxy: KeepaliveTrackerConf{
					Name:     "heartbeat",
					Interval: cos.Duration(10 * time.Second),
					Factor:   3,
				},
				Target: KeepaliveTrackerConf{
					Name:     "heartbeat",
					Interval: cos.Duration(10 * time.Second),
					Factor:   3,
				},
				NumRetries:  3,
				RetryFactor: 4,
			},
		},
		{
			name: "Rebalance",
			got:  c.Rebalance,
			want: &RebalanceConf{
				XactConf: XactConf{
					Compression: apc.CompressNever,
					SbundleMult: 2,
					Burst:       1024,
				},
				DestRetryTime: cos.Duration(2 * time.Minute),
				Enabled:       true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !reflect.DeepEqual(tt.got, tt.want) {
				t.Fatalf("got %+v, expected %+v", tt.got, tt.want)
			}
		})
	}
}

func TestDefaultEnabledOmittablesPreserveDisable(t *testing.T) {
	c := &ClusterConfig{}
	if err := c.HydrateOmittables(); err != nil {
		t.Fatalf("hydrate: %v", err)
	}
	c.FSHC.Enabled = false
	c.Rebalance.Enabled = false

	c.PruneOmittables()
	if c.FSHC == nil || c.Rebalance == nil {
		t.Fatalf("explicit disable pruned: fshc=%v rebalance=%v", c.FSHC, c.Rebalance)
	}

	b, err := jsoniter.Marshal(c)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	loaded := &ClusterConfig{}
	if err := jsoniter.Unmarshal(b, loaded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := loaded.HydrateOmittables(); err != nil {
		t.Fatalf("rehydrate: %v", err)
	}
	if loaded.FSHC.Enabled || loaded.Rebalance.Enabled {
		t.Fatalf("explicit disable lost: fshc=%t rebalance=%t",
			loaded.FSHC.Enabled, loaded.Rebalance.Enabled)
	}
}

func TestKeepaliveRetryFactorEffectiveRange(t *testing.T) {
	c := &Config{}
	if err := c.ClusterConfig.HydrateOmittables(); err != nil {
		t.Fatalf("hydrate: %v", err)
	}
	c.Timeout.CplaneOperation = cos.Duration(2 * time.Second)
	c.Timeout.MaxKeepalive = cos.Duration(5 * time.Second)

	c.Keepalive.RetryFactor = 1
	if got := KeepaliveRetryDuration(c); got != 2*time.Second {
		t.Fatalf("retry_factor=1: got %v, expected 2s", got)
	}
	c.Keepalive.RetryFactor = 4
	if got := KeepaliveRetryDuration(c); got != 6*time.Second {
		t.Fatalf("retry_factor=4: got %v, expected capped 6s", got)
	}
}

func TestGetBatchDefaultGFNRespectsSoftLimit(t *testing.T) {
	c := &GetBatchConf{MaxSoftErrs: 3}
	if err := c.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if c.MaxGFN != 3 {
		t.Fatalf("max_gfn: got %d, expected 3", c.MaxGFN)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("second validate: %v", err)
	}
}

// Defaults materialized in the inherited configuration remain inherited values
// across a partial override. Explicitly resetting a derived field to zero asks
// the final validation pass to derive it again.
func TestOverridePreservesInheritedDerivedDefaults(t *testing.T) {
	c := &ClusterConfig{}
	if err := c.HydrateOmittables(); err != nil {
		t.Fatalf("hydrate: %v", err)
	}

	inheritedSmooth := c.Disk.IostatTimeSmooth
	if inheritedSmooth != cos.Duration(8*time.Second) {
		t.Fatalf("default IostatTimeSmooth: got %v, expected 8s", inheritedSmooth)
	}

	// Override only the source field: the already inherited smooth interval
	// remains unchanged.
	c.Disk.IostatTimeLong = cos.Duration(4 * time.Second)
	validateOmittable(t, c)

	if c.Disk.IostatTimeSmooth != inheritedSmooth {
		t.Errorf("IostatTimeSmooth: got %v, expected inherited value %v",
			c.Disk.IostatTimeSmooth, inheritedSmooth)
	}

	// An explicit zero restores derived-default behavior.
	c.Disk.IostatTimeSmooth = 0
	validateOmittable(t, c)

	const expected = 16 * time.Second
	if c.Disk.IostatTimeSmooth.D() != expected {
		t.Errorf("re-derived IostatTimeSmooth: got %v, expected %v",
			c.Disk.IostatTimeSmooth, expected)
	}
}

// The metasync path may prune the same representation repeatedly.
func TestPruneIdempotent(t *testing.T) {
	c := &ClusterConfig{}
	c.allocOmittables()
	c.Lso.WalkBuffer = lsoWalkBufDflt * 2

	c.PruneOmittables()
	first := *c.Lso

	c.PruneOmittables()
	if c.Lso == nil {
		t.Fatal("Lso: stripped on the second pass")
	}
	if !reflect.DeepEqual(first, *c.Lso) {
		t.Errorf("Lso: not idempotent\nfirst: %+v\nsecond: %+v",
			first, *c.Lso)
	}
}

func validateOmittable(t *testing.T, c *ClusterConfig) {
	t.Helper()

	c.rangeDefaultOmittable(func(sf *reflect.StructField, field reflect.Value) {
		if err := field.Interface().(defaultOmittable).Validate(); err != nil {
			t.Fatalf("%s: %v", sf.Name, err)
		}
	})
}

func TestReadAllNBoundedPrealloc(t *testing.T) {
	for _, read := range []func(io.Reader, int64) ([]byte, error){ReadAllN, ReadAllIntra} {
		reader := io.MultiReader(strings.NewReader("x"), iotest.ErrReader(io.ErrUnexpectedEOF))
		body, err := read(reader, math.MaxInt64)
		if !errors.Is(err, io.ErrUnexpectedEOF) || string(body) != "x" {
			t.Fatalf("expected (%q, %v), got (%q, %v)", "x", io.ErrUnexpectedEOF, body, err)
		}
	}
}

// HEAD may report the corresponding GET length even on error
func TestCheckRespHead(t *testing.T) {
	const path = "/LICENSE"
	resp := &http.Response{
		StatusCode:    http.StatusNotFound,
		Header:        make(http.Header),
		ContentLength: 470,
		Body:          http.NoBody,
	}
	herr := AsErrHTTP(CheckResp(resp, http.MethodHead, path))
	if herr == nil || herr.Status != resp.StatusCode || herr.Method != http.MethodHead || herr.URLPath != path {
		t.Fatalf("unexpected HEAD error: %+v", herr)
	}

	resp.Header.Set(apc.HdrError, "missing object")
	herr = AsErrHTTP(CheckResp(resp, http.MethodHead, path))
	if herr == nil || herr.Message != "missing object" || herr.Status != resp.StatusCode {
		t.Fatalf("expected error from header, got %+v", herr)
	}
}

func TestHasSpecialSymbols(t *testing.T) {
	for c := range 256 {
		s := "obj" + string([]byte{byte(c)}) + "name"
		exp := c < 0x20 || c == 0x7f || strings.IndexByte("%?# +", byte(c)) >= 0
		if HasSpecialSymbols(s) != exp {
			t.Fatalf("0x%02x: expected %t", c, exp)
		}
	}
	if HasSpecialSymbols("/v1/objects/bck/train/n01440764_10026.JPEG") {
		t.Fatal("false positive")
	}
}

func TestObjPropHeaders(t *testing.T) {
	type serializer interface {
		ToHeader(http.Header)
		FromHeader(http.Header) error
	}
	tests := []struct {
		prefix   string
		src, dst serializer
	}{
		{"ec", &EC{Generation: 1, DataSlices: 2, ParitySlices: 3, IsECCopy: true}, &EC{}},
		{"mirror", &Mirror{Copies: 2, Paths: []string{"/mp1", "/mp2"}}, &Mirror{}},
		{"chunks", &Chunks{ChunkCount: 3, MaxChunkSize: 1024}, &Chunks{}},
	}
	for _, test := range tests {
		t.Run(test.prefix, func(t *testing.T) {
			hdr := make(http.Header)
			test.src.ToHeader(hdr)
			err := IterFields(test.src, func(tag string, f IterField) (error, bool) {
				if reflect.ValueOf(f.Value()).IsZero() {
					t.Errorf("set %q to a nonzero value to exercise the decoder", tag)
				}
				if key := apc.PropToHeader(test.prefix + "." + tag); hdr.Get(key) == "" {
					t.Errorf("missing header %q", key)
				}
				return nil, false
			}, IterOpts{OnlyRead: true, IncludeOmitEmpty: true})
			if err != nil {
				t.Fatal(err)
			}
			if err := test.dst.FromHeader(hdr); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(test.src, test.dst) {
				t.Errorf("decoded %+v, expected %+v", test.dst, test.src)
			}
		})
	}
}
