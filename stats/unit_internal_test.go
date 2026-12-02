// Package stats provides methods and functionality to register, track, log,
// and export metrics that, for the most part, include "counter" and "latency" kinds.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package stats

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/sys"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/tinylib/msgp/msgp"
)

//
// go runtime ---------------------------------------------------------------
//

func TestGoRuntimeSchedulerLatency(t *testing.T) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(newGoRuntimeCollector().collector)

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != "go_sched_latencies_seconds" {
			continue
		}
		metrics := family.GetMetric()
		if len(metrics) != 1 || len(metrics[0].GetHistogram().GetBucket()) == 0 {
			t.Fatal("expected one scheduler latency histogram with buckets")
		}
		return
	}
	t.Fatal("go_sched_latencies_seconds not found")
}

//
// msgp ---------------------------------------------------------------------
//

// See scripts/msgp/README.md for the existing msgpack coverage and notes.

// note: identical marshalMsgp and unmarshalMsgp helpers in fs/msgp_test.go
// (to keep each source self-contained)

func marshalMsgp(v interface{ EncodeMsg(*msgp.Writer) error }) ([]byte, error) {
	var buf bytes.Buffer
	w := msgp.NewWriter(&buf)
	if err := v.EncodeMsg(w); err != nil {
		return nil, err
	}
	if err := w.Flush(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
func unmarshalMsgp[T interface{ DecodeMsg(*msgp.Reader) error }](b []byte, v T) error {
	r := msgp.NewReader(bytes.NewReader(b))
	return v.DecodeMsg(r)
}

func compareNodeStatus(t *testing.T, exp, got *NodeStatus) {
	t.Helper()
	if !reflect.DeepEqual(exp, got) {
		eb, _ := json.MarshalIndent(exp, "", "  ") //nolint:musttag // must be ok
		gb, _ := json.MarshalIndent(got, "", "  ") //nolint:musttag // must be ok
		t.Fatalf("mismatch\nexpected:\n%s\n\ngot:\n%s", eb, gb)
	}
}

func makeRichNodeStatus() NodeStatus {
	return NodeStatus{
		Status:         "online",
		DeploymentType: "k8s",
		Version:        "4.5.0",
		BuildTime:      "2026-04-12 12:00:00-04:00",
		K8sPodName:     "ais-target-0",
		SmapVersion:    123,
		Node: Node{
			Snode: &meta.Snode{
				DaeType: "target",
				DaeID:   "t1",
				PubNet: meta.NetInfo{
					Hostname: "10.0.0.1",
					Port:     "8080",
					URL:      "http://10.0.0.1:8080",
				},
				DataNet: meta.NetInfo{
					Hostname: "10.0.0.2",
					Port:     "9080",
					URL:      "http://10.0.0.2:9080",
				},
				ControlNet: meta.NetInfo{
					Hostname: "10.0.0.3",
					Port:     "10080",
					URL:      "http://10.0.0.3:10080",
				},
				IDDigest: 42,
			},
			// exercise the hand-written copyValue/copyTracker marshal
			Tracker: copyTracker{
				"get.n":         {Value: 12345},
				"get.ns.total":  {Value: 67890123},
				"get.size":      {Value: 9876543210},
				"put.n":         {Value: 42},
				"put.ns.total":  {Value: 1111111},
				"err.n":         {Value: 0},
				"dsk.read.bps":  {Value: 18251776},
				"dsk.write.bps": {Value: 4517888},
			},
			Tcdf: fs.Tcdf{
				Mountpaths: map[string]*fs.CDF{
					"/mp/1": {
						Label: "mp1",
						FS: cos.FS{
							Fs:     "/dev/nvme0n1p1",
							FsType: "xfs",
							FsID:   cos.FsID{1, 2},
						},
						Disks:    []string{"nvme0n1"},
						Capacity: fs.Capacity{Used: 100, Avail: 900, PctUsed: 10},
					},
					"/mp/2": {
						Label: "mp2",
						FS: cos.FS{
							Fs:     "/dev/nvme1n1p1",
							FsType: "xfs",
							FsID:   cos.FsID{3, 4},
						},
						Disks:    []string{"nvme1n1"},
						Capacity: fs.Capacity{Used: 200, Avail: 800, PctUsed: 20},
					},
				},
				TotalUsed:  300,
				TotalAvail: 1700,
				PctMax:     20,
				PctAvg:     15,
				PctMin:     10,
			},
		},
		Cluster: cos.NodeStateInfo{
			Flags: 7,
		},
		MemCPUInfo: apc.MemCPUInfo{
			MemUsed:      111,
			MemAvail:     222,
			PctMemUsed:   12.5,
			PctCPUUsed:   7.5,
			LoadAvg:      sys.LoadAvg{One: 0.5, Five: 0.7, Fifteen: 0.9},
			CPUUtil:      33,
			CPUThrottled: 2,
			Mem: &sys.MemStat{
				Total:      1000,
				Used:       400,
				Free:       600,
				BuffCache:  100,
				ActualFree: 650,
				ActualUsed: 350,
				SwapTotal:  200,
				SwapFree:   150,
				SwapUsed:   50,
			},
			Proc: &sys.ProcStats{
				CPU: sys.ProcCPUStats{
					User:     10,
					System:   20,
					Total:    30,
					LastTime: 123456789,
					Percent:  2.5,
				},
				Mem: sys.ProcMemStats{
					Size:     100,
					Resident: 80,
					Share:    10,
				},
			},
		},
	}
}

func TestNodeStatusMsgpRoundTrip(t *testing.T) {
	in := makeRichNodeStatus()

	b, err := marshalMsgp(&in)
	if err != nil {
		t.Fatal(err)
	}

	var out NodeStatus
	if err := unmarshalMsgp(b, &out); err != nil {
		t.Fatal(err)
	}

	compareNodeStatus(t, &in, &out)
}

// equivalence holds only for fields that both encoders serialize;
// fields marked `json:"-"` or `msg:"-"` (e.g. Snode.LocalNet) are skipped
// by both, and unexported fields are skipped by both as well
func TestNodeStatusJSONMsgpEquivalent(t *testing.T) {
	in := makeRichNodeStatus()

	jb, err := json.Marshal(&in) //nolint:musttag // must be ok
	if err != nil {
		t.Fatal(err)
	}
	var fromJSON NodeStatus
	if err := json.Unmarshal(jb, &fromJSON); err != nil { //nolint:musttag // must be ok
		t.Fatal(err)
	}

	mb, err := marshalMsgp(&in)
	if err != nil {
		t.Fatal(err)
	}
	var fromMsgp NodeStatus
	if err := unmarshalMsgp(mb, &fromMsgp); err != nil {
		t.Fatal(err)
	}

	compareNodeStatus(t, &fromJSON, &fromMsgp)
}

//
// primary ------------------------------------------------------------------
//

func TestPrimaryInfoMetricTracksSmapPrimary(t *testing.T) {
	prevNodeID, hadNodeID := staticLabs[ConstlabNode]
	t.Cleanup(func() {
		if hadNodeID {
			staticLabs[ConstlabNode] = prevNodeID
		} else {
			delete(staticLabs, ConstlabNode)
		}
	})
	staticLabs[ConstlabNode] = "node1"
	sowner := &testSowner{smap: primarySmap("primary1")}

	reg := prometheus.NewRegistry()
	reg.MustRegister(newPrimaryInfo(sowner))

	val, nodeID, primaryID := gatherPrimaryInfo(t, reg)
	if val != 1 {
		t.Fatalf("expected primary1 metric value 1, got %v", val)
	}
	if nodeID != staticLabs[ConstlabNode] {
		t.Fatalf("expected node_id label %q, got %q", staticLabs[ConstlabNode], nodeID)
	}
	if primaryID != "primary1" {
		t.Fatalf("expected primary_id label primary1, got %q", primaryID)
	}

	sowner.smap = primarySmap("primary2")
	val, nodeID, primaryID = gatherPrimaryInfo(t, reg)
	if val != 1 {
		t.Fatalf("expected primary2 metric value 1, got %v", val)
	}
	if nodeID != staticLabs[ConstlabNode] {
		t.Fatalf("expected node_id label %q, got %q", staticLabs[ConstlabNode], nodeID)
	}
	if primaryID != "primary2" {
		t.Fatalf("expected primary_id label primary2, got %q", primaryID)
	}
}

func gatherPrimaryInfo(t *testing.T, reg *prometheus.Registry) (val float64, nodeID, primaryID string) {
	t.Helper()

	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range families {
		if fam.GetName() != "ais_node_primary_info" {
			continue
		}
		ms := fam.GetMetric()
		if len(ms) != 1 {
			t.Fatalf("expected 1 sample, got %d", len(ms))
		}
		m := ms[0]
		g := m.GetGauge()
		if g == nil {
			t.Fatal("expected gauge metric")
		}
		for _, lp := range m.GetLabel() {
			switch lp.GetName() {
			case ConstlabNode:
				nodeID = lp.GetValue()
			case primaryIDLabel:
				primaryID = lp.GetValue()
			}
		}
		if nodeID == "" {
			t.Fatal("expected node_id label")
		}
		if primaryID == "" {
			t.Fatal("expected primary_id label")
		}
		return g.GetValue(), nodeID, primaryID
	}
	t.Fatal("metric ais_node_primary_info not found")
	return 0, "", ""
}

func primarySmap(primaryID string) *meta.Smap {
	primary := &meta.Snode{}
	primary.Init(primaryID, apc.Proxy, nil /*verifying key*/)
	return &meta.Smap{Primary: primary}
}

type testSowner struct {
	smap *meta.Smap
}

func (s *testSowner) Get() *meta.Smap             { return s.smap }
func (*testSowner) Listeners() meta.SmapListeners { return nil }
