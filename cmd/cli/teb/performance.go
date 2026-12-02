// Package teb contains templates and (templated) tables to format CLI output.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package teb

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"
)

// TODO: performance tables are mostly focused on Prometheus counters
// and derived throughput/latency metrics.
// However, `NodeStatusMap map[string]*stats.NodeStatus` argument carries
// full node status for each node.
// The latter includes, for instance, MemCPUInfo.CPUUtil that could be
// shown in a separate column, maybe in a verbose mode.
// Generally, the idea would be to extend `ais performance` tables with
// resource-oriented metrics (extra columns or a separate verbose section).

// to indicate end-of-row error
const errIndication = "<<<"

type PerfTabCtx struct {
	Smap          *meta.Smap
	Sid           string           // single target, unless ""
	Metrics       cos.StrKVs       // metric (aka stats) names and kinds
	Regex         *regexp.Regexp   // filter column names (case-insensitive)
	Units         string           // IEC, SI, raw
	Totals        map[string]int64 // per-metric column sums (metric name => cluster-wide total)
	TotalsHdr     string
	DropGroupName string // e.g. "stream"; if non-empty, columns in this group drop the group prefix
	AvgSize       bool   // compute average size on the fly (and show it), e.g.: `get.size/get.n`
	Idle          bool   // currently idle
	NoColor       bool
}

// return numNZ (non-zero) metrics OR bad status
func (c *PerfTabCtx) MakeTab(st NodeStatusMap) (*Table, int, error) {
	var (
		numNZ int        // num non-zero metrics
		numTs int        // num active targets in `st`
		n2n   cos.StrKVs // name of the KindSize metric => it's cumulative counter counterpart
	)
	if c.AvgSize {
		n2n = make(cos.StrKVs, 2)
	}

	// 1. columns
	cols := make([]*header, 0, 32)
	for tid, ds := range st {
		debug.Func(func() { debug.Assert(ds.Status != "", tid+" has no status") })
		// skip
		if ds.Status != NodeOnline {
			continue // maintenance mode et al. (see `cli._status`)
		}
		if ds.Tracker == nil { // (unlikely)
			debug.Assert(false, tid)
			err := fmt.Errorf("missing stats from %s, please try again later", fmtDaemonID(tid, c.Smap, ""))
			return nil, 0, err
		}

		// statically, once
		if len(cols) == 0 {
			cols = append(cols, &header{name: colTarget, hide: false})
		}
		// for the subset of caller selected metrics
	outer:
		for name := range ds.Tracker {
			if _, ok := c.Metrics[name]; ok {
				for _, col := range cols {
					if col.name == name {
						continue outer // already added
					}
				}
				cols = append(cols, &header{name: name, hide: false})
			}
		}
	}

	// 2. exclude zero columns unless requested specific match or (--all)
	if c.Regex == nil {
		cols = st._zerout(cols)
	}

	// 3. sort (remaining) columns and shift `err-*` columns to the right
	sort.Slice(cols, func(i, j int) bool {
		switch {
		case stats.IsErrMetric(cols[i].name) && stats.IsErrMetric(cols[j].name):
			return cols[i].name < cols[j].name
		case stats.IsErrMetric(cols[i].name) && !stats.IsErrMetric(cols[j].name):
			return false
		case !stats.IsErrMetric(cols[i].name) && stats.IsErrMetric(cols[j].name):
			return true
		default:
			return cols[i].name < cols[j].name
		}
	})

	// 4. add STATUS column unless all nodes are online (`NodeOnline`)
	cols = st._addStatus(cols)

	// 5. add regex-specified (ie, user-requested) metrics that are missing
	// ------ api.GetStatsAndStatus() does not return zero counters -------
	if c.Regex != nil {
		cols = _addMissingMatchingMetrics(cols, c.Metrics, c.Regex, c.DropGroupName)
	}

	// 6. convert metric to column names
	printedColumns := _metricsToColNames(cols, c.Metrics, n2n, c.DropGroupName)

	// 7. regex to filter columns, if spec-ed
	if c.Regex != nil {
		cols, printedColumns = _filter(cols, printedColumns, c.Regex)
	}

	// 8. (not) coloring err columns (TODO: indentation)
	var (
		last             = len(cols) - 1
		eorErrIndication string
	)
	if !c.NoColor {
		eorErrIndication = " " + fred(errIndication)
	}

	// 9. sort targets by IDs
	tids := st.sortSIDs()

	// 10. construct an empty table
	table := newTable(printedColumns...)

	if len(cols) < 2 {
		return table, numNZ, nil
	}

	// 11. finally, add rows
	for _, tid := range tids {
		ds := st[tid]
		if c.Sid != "" && c.Sid != tid {
			continue
		}
		if ds.Status == NodeOnline {
			numTs++
		}

		// add row
		var (
			row      = make([]string, 0, len(cols))
			haveErrs bool
		)
		row = append(row, fmtDaemonID(tid, c.Smap, ds.Status))
		for i := 1; i < len(cols); i++ {
			h := cols[i]
			if h.name == colStatus {
				row = append(row, ds.Status)
				continue
			}
			if ds.Status != NodeOnline {
				row = append(row, unknownVal)
				numNZ++
				continue
			}

			v, ok := ds.Tracker[h.name]
			if !ok {
				// t[tid] doesn't have this metric (likely, zero value)
				if haveErrs && i == last {
					row = append(row, unknownVal+eorErrIndication)
				} else {
					row = append(row, unknownVal)
				}
				continue
			}

			// format value (TODO: show zero latency and throughput as '-')
			kind, ok := c.Metrics[h.name]
			debug.Assert(ok, h.name)
			printedValue := FmtStatValue(h.name, kind, v.Value, c.Units)

			if v.Value != 0 {
				numNZ++
			}

			// add some color
			if stats.IsErrMetric(h.name) {
				haveErrs = v.Value != 0
			} else if kind == stats.KindSize && c.AvgSize {
				if v, ok := _compAvgSize(ds, h.name, v.Value, n2n); ok {
					printedValue += "  " + FmtStatValue("", kind, v, c.Units)
				}
			}

			if haveErrs && i == last {
				printedValue += eorErrIndication // <<<
			}
			row = append(row, printedValue)
		}

		table.addRow(row)
	}

	// totals row shown when: idle indicator applies, OR there are sums to display across multiple targets
	showTotalsRow := c.Idle || numNZ == 0 || (c.Totals != nil && numTs > 1)
	if !showTotalsRow {
		return table, numNZ, nil
	}

	// tally up
	var (
		row = make([]string, 0, len(cols))
		hdr = c.TotalsHdr
	)
	if c.Idle || numNZ == 0 {
		if c.NoColor {
			hdr += " (idle)"
		} else {
			hdr += " " + fgreen("(idle)")
		}
	}
	row = append(row, hdr)

	for _, h := range cols[1:] {
		if h.name == colStatus {
			row = append(row, "")
			continue
		}
		if val, ok := c.Totals[h.name]; ok {
			kind, ok := c.Metrics[h.name]
			debug.Assert(ok, h.name)
			row = append(row, FmtStatValue(h.name, kind, val, c.Units))
			continue
		}
		row = append(row, "")
	}

	table.addRow(row)
	return table, numNZ, nil
}

//
// utils/helpers
//

// remove all-zeros columns
func (st NodeStatusMap) _zerout(cols []*header) []*header {
	for i := 0; i < len(cols); i++ {
		var found bool
		h := cols[i]
		if h.name == colTarget {
			continue
		}
		for _, ds := range st {
			if ds.Status != NodeOnline {
				continue
			}
			if v, ok := ds.Tracker[h.name]; ok && v.Value != 0 {
				found = true
				break
			}
		}
		if !found {
			copy(cols[i:], cols[i+1:])
			cols = cols[:len(cols)-1]
			i--
		}
	}
	return cols
}

// (aternatively, could always add, conditionally hide)
func (st NodeStatusMap) _addStatus(cols []*header) []*header {
	for _, ds := range st {
		if ds.Status != NodeOnline {
			cols = append(cols, &header{name: colStatus, hide: false})
			break
		}
	}
	return cols
}

func _addMissingMatchingMetrics(cols []*header, metrics cos.StrKVs, regex *regexp.Regexp, dropGroup string) []*header {
outer:
	for name := range metrics {
		for _, h := range cols {
			if h.name == name {
				continue outer // already added (non-zero via API call)
			}
		}

		// regex matching (user-visible, "printed") column names
		printedName := _metricToPrintedColName(name, cols, metrics, nil, dropGroup)
		if !regex.MatchString(name) && !regex.MatchString(printedName) {
			lower := strings.ToLower(printedName)
			if !regex.MatchString(lower) {
				continue
			}
		}

		cols = append(cols, &header{name: name, hide: false})
	}
	return cols
}

// convert metric names to column names
// NOTE hard-coded translation constants `.lst` => LIST, et al.
// for naming conventions, see "naming" or "convention" under stats/*
func _metricsToColNames(cols []*header, metrics, n2n cos.StrKVs, dropGroup string) (printedColumns []*header) {
	printedColumns = make([]*header, len(cols)) // one to one
	for colIdx, h := range cols {
		var printedName string
		if h.name == colTarget || h.name == colStatus {
			printedName = h.name
		} else {
			printedName = _metricToPrintedColName(h.name, cols, metrics, n2n, dropGroup)
		}
		printedColumns[colIdx] = &header{name: printedName, hide: cols[colIdx].hide}
	}
	return
}

func _metricToPrintedColName(mname string, cols []*header, metrics, n2n cos.StrKVs, dropGroup string) (printedName string) {
	kind, ok := metrics[mname]
	debug.Assert(ok, mname)
	parts := strings.Split(mname, ".")

	// first name
	switch parts[0] {
	case dropGroup:
		printedName = ""
	case "lru":
		copy(parts[0:], parts[1:])
		parts = parts[:len(parts)-1]
		printedName = strings.ToUpper(parts[0])
	case "lst":
		printedName = "LIST"
	case "del":
		printedName = "DELETE"
	case "ren":
		printedName = "RENAME"
	case "ver":
		printedName = "VERSION"
	default:
		printedName = strings.ToUpper(parts[0])
	}

	// middle name
	l := len(parts) - 1
	if parts[l] == "total" { // latency; see related: `stats.LatencyToCounter`
		l--
	}
	var sb strings.Builder
	sb.Grow(32)
	sb.WriteString(printedName)
	for j := 1; j < l; j++ {
		if sb.Len() > 0 {
			sb.WriteByte('-')
		}
		sb.WriteString(_partToColName(parts[0] /*group*/, parts[j]))
	}
	printedName = sb.String()

	// suffix
	switch kind {
	case stats.KindThroughput, stats.KindComputedThroughput:
		printedName += "(bw)"
	case stats.KindLatency, stats.KindTotal:
		printedName += "(t)"
	case stats.KindSize:
		if n2n != nil && _present(cols, metrics, mname, n2n) {
			printedName += "(total/avg size)"
		} else {
			printedName += "(size)"
		}
	case stats.KindCounter:
		printedName += "(n)"
	}
	return printedName
}

// for stream metrics: "in" => RX, "out" => TX
func _partToColName(group, part string) string {
	if group == "stream" {
		switch part {
		case "in":
			return "RX"
		case "out":
			return "TX"
		}
	}
	return strings.ToUpper(part)
}

func _filter(cols, printedColumns []*header, regex *regexp.Regexp) ([]*header, []*header) {
	for i := 0; i < len(cols); i++ {
		if cols[i].name == colTarget || cols[i].name == colStatus { // aren't subject to filtering
			continue
		}

		lower := strings.ToLower(printedColumns[i].name)
		if regex.MatchString(cols[i].name) || regex.MatchString(printedColumns[i].name) || regex.MatchString(lower) {
			continue // keep
		}

		// shift to filter out
		copy(cols[i:], cols[i+1:])
		cols = cols[:len(cols)-1]
		copy(printedColumns[i:], printedColumns[i+1:])
		printedColumns = printedColumns[:len(printedColumns)-1]
		i--
	}
	return cols, printedColumns
}

//
// averaging (cumulative-size/cumulative-count)
//

func _present(cols []*header, metrics cos.StrKVs, ns string, n2n cos.StrKVs) bool {
	i := strings.LastIndexByte(ns, '.')
	if i < 0 {
		return false
	}
	nc := ns[:i] + ".n"
	for _, h := range cols {
		if h.name == nc && metrics[h.name] == stats.KindCounter {
			n2n[ns] = nc
			return true
		}
	}
	return false
}

// where ns and vs are cumulative size name and value, respectively
func _compAvgSize(ds *stats.NodeStatus, ns string, vs int64, n2n cos.StrKVs) (avg int64, ok bool) {
	var nc string // cumulative count
	if nc, ok = n2n[ns]; !ok {
		return
	}
	ok = false
	if vc, exists := ds.Tracker[nc]; exists {
		avg, ok = cos.DivRoundI64(vs, vc.Value), true
	}
	return
}
