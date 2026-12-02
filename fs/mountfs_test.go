// Package fs_test provides tests for fs package
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package fs_test

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/core/mock"
	"github.com/NVIDIA/aistore/fs"
	"github.com/NVIDIA/aistore/tools"
	"github.com/NVIDIA/aistore/tools/tassert"
	"github.com/NVIDIA/aistore/tools/trand"

	"golang.org/x/sys/unix"
)

func TestMountpathAddNonExisting(t *testing.T) {
	initFS()

	_, err := fs.AddTestMpath("/nonexistingpath", "")
	tassert.Errorf(t, err != nil, "adding non-existing mountpath succeeded")

	tools.AssertMountpathCount(t, 0, 0)
}

func TestMountpathAddExisting(t *testing.T) {
	initFS()

	tools.AddMpath(t, "/tmp/abc")
	tools.AssertMountpathCount(t, 1, 0)
}

func TestMountpathAddValid(t *testing.T) {
	initFS()

	mpaths := []string{"/tmp/clouder", "/tmp/locals/abc", "/tmp/locals/err"}
	for _, mpath := range mpaths {
		tools.AddMpath(t, mpath)
	}
	tools.AssertMountpathCount(t, 3, 0)

	for _, mpath := range mpaths {
		removedMP, err := fs.Remove(mpath)
		tassert.Errorf(t, err == nil, "removing valid mountpath %q failed, err: %v", mpath, err)
		tassert.Errorf(t, removedMP != nil, "expected remove to return removed mountpath")
	}
	tools.AssertMountpathCount(t, 0, 0)
}

func TestMountpathAddIncorrect(t *testing.T) {
	initFS()

	_, err := fs.AddTestMpath("tmp/not/absolute/path", "")
	tassert.Errorf(t, err != nil, "expected adding incorrect mountpath to fail")

	tools.AssertMountpathCount(t, 0, 0)
}

func TestMountpathAddAlreadyAdded(t *testing.T) {
	initFS()

	mpath := "/tmp/abc"
	tools.AddMpath(t, mpath)
	tools.AssertMountpathCount(t, 1, 0)

	_, err := fs.AddTestMpath(mpath, "daeID")
	tassert.Errorf(t, err != nil, "adding already added mountpath succeeded")

	tools.AssertMountpathCount(t, 1, 0)
}

func TestMountpathRemoveNonExisting(t *testing.T) {
	initFS()

	removedMP, err := fs.Remove("/nonexistingpath")
	tassert.Errorf(t, err != nil, "removing non-existing mountpath succeeded")
	tassert.Errorf(t, removedMP == nil, "expected no mountpath removed")

	tools.AssertMountpathCount(t, 0, 0)
}

func TestMountpathRemoveExisting(t *testing.T) {
	initFS()

	mpath := "/tmp/abc"
	tools.AddMpath(t, mpath)

	removedMP, err := fs.Remove(mpath)
	tassert.CheckError(t, err)
	tassert.Errorf(t, removedMP != nil, "expected remove to return removed mountpath")

	tools.AssertMountpathCount(t, 0, 0)
}

func TestMountpathRemoveDisabled(t *testing.T) {
	initFS()

	mpath := "/tmp/abc"
	tools.AddMpath(t, mpath)

	_, err := fs.Disable(mpath)
	tassert.CheckFatal(t, err)
	tools.AssertMountpathCount(t, 0, 1)

	removedMP, err := fs.Remove(mpath)
	tassert.CheckError(t, err)
	tassert.Errorf(t, removedMP != nil, "expected remove to return removed mountpath")

	tools.AssertMountpathCount(t, 0, 0)
}

func TestMountpathDisableNonExisting(t *testing.T) {
	initFS()

	_, err := fs.Disable("/tmp")
	tassert.Errorf(t, err != nil, "disabling non existing mountpath should not be successful")

	tools.AssertMountpathCount(t, 0, 0)
}

func TestMountpathDisableExisting(t *testing.T) {
	initFS()

	mpath := "/tmp/abc"
	tools.AddMpath(t, mpath)

	disabledMP, err := fs.Disable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, disabledMP != nil, "disabling was not successful")

	tools.AssertMountpathCount(t, 0, 1)
}

func TestMountpathDisableAlreadyDisabled(t *testing.T) {
	initFS()

	mpath := "/tmp/abc"
	tools.AddMpath(t, mpath)

	disabledMP, err := fs.Disable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, disabledMP != nil, "disabling was not successful")

	disabledMP, err = fs.Disable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, disabledMP == nil, "already disabled mountpath should not be disabled again")

	tools.AssertMountpathCount(t, 0, 1)
}

func TestMountpathEnableNonExisting(t *testing.T) {
	fs.NewTestMFS(nil)
	_, err := fs.Enable("/tmp")
	tassert.Errorf(t, err != nil, "enabling nonexisting mountpath should end with error")

	tools.AssertMountpathCount(t, 0, 0)
}

func TestMountpathEnableExistingButNotDisabled(t *testing.T) {
	initFS()

	mpath := "/tmp/abc"
	tools.AddMpath(t, mpath)
	enabledMP, err := fs.Enable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, enabledMP == nil, "already enabled mountpath should not be enabled again")

	tools.AssertMountpathCount(t, 1, 0)
}

func TestMountpathEnableExistingAndDisabled(t *testing.T) {
	initFS()

	mpath := "/tmp/abc"
	tools.AddMpath(t, mpath)

	disabledMP, err := fs.Disable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, disabledMP != nil, "disabling was not successful")

	enabled, err := fs.Enable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, enabled != nil, "enabling was not successful")

	tools.AssertMountpathCount(t, 1, 0)
}

func TestMountpathEnableAlreadyEnabled(t *testing.T) {
	initFS()

	mpath := "/tmp/abc"
	tools.AddMpath(t, mpath)

	disabledMP, err := fs.Disable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, disabledMP != nil, "disabling was not successful")

	tools.AssertMountpathCount(t, 0, 1)

	enabledMP, err := fs.Enable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, enabledMP != nil, "enabling was not successful")

	enabledMP, err = fs.Enable(mpath)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, enabledMP == nil, "enabling already enabled mountpath should not be successful")

	tools.AssertMountpathCount(t, 1, 0)
}

func TestMountpathAddAndDisableMultiple(t *testing.T) {
	initFS()

	mp1, mp2 := "/tmp/mp1", "/tmp/mp2"
	tools.AddMpath(t, mp1)
	tools.AddMpath(t, mp2)

	tools.AssertMountpathCount(t, 2, 0)

	disabledMP, err := fs.Disable(mp1)
	tassert.CheckFatal(t, err)
	tassert.Errorf(t, disabledMP != nil, "disabling was not successful")
	tools.AssertMountpathCount(t, 1, 1)
}

func TestMoveToDeleted(t *testing.T) {
	initFS()

	mpath := t.TempDir()
	tools.AddMpath(t, mpath)

	mpaths := fs.GetAvail()
	mi := mpaths[mpath]

	// Initially .$deleted directory should not exist.
	tools.CheckPathNotExists(t, mi.DeletedRoot())

	// Removing path that don't exist is still good.
	err := mi.MoveToDeleted("/path/to/wonderland")
	tassert.CheckFatal(t, err)

	for range 5 {
		topDir, _ := tools.PrepareDirTree(t, tools.DirTreeDesc{
			Dirs:  10,
			Files: 10,
			Depth: 2,
			Empty: false,
		})

		tools.CheckPathExists(t, topDir, true /*dir*/)

		err = mi.MoveToDeleted(topDir)
		tassert.CheckFatal(t, err)

		tools.CheckPathNotExists(t, topDir)
		tools.CheckPathExists(t, mi.DeletedRoot(), true /*dir*/)
	}
}

func TestMoveMarkers(t *testing.T) {
	tests := []struct {
		f    func(string, ...func()) (*fs.Mountpath, error)
		name string
	}{
		{name: "remove", f: fs.Remove},
		{name: "disable", f: fs.Disable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			initFS()

			mpath := createMountpath(t)

			fatalErr, writeErr := fs.PersistMarker(fname.RebalanceMarker, false /*quiet*/)
			tassert.CheckFatal(t, fatalErr)
			tassert.CheckFatal(t, writeErr)

			createMountpath(t)

			exists := fs.MarkerExists(fname.RebalanceMarker)
			tassert.Fatalf(t, exists, "marker does not exist")

			_, err := test.f(mpath.Path)
			tassert.CheckFatal(t, err)

			exists = fs.MarkerExists(fname.RebalanceMarker)
			tassert.Fatalf(t, exists, "marker does not exist")
		})
	}
}

func TestMountpathAddNested(t *testing.T) {
	initFS()

	parent := t.TempDir()
	child := filepath.Join(parent, "child")
	tassert.CheckFatal(t, cos.CreateDir(child))

	// enabled child
	tools.AddMpath(t, child)
	_, err := fs.AddTestMpath(parent, "")
	tassert.Errorf(t, err != nil, "expected adding parent of an enabled mountpath to fail")
	tools.AssertMountpathCount(t, 1, 0)

	// disabled child
	_, err = fs.Disable(child)
	tassert.CheckFatal(t, err)
	_, err = fs.AddTestMpath(parent, "")
	tassert.Errorf(t, err != nil, "expected adding parent of a disabled mountpath to fail")
	tools.AssertMountpathCount(t, 0, 1)
}

// startup: fs.New followed by AddEnabled, with no MPI stored yet (see volume/vinit)
func TestMountpathAddEnabledInit(t *testing.T) {
	fs.New(nil, 1)
	t.Cleanup(initFS)

	mi, err := fs.NewMountpath(t.TempDir(), cos.TestMpathLabel)
	tassert.CheckFatal(t, err)
	tassert.CheckFatal(t, mi.AddEnabled("", make(fs.MPI), make(fs.MPI), cmn.GCO.Get(), nil))
}

// reject another target's mountpath, then attach and stamp it after removing the foreign ID
func TestMountpathAttachOtherTarget(t *testing.T) {
	const (
		tid      = "target01"
		xattrTID = "user.ais.daemon_id"
	)
	initFS()
	t.Cleanup(initFS)

	mpath := t.TempDir()
	tassert.CheckFatal(t, fs.SetXattr(mpath, xattrTID, []byte("target02")))
	_, err := fs.AddMpath(tid, mpath, cos.TestMpathLabel, func() {})
	sie, ok := errors.AsType[*fs.ErrStorageIntegrity](err)
	tassert.Fatalf(t, ok && sie.Code == fs.SieMpathIDMismatch, "expected sie#%d, got %v", fs.SieMpathIDMismatch, err)
	tools.AssertMountpathCount(t, 0, 0)

	// same mountpath, now unstamped: attach and stamp
	tassert.CheckFatal(t, unix.Removexattr(mpath, xattrTID))
	_, err = fs.AddMpath(tid, mpath, cos.TestMpathLabel, func() {})
	tassert.CheckFatal(t, err)
	tools.AssertMountpathCount(t, 1, 0)
	b, err := fs.GetXattr(mpath, xattrTID)
	tassert.CheckFatal(t, err)
	tassert.Fatalf(t, string(b) == tid, "expected %q stamp, got %q", tid, b)
}

func initFS() {
	fs.NewTestMFS(mock.NewIOS())
}

func createMountpath(t *testing.T) *fs.Mountpath {
	mpathDir := t.TempDir()
	tools.AddMpath(t, mpathDir)
	mpaths := fs.GetAvail()
	return mpaths[mpathDir]
}

func BenchmarkMakePathFQN(b *testing.B) {
	var (
		bck = cmn.Bck{
			Name:     "bck",
			Provider: apc.Azure,
			Ns:       cmn.Ns{Name: "name", UUID: "uuid"},
		}
		mi      = fs.Mountpath{Path: trand.String(200)}
		objName = trand.String(15)
	)

	b.ReportAllocs()
	for b.Loop() {
		s := mi.MakePathFQN(&bck, fs.ObjCT, objName)
		cos.Assert(s != "")
	}
}
