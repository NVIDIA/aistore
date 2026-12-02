// Package test_test provides E2E tests of AIS CLI
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package test_test

import (
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/NVIDIA/aistore/tools"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// TestE2E runs end-to-end CLI tests based on `*.in` files in this directory.
// Run specific tests: go test -v --ginkgo.focus="multipart"
// Skip specific tests: go test -v --ginkgo.skip="etl"
func TestE2E(t *testing.T) {
	tools.InitLocalCluster()
	cmd := exec.Command("which", "ais")
	if err := cmd.Run(); err != nil {
		t.Skip("'ais' binary not found")
	}

	RegisterFailHandler(Fail)
	RunSpecs(t, "E2E")
	// restore default SIGINT/SIGTERM (ginkgo never stops its interrupt handler)
	signal.Reset(os.Interrupt, syscall.SIGTERM)
}

var _ = Describe("E2E CLI Tests", func() {
	var (
		f        = &tools.E2EFramework{}
		files, _ = filepath.Glob("./*.in")
		args     = make([]any, 0, len(files)+1)
	)
	args = append(args, f.RunE2ETest)
	for _, path := range files {
		base := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))

		args = append(args, Entry(base, base))
	}
	DescribeTable("e2e-cli", args...)
})
