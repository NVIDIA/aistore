// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"fmt"
	"strconv"

	"github.com/NVIDIA/aistore/cmn/debug"
)

func IsParseBool(s string) bool {
	yes, err := ParseBool(s)
	_ = err // error means false
	return yes
}

// ParseBool converts string to bool (case-insensitive):
// y, yes, on -> true
// n, no, off, <empty value> -> false
// strconv handles the following:
// 1, true, t -> true
// 0, false, f -> false
func ParseBool(s string) (bool, error) {
	// the two most common
	if s == "" {
		return false, nil
	}
	if s == "true" {
		return true, nil
	}
	// add. options
	switch s {
	case "y", "yes", "on", "true":
		return true, nil
	case "n", "no", "off", "false":
		return false, nil
	}
	// gen. case
	return strconv.ParseBool(s)
}

// Unhex returns the numeric value of a hex digit (0-15).
func Unhex(c byte) (int, bool) {
	switch {
	case '0' <= c && c <= '9':
		return int(c - '0'), true
	case 'a' <= c && c <= 'f':
		return int(c - 'a' + 10), true
	case 'A' <= c && c <= 'F':
		return int(c - 'A' + 10), true
	}
	return 0, false
}

func ConvertToString(value any) (valstr string, err error) {
	switch v := value.(type) {
	case string:
		valstr = v
	case bool, int, int32, int64, uint32, uint64, float32, float64:
		valstr = fmt.Sprintf("%v", v)
	default:
		debug.FailTypeCast(value)
		err = fmt.Errorf("failed to assert type: %v(%T)", value, value)
	}
	return
}
