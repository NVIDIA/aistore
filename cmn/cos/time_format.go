// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import (
	"fmt"
	"time"
)

// in addition to standard layouts at /usr/local/go/src/time/format.go
const (
	StampMicro = "15:04:05.000000" // time.StampMicro without a date
	StampSec   = "15:04:05"        // time.Stamp without a date
	StampSec2  = "150405"          // HHMMSS (same as above but without ':')

	DateTimeSec = "2006-01-02 15:04:05"

	// S3 ListObjectsV2
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectsV2.html
	ISO8601 = "2006-01-02T15:04:05.000Z"
)

// `unixnano` here is expected to be "nanoseconds since January 1, 1970 UTC"
func FormatNanoTime(unixnano int64, format string) string {
	t := time.Unix(0, unixnano)
	return FormatTime(t, format)
}

func FormatTime(t time.Time, format string) string {
	switch format {
	case "", time.RFC822:
		return t.Format(time.RFC822) // default
	default:
		return t.Format(format)
	}
}

func FormatNowStamp() string { return FormatTime(time.Now(), StampMicro) }

// https://github.com/golang/go/issues/33597
func IsTimeZero(t time.Time) bool { return t.IsZero() || t.UTC().Unix() == 0 }

// FormatMilli returns a duration formatted as milliseconds. For values bigger
// than millisecond, it returns an integer number "#ms". For values smaller than
// millisecond, the function returns fractional number "0.##ms"
func FormatMilli(tm time.Duration) string {
	milli := tm.Milliseconds()
	if milli > 0 {
		return fmt.Sprintf("%dms", milli)
	}
	micro := tm.Microseconds()
	if micro == 0 {
		return "0"
	}
	return fmt.Sprintf("%.2fms", float64(micro)/1000.0)
}

// access time validity; prefetch special (negative) case - sets atime=-now
// 946771140000000000 = time.Parse(time.RFC3339Nano, "2000-01-01T23:59:00Z").UnixNano()
func IsValidAtime(atime int64) bool {
	return atime > 946771140000000000 ||
		(atime < -946771140000000000 && atime != -6795364578871345152) // time.IsZero()
}
