// Package cos provides common low-level types and utilities for all aistore projects
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cos

import "crypto/hmac"

func CryptoEqual(a, b []byte) bool { return hmac.Equal(a, b) }
