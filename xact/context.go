// Package xact provides core functionality for the AIStore eXtended Actions (xactions).
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package xact

import (
	"context"
)

var contextVlabs = &struct{}{}

func NewCtxVlabs(vlabs map[string]string) context.Context {
	return WithCtxVlabs(context.Background(), vlabs)
}

func WithCtxVlabs(parent context.Context, vlabs map[string]string) context.Context {
	return context.WithValue(parent, contextVlabs, vlabs)
}

func GetCtxVlabs(ctx context.Context) map[string]string {
	v := ctx.Value(contextVlabs)
	vlabs, ok := v.(map[string]string)
	if !ok {
		return nil
	}
	return vlabs
}
