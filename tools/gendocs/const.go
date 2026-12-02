// Package main contains constants used throughout the documentation generator.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package main

const (
	// String parsing and formatting constants
	openBracket  = "["
	closeBracket = "]"
	openParen    = "("
	closeParen   = ")"
	comma        = ","
	equals       = "="
	pipe         = "|"
	dot          = "."
	queryStart   = "?"
	queryJoin    = "&"
	newlineChar  = "\n"

	// Display and formatting constants
	defaultLabel           = "Request"
	supportedActionsHeader = "Supported actions: "

	// actMsgModel is the sentinel "model" in +gen:endpoint action annotations
	// that marks a payloadless action — one whose ActMsg.Value is absent.
	actMsgModel = "apc.ActMsg"

	// Error and log messages
	errorParsingEndpoint = "Error parsing endpoint: %v\n"
	malformedEndpointErr = "malformed endpoint line"
)
