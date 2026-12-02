// Package authn provides AuthN API over HTTP(S)
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package authn

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/fname"
	"github.com/NVIDIA/aistore/cmn/jsp"
)

// LoadToken retrieves the authentication token from the specified tokenFile,
// environment variables, or default location (CLI config).
func LoadToken(tokenFile string) (string /*token value*/, error) {
	// token value directly from environment
	if tokenFile == "" {
		if tokenEnv := os.Getenv(env.AisAuthToken); tokenEnv != "" {
			return tokenEnv, nil
		}
	}

	var token TokenMsg

	// token filename from environment
	if tokenFile == "" {
		tokenFile = os.Getenv(env.AisAuthTokenFile)
	}

	// or, default token filename
	if tokenFile == "" {
		// Default location when generated via CLI without the `-f` option:
		// $HOME/.config/ais/cli/<fname.Token>
		tokenFile = filepath.Join(cos.HomeConfigDir(fname.HomeCLI), fname.Token)
	}

	// load
	_, err := jsp.LoadMeta(tokenFile, &token)
	if err != nil {
		if e := cos.ClientNotExist(err, "token file"); e != err {
			return "", e
		}
		return "", fmt.Errorf("failed to load token from %q: %v", tokenFile, err)
	}

	return token.Token, nil
}
