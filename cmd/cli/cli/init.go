// Package cli provides easy-to-use commands to manage, monitor, and utilize AIS clusters.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2018-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package cli

import (
	"fmt"
	"os"

	"github.com/NVIDIA/aistore/api"
	"github.com/NVIDIA/aistore/api/authn"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmd/cli/config"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/debug"
	"github.com/NVIDIA/aistore/tools/docker"
)

var loggedUserToken string

func Init(args []string) (err error) {
	gcfg, err = config.Load(args, cmdReset)
	if err != nil {
		return err
	}

	// auth
	token := os.Getenv(env.AisAuthToken)
	tokenFile := os.Getenv(env.AisAuthTokenFile)

	if token != "" && tokenFile != "" {
		fmt.Fprintf(os.Stderr, "Warning: both `%s` and `%s` are set, using `%s`\n", env.AisAuthToken, env.AisAuthTokenFile, env.AisAuthToken)
	}

	loggedUserToken, _ = authn.LoadToken("") // No error handling as token might not be needed

	// http clients: the main one and the auth, if enabled
	clusterURL = getClusterEndpoint(gcfg)

	var (
		cargs = cmn.TransportArgs{
			DialTimeout:   gcfg.Timeout.TCPTimeout,
			ClientTimeout: gcfg.Timeout.HTTPTimeout,
		}
		sargs = clientTLSArgs()
	)

	apiBP = api.BaseParams{
		URL:   clusterURL,
		Token: loggedUserToken,
		UA:    ua,
	}
	if cos.IsHTTPS(clusterURL) {
		// TODO -- FIXME: gcfg.WarnTLS("aistore at " + clusterURL)
		clientTLS = cmn.NewClientTLS(cargs, sargs, false /*intra-cluster*/)
		apiBP.Client = clientTLS
	} else {
		clientH = cmn.NewClient(cargs)
		apiBP.Client = clientH
	}

	if authnURL := cliAuthnURL(gcfg); authnURL != "" {
		authParams = api.BaseParams{
			URL:   authnURL,
			Token: loggedUserToken,
			UA:    ua,
		}
		if cos.IsHTTPS(authnURL) {
			if clientTLS == nil {
				// TODO -- FIXME: gcfg.WarnTLS("AuthN at " + authnURL)
				clientTLS = cmn.NewClientTLS(cargs, sargs, false /*intra-cluster*/)
			}
			authParams.Client = clientTLS
		} else {
			if clientH == nil {
				clientH = cmn.NewClient(cargs)
			}
			authParams.Client = clientH
		}
	}
	return nil
}

func clientTLSArgs() (sargs cmn.TLSArgs) {
	sargs = cmn.TLSArgs{
		ClientCA:    gcfg.Cluster.ClientCA,
		Certificate: gcfg.Cluster.Certificate,
		Key:         gcfg.Cluster.CertKey,
		SkipVerify:  gcfg.Cluster.SkipVerifyCrt,
	}
	cmn.EnvToTLS(&sargs)
	return
}

// resolving order:
// 1. gcfg.Cluster.URL; if empty:
// 2. Proxy docker container IP address; if not successful:
// 3. Docker default; if not present:
// 4. Default as gcfg.Cluster.DefaultAISHost
func getClusterEndpoint(gcfg *config.Config) string {
	if envURL := os.Getenv(env.AisEndpoint); envURL != "" {
		return envURL
	}
	if gcfg.Cluster.URL != "" {
		return gcfg.Cluster.URL
	}

	if docker.IsRunning() {
		clustersIDs, err := docker.ClusterIDs()
		if err != nil {
			fmt.Fprintf(os.Stderr, dockerErrMsgFmt, err, gcfg.Cluster.DefaultDockerHost)
			return gcfg.Cluster.DefaultDockerHost
		}

		debug.Assert(len(clustersIDs) > 0, "There should be at least one cluster running, when docker running detected.")

		proxyGateway, err := docker.ClusterEndpoint(clustersIDs[0])
		if err != nil {
			fmt.Fprintf(os.Stderr, dockerErrMsgFmt, err, gcfg.Cluster.DefaultDockerHost)
			return gcfg.Cluster.DefaultDockerHost
		}

		if len(clustersIDs) > 1 {
			fmt.Fprintf(os.Stderr, "Multiple docker clusters running. Connected to %d via %s.\n", clustersIDs[0], proxyGateway)
		}

		return "http://" + proxyGateway + ":8080"
	}

	return gcfg.Cluster.DefaultAISHost
}
