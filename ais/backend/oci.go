//go:build oci

// Package backend contains core/backend interface implementations for supported backend providers.
/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: MIT
 */
package backend

// ETag quoting:
// - native OCI returns bare ETags and requires bare If-Match values.
// - ociWriteConditions strips client-supplied quotes before forwarding.

// TODO:
// - add an OCI backend config file for transfer tuning and compartment defaults
//   - reduce/remove most of the existing "OCI_*" environment variables
// - reuse automatic MPU part buffers after each part finishes
// - include the largest object size in concurrent MPU/MPD tests
// - support OCI object versioning

import (
	"container/list"
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/NVIDIA/aistore/api/apc"
	"github.com/NVIDIA/aistore/api/env"
	"github.com/NVIDIA/aistore/cmn"
	"github.com/NVIDIA/aistore/cmn/cos"
	"github.com/NVIDIA/aistore/cmn/nlog"
	"github.com/NVIDIA/aistore/core"
	"github.com/NVIDIA/aistore/core/meta"
	"github.com/NVIDIA/aistore/stats"

	ocicmn "github.com/oracle/oci-go-sdk/v65/common"
	ociauth "github.com/oracle/oci-go-sdk/v65/common/auth"
	ocios "github.com/oracle/oci-go-sdk/v65/objectstorage"
)

const (
	// OCI user metadata keys for AIS checksums (stored via Opc-Meta- prefix)
	ociChecksumType = "ais-cksum-type"
	ociChecksumVal  = "ais-cksum-val"

	compartmentOCIDDefault   = ""            // This will trigger a failure on ListBuckets() calls
	configFilePathDefault    = ".oci/config" // relative to ${HOME}
	profileDefault           = "DEFAULT"
	maxPageSizeMin           = 1
	maxPageSizeMax           = 1000
	maxPageSizeDefault       = maxPageSizeMax
	mpdSegmentMaxSizeMin     = 4 * cos.KiB
	mpdSegmentMaxSizeMax     = 5 * cos.GiB
	mpdSegmentMaxSizeDefault = 256 * cos.MiB
	mpdThresholdMin          = 4 * cos.KiB
	mpdThresholdMax          = 5 * cos.GiB
	mpdThresholdDefault      = 512 * cos.MiB
	mpdMaxThreadsMin         = 1
	mpdMaxThreadsMax         = 64
	mpdMaxThreadsDefault     = 16
	mpuSegmentMaxSizeMin     = 4 * cos.KiB
	mpuSegmentMaxSizeMax     = 5 * cos.GiB
	mpuSegmentMaxSizeDefault = 256 * cos.MiB
	mpuThresholdMin          = 4 * cos.KiB
	mpuThresholdMax          = 5 * cos.GiB
	mpuThresholdDefault      = 512 * cos.MiB
	mpuMaxThreadsMin         = 1
	mpuMaxThreadsMax         = 64
	mpuMaxThreadsDefault     = 16
	mpThreadPoolSizeMin      = 1
	mpThreadPoolSizeMax      = 16384
	mpThreadPoolSizeDefault  = 1024
)

type mpChildIf interface {
	Run()
}

type ocibp struct {
	sync.Mutex            // serializes access to .mpChildPendingList & .mpChildActiveCount
	t                     core.TargetPut
	configurationProvider ocicmn.ConfigurationProvider
	clientsMu             sync.Mutex
	defaultRegion         string
	compartmentOCID       string
	maxPageSize           int64
	mpdSegmentMaxSize     int64
	mpdThreshold          int64
	mpdMaxThreads         int64
	mpuSegmentMaxSize     int64
	mpuThreshold          int64
	mpuMaxThreads         int64
	mpThreadPoolSize      int64
	mpChildPendingList    *list.List
	mpChildActiveCount    int64
	clients               sync.Map // map[string]*ocios.ObjectStorageClient, keyed by region
	namespace             string
	base
}

// interface guard
var _ core.Backend = (*ocibp)(nil)

var newOCIInstancePrincipalProvider = func(region string) (ocicmn.ConfigurationProvider, error) {
	if region == "" {
		return ociauth.InstancePrincipalConfigurationProvider()
	}
	return ociauth.InstancePrincipalConfigurationProviderForRegion(ocicmn.StringToRegion(region))
}

func NewOCI(t core.TargetPut, tstats stats.Tracker, startingUp bool) (core.Backend, error) {
	bp := &ocibp{
		t:                  t,
		mpChildPendingList: list.New(),
		base:               base{provider: apc.OCI},
	}

	if err := bp.fetchCliConfig(); err != nil {
		_, err = ociErrorToAISError("NewOCI(fetch cli config)", "", "", "", err, nil)
		return nil, err
	}
	if err := bp.fetchTuningENVs(); err != nil {
		_, err = ociErrorToAISError("NewOCI(fetch tuning envs)", "", "", "", err, nil)
		return nil, err
	}

	client, _, err := bp.ociClient(nil)
	if err != nil {
		_, err = ociErrorToAISError("NewOCI(client create)", "", "", "", err, nil)
		return nil, err
	}
	resp, err := client.GetNamespace(context.Background(), ocios.GetNamespaceRequest{})
	if err != nil {
		_, err = ociErrorToAISError("NewOCI(GetNamespace)", "", "", "", err, resp)
		return nil, err
	}

	bp.namespace = *resp.Value

	bp.base.init(t.Snode(), tstats, startingUp)

	return bp, nil
}

// fetchCliConfig populates bp with configurationProvider and compartmentOCID fetched
// from ENVs. By default, it resolves user-principal auth via an OCI CLI config file
// (selected via the optional OCI_CLI_CONFIG_FILE ENV or default ~/.oci/config). When
// OCI_INSTANCE_PRINCIPAL_AUTH is set to a true value, it instead uses OCI's instance
// principal provider and skips CLI config loading entirely.
//
// OCI's CLI also supports configuration of a default Profile and a CompartmentOCID
// in an rcFile, but we will not support that here. The Profile may already be selected
// via the OCI_CLI_PROFILE ENV. The CompartmentOCID more properly should derive from
// specific Bucket Props.
//
// Should the need arise to support OCI's CLI rcFile (optionally selected via an
// OCI_CLI_RC_FILE ENV that defaults to ~/.oci/oci_cli_rc), it (like the configFile)
// is in so-called INI file format. A default for the Profile is found at
// [OCI_CLI_SETTINGS]default_profile. That Profile (defaults to "DEFAULT") would still
// be overridden by the presence of a (non-empty) OCI_CLI_PROFILE ENV. The selected
// or defaulted Profile would then define a section in the rcFile (as it does in the
// configFile) with a key named "compartment-id". That value of that key would be used
// if the OCI_COMPARTMENT_OCID ENV is not set or empty. Parsing the rcFile is apparently
// not currently supported by the OCI SDK. As such, a tool like gopkg.in/ini.v1 may be
// used.
func (bp *ocibp) fetchCliConfig() (err error) {
	var (
		configFileProvider ocicmn.ConfigurationProvider
		fingerprint        string
		instancePrincipal  bool
		privateKey         string
		profile            string
		region             string
		tenancyOCID        string
		userOCID           string
	)

	if instancePrincipal, err = bp.useInstancePrincipalAuth(); err != nil {
		return err
	}

	if profile = os.Getenv(env.OCIProfile); profile == "" {
		profile = profileDefault
	}

	bp.compartmentOCID = os.Getenv(env.OCICompartmentOCID)
	region = os.Getenv(env.OCIRegion)

	if instancePrincipal {
		if bp.configurationProvider, err = newOCIInstancePrincipalProvider(region); err != nil {
			return err
		}
		if region == "" {
			if region, err = bp.configurationProvider.Region(); err != nil {
				return err
			}
		}
		if region == "" {
			return fmt.Errorf("missing OCI region: set %s or ensure instance principal resolves a default region", env.OCIRegion)
		}
		bp.defaultRegion = region
		return nil
	}

	configFilePath := os.Getenv(env.OCIConfigFilePath)
	if configFilePath == "" {
		configFilePath = filepath.Join(os.Getenv("HOME"), configFilePathDefault)
	}
	if configFileProvider, err = ocicmn.ConfigurationProviderFromFileWithProfile(configFilePath, profile, ""); err != nil {
		return err
	}

	if tenancyOCID = os.Getenv(env.OCITenancyOCID); tenancyOCID == "" {
		valueFromConfigFile, err := configFileProvider.TenancyOCID()
		if err == nil {
			tenancyOCID = valueFromConfigFile
		}
	}
	if userOCID = os.Getenv(env.OCIUserOCID); userOCID == "" {
		valueFromConfigFile, err := configFileProvider.UserOCID()
		if err == nil {
			userOCID = valueFromConfigFile
		}
	}
	if region == "" {
		valueFromConfigFile, err := configFileProvider.Region()
		if err == nil {
			region = valueFromConfigFile
		}
	}
	if fingerprint = os.Getenv(env.OCIFingerprint); fingerprint == "" {
		valueFromConfigFile, err := configFileProvider.KeyFingerprint()
		if err == nil {
			fingerprint = valueFromConfigFile
		}
	}
	if privateKey = os.Getenv(env.OCIPrivateKey); privateKey == "" {
		valueFromConfigFile, err := configFileProvider.PrivateRSAKey()
		if err == nil {
			priKeyBytes := x509.MarshalPKCS1PrivateKey(valueFromConfigFile)
			priKeyPEM := pem.EncodeToMemory(
				&pem.Block{
					Type:  "RSA_PRIVATE_KEY",
					Bytes: priKeyBytes,
				})
			privateKey = string(priKeyPEM)
		}
	}

	bp.configurationProvider = ocicmn.NewRawConfigurationProvider(
		tenancyOCID,
		userOCID,
		region,
		fingerprint,
		privateKey,
		nil,
	)
	if region == "" {
		return fmt.Errorf("missing OCI region: set %s or configure region in %s", env.OCIRegion, configFilePath)
	}
	bp.defaultRegion = region

	return nil
}

func (*ocibp) useInstancePrincipalAuth() (bool, error) {
	s := os.Getenv(env.OCIInstancePrincipalAuth)
	if s == "" {
		return false, nil
	}
	enabled, err := cos.ParseBool(s)
	if err != nil {
		return false, fmt.Errorf("env '%s=%s' not parse-able: %v", env.OCIInstancePrincipalAuth, s, err)
	}
	return enabled, nil
}

func (bp *ocibp) fetchTuningENVs() error {
	if err := bp.set(env.OCIMaxPageSize, maxPageSizeMin, maxPageSizeMax, maxPageSizeDefault, &bp.maxPageSize); err != nil {
		return err
	}
	if err := bp.set(env.OCIMaxDownloadSegmentSize, mpdSegmentMaxSizeMin, mpdSegmentMaxSizeMax,
		mpdSegmentMaxSizeDefault, &bp.mpdSegmentMaxSize); err != nil {
		return err
	}
	if err := bp.set(env.OCIMultiPartDownloadThreshold, mpdThresholdMin, mpdThresholdMax,
		mpdThresholdDefault, &bp.mpdThreshold); err != nil {
		return err
	}
	if err := bp.set(env.OCIMultiPartDownloadMaxThreads, mpdMaxThreadsMin, mpdMaxThreadsMax,
		mpdMaxThreadsDefault, &bp.mpdMaxThreads); err != nil {
		return err
	}
	if err := bp.set(env.OCIMaxUploadSegmentSize, mpuSegmentMaxSizeMin, mpuSegmentMaxSizeMax,
		mpuSegmentMaxSizeDefault, &bp.mpuSegmentMaxSize); err != nil {
		return err
	}
	if err := bp.set(env.OCIMultiPartUploadThreshold, mpuThresholdMin, mpuThresholdMax,
		mpuThresholdDefault, &bp.mpuThreshold); err != nil {
		return err
	}
	if err := bp.set(env.OCIMultiPartUploadMaxThreads, mpuMaxThreadsMin, mpuMaxThreadsMax,
		mpuMaxThreadsDefault, &bp.mpuMaxThreads); err != nil {
		return err
	}

	return bp.set(env.OCIMultiPartThreadPoolSize, mpThreadPoolSizeMin, mpThreadPoolSizeMax, mpThreadPoolSizeDefault, &bp.mpThreadPoolSize)
}

func (*ocibp) set(envName string, envMin, envMax, envDefault int64, out *int64) error {
	s := os.Getenv(envName)
	if s == "" {
		*out = envDefault
		return nil
	}
	val, err := cos.ParseSize(s, "")
	switch {
	case err != nil:
		return fmt.Errorf("env '%s=%s' not parse-able: %v", envName, s, err)
	case val < 0:
		return fmt.Errorf("env '%s=%s' cannot be negative", envName, s)
	case val < envMin:
		return fmt.Errorf("env '%s=%s' cannot be less than %d", envName, s, envMin)
	case val > envMax:
		return fmt.Errorf("env '%s=%s' cannot be greater than %d", envName, s, envMax)
	}
	*out = val
	return nil
}

const ociErrPrefix = "oci-error"

func ociErrorToAISError(op, bucketName, objectPath, byteRange string, errIn error, respOrStatus any) (int, error) {
	var (
		errOut      error
		ok          bool
		path        string
		rawResponse *http.Response
		statusCode  int
	)

	if respOrStatus == nil {
		statusCode = 0
	} else {
		statusCode, ok = respOrStatus.(int)
		if !ok {
			switch resp := respOrStatus.(type) {
			case *http.Response:
				rawResponse = resp
			case ocios.AbortMultipartUploadResponse:
				rawResponse = resp.RawResponse
			case ocios.CommitMultipartUploadResponse:
				rawResponse = resp.RawResponse
			case ocios.CreateMultipartUploadResponse:
				rawResponse = resp.RawResponse
			case ocios.DeleteObjectResponse:
				rawResponse = resp.RawResponse
			case ocios.GetNamespaceResponse:
				rawResponse = resp.RawResponse
			case ocios.GetObjectResponse:
				rawResponse = resp.RawResponse
			case ocios.HeadBucketResponse:
				rawResponse = resp.RawResponse
			case ocios.HeadObjectResponse:
				rawResponse = resp.RawResponse
			case ocios.ListBucketsResponse:
				rawResponse = resp.RawResponse
			case ocios.ListObjectsResponse:
				rawResponse = resp.RawResponse
			case ocios.PutObjectResponse:
				rawResponse = resp.RawResponse
			case ocios.UploadPartResponse:
				rawResponse = resp.RawResponse
			default:
				rawResponse = nil
			}

			if rawResponse == nil {
				statusCode = 0
			} else {
				statusCode = rawResponse.StatusCode
			}
		}
	}

	switch statusCode {
	case http.StatusRequestedRangeNotSatisfiable:
		errOut = cos.NewErrRangeNotSatisfiable(errIn, []string{byteRange}, 0)
	case http.StatusPreconditionFailed:
		errOut = cos.NewErrPreconditionFailed(errIn)
	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		errOut = cmn.NewErrTooManyRequests(errIn, statusCode)
	default:
		if bucketName == "" {
			path = objectPath // possibly itself also ""
		} else {
			if objectPath == "" {
				path = bucketName
			} else {
				path = bucketName + "/" + objectPath
			}
		}
		errOut = cmn.NewErrFailedTo(nil, "oci-backend: "+op, path, errIn)
	}

	if cmn.Rom.V(5, cos.ModBackend) {
		nlog.InfoDepth(1, "begin "+ociErrPrefix+" =========================")
		nlog.InfoDepth(1, errOut)
		nlog.InfoDepth(1, "end "+ociErrPrefix+" ===========================")
	}

	return backendErrStatus(statusCode), errOut
}

func ociClientToAISError(op, bucketName, objectPath string, err error) (int, error) {
	ecode, err := ociErrorToAISError(op+"(client create)", bucketName, objectPath, "", err, nil)
	if ecode == 0 {
		ecode = http.StatusInternalServerError
	}
	return ecode, err
}

func (bp *ocibp) pooledLaunchChild(mpChild mpChildIf) {
	bp.Lock()
	if bp.mpChildActiveCount < bp.mpThreadPoolSize {
		bp.mpChildActiveCount++
		bp.Unlock()
		go bp.pooledLaunchChildRunner(mpChild)
	} else {
		_ = bp.mpChildPendingList.PushBack(mpChild)
		bp.Unlock()
	}
}

func (bp *ocibp) pooledLaunchChildRunner(mpChild mpChildIf) {
	for {
		mpChild.Run()
		bp.Lock()
		le := bp.mpChildPendingList.Front()
		if le == nil {
			bp.mpChildActiveCount--
			bp.Unlock()
			return
		}
		bp.mpChildPendingList.Remove(le)
		mpChild = le.Value.(mpChildIf)
		bp.Unlock()
	}
}

func (bp *ocibp) regionForBck(bck *cmn.Bck) string {
	if bck != nil && bck.Props != nil && bck.Props.Extra.OCI.Region != "" {
		return bck.Props.Extra.OCI.Region
	}
	return bp.defaultRegion
}

func (bp *ocibp) ociClient(bck *cmn.Bck) (*ocios.ObjectStorageClient, string, error) {
	region := bp.regionForBck(bck)
	if v, ok := bp.clients.Load(region); ok {
		return v.(*ocios.ObjectStorageClient), region, nil
	}

	bp.clientsMu.Lock()
	defer bp.clientsMu.Unlock()

	if v, ok := bp.clients.Load(region); ok {
		return v.(*ocios.ObjectStorageClient), region, nil
	}

	resolved := ocicmn.StringToRegion(region)
	if _, err := resolved.RealmID(); err != nil || strings.Contains(string(resolved), ".") {
		return nil, region, fmt.Errorf("invalid OCI region %q", region)
	}
	client, err := ocios.NewObjectStorageClientWithConfigurationProvider(bp.configurationProvider)
	if err != nil {
		return nil, region, err
	}
	if region != "" {
		client.SetRegion(region)
	}
	// operator setting (OCI_SDK_DEFAULT_RETRY_ENABLED or GlobalRetry) takes precedence
	if client.RetryPolicy() == nil {
		rp := sdkRetryDflt.oci()
		client.Configuration.RetryPolicy = &rp
	}
	bp.clients.Store(region, &client)
	return &client, region, nil
}

// as core.Backend --------------------------------------------------------------

func (bp *ocibp) ListObjects(ctx context.Context, bck *meta.Bck, msg *apc.LsoMsg, lst *cmn.LsoRes) (int, error) {
	var (
		cloudBck            = bck.RemoteBck()
		continuationToken   string
		customKVs           cos.StrKVs
		delimiter           = string("/")
		fields              string
		fieldsIncludesOther bool
		fieldsIncludesSize  bool
		h                   = cmn.BackendHelpers.OCI
		limitAsInt          int
		noDirsFlag          = msg.IsFlagSet(apc.LsNoDirs)
		req                 = ocios.ListObjectsRequest{
			RequestMetadata: ociReqMeta(ctx),
			NamespaceName:   &bp.namespace,
			BucketName:      &cloudBck.Name,
			Limit:           &limitAsInt,
			Fields:          &fields,
		}
	)
	lst.ContinuationToken = ""

	client, _, err := bp.ociClient(cloudBck)
	if err != nil {
		return ociClientToAISError("ListObjects", cloudBck.Name, msg.Prefix, err)
	}

	if msg.Prefix != "" {
		req.Prefix = &msg.Prefix
	}
	if msg.IsFlagSet(apc.LsNoRecursion) {
		req.Delimiter = &delimiter
	}

	switch {
	case msg.IsFlagSet(apc.LsNameOnly):
		fields = "name"
	case msg.IsFlagSet(apc.LsNameSize):
		fields = "name,size"
		fieldsIncludesSize = true
	default:
		fields = "name,size,md5,etag,timeModified"
		fieldsIncludesSize = true
		fieldsIncludesOther = true
		customKVs = make(cos.StrKVs, 3)
	}

	// Set limitAsInt as counting down cap on number of lst.Entries we will attempt to fill
	if (msg.PageSize == 0) || (int(bp.maxPageSize) < int(msg.PageSize)) {
		limitAsInt = int(bp.maxPageSize)
	} else {
		if msg.PageSize < maxPageSizeMin {
			return http.StatusInternalServerError,
				fmt.Errorf("msg.PageSize (%d) must be at least maxPageSizeMin (%d)", msg.PageSize, maxPageSizeMin)
		}
		limitAsInt = int(msg.PageSize)
	}

	// Initialize internal continuationToken to msg.ContinuationToken but adjusted during loop below
	continuationToken = msg.ContinuationToken

	lst.Entries = lst.Entries[:0]

	// Loop until end of list and/or limitAsInt has decremented to zero (based on len(lst.Entries))

	for limitAsInt > 0 {
		if continuationToken == "" {
			req.Start = nil
		} else {
			req.Start = &continuationToken
		}

		resp, err := client.ListObjects(ctx, req)
		if err != nil {
			return ociErrorToAISError("ListObjects", cloudBck.Name, msg.Prefix, "", err, resp)
		}

		// Note that we are trusting OCI to return a list of objects and, if present
		// (in the non-recursing delimiter case), "virtual" directories so as to not
		// exceed the total number requested. We can't simply truncate the list(s)
		// returned lest we our next continuationToken will skip some entries.

		if noDirsFlag {
			if len(resp.Objects) > limitAsInt {
				nlog.Warningf("OCI ListBuckets() returned %d objects (greater than the %d requested)\n", len(resp.Objects), limitAsInt)
				limitAsInt = 0
			} else {
				limitAsInt -= len(resp.Objects)
			}
		} else {
			if (len(resp.Objects) + len(resp.Prefixes)) > limitAsInt {
				nlog.Warningf("OCI ListBuckets() returned %d objects and %d prefixes (greater than the %d requested)\n",
					len(resp.Objects), len(resp.Prefixes), limitAsInt)
				limitAsInt = 0
			} else {
				limitAsInt -= len(resp.Objects) + len(resp.Prefixes)
			}
		}

		for _, en := range resp.Objects {
			lsoEnt := &cmn.LsoEnt{}
			lsoEnt.Name = *en.Name
			if fieldsIncludesSize && (en.Size != nil) {
				lsoEnt.Size = *en.Size
			}
			if fieldsIncludesOther {
				if v, ok := h.EncodeETag(en.Etag); ok {
					// [TODO] Validate whether lsoEnt.Checksum should be .Etag (aws) or .Md5 (gcp)
					// lsoEnt.Checksum = v
					customKVs[cmn.ETag] = v
				}
				if v, ok := h.EncodeCksum(en.Md5); ok {
					// [TODO] Validate whether lsoEnt.Checksum should be .Etag (aws) or .Md5 (gcp)
					lsoEnt.Checksum = v
					customKVs[cmn.MD5ObjMD] = v
				}
				if en.TimeModified != nil {
					customKVs[cmn.LsoLastModified] = en.TimeModified.Time.Format(time.RFC3339)
				}
				if len(customKVs) > 0 {
					lsoEnt.Custom = cmn.CustomMD2S(customKVs)
					clear(customKVs)
				}
			}
			lst.Entries = append(lst.Entries, lsoEnt)
		}

		if !noDirsFlag {
			for _, en := range resp.Prefixes {
				lsoEnt := &cmn.LsoEnt{}
				lsoEnt.Name = en
				lsoEnt.Flags = apc.EntryIsDir
				lst.Entries = append(lst.Entries, lsoEnt)
			}
		}

		if (resp.NextStartWith == nil) || (*resp.NextStartWith == "") {
			continuationToken = ""
			break
		}

		continuationToken = *resp.NextStartWith
	}

	lst.ContinuationToken = continuationToken

	return 0, nil
}

func (bp *ocibp) ListBuckets(_ cmn.QueryBcks) (cmn.Bcks, int, error) {
	client, _, err := bp.ociClient(nil)
	if err != nil {
		ecode, err := ociClientToAISError("ListBuckets", "", "", err)
		return nil, ecode, err
	}
	req := ocios.ListBucketsRequest{
		NamespaceName: &bp.namespace,
		CompartmentId: &bp.compartmentOCID,
	}
	resp, err := client.ListBuckets(context.Background(), req)
	if err != nil {
		ecode, err := ociErrorToAISError("ListBuckets", "", "", "", err, resp)
		return nil, ecode, err
	}
	bcks := make(cmn.Bcks, len(resp.Items))
	for idx, item := range resp.Items {
		bcks[idx] = cmn.Bck{
			Name:     *item.Name,
			Provider: apc.OCI,
		}
	}
	return bcks, 0, nil
}

func (bp *ocibp) PutObj(ctx context.Context, r io.ReadCloser, lom *core.LOM, oreq *http.Request) (int, error) {
	var (
		avoidingMPU bool // true if object size is not known or known to be <= bp.mpuThreshold
		cloudBck    = lom.Bck().RemoteBck()
		err         error
		objectAttrs = lom.ObjAttrs()
		objectSize  int64
	)
	ifMatch, ifNoneMatch, err := ociWriteConditions(oreq)
	if err != nil {
		_ = r.Close()
		return http.StatusBadRequest, err
	}
	client, _, err := bp.ociClient(cloudBck)
	if err != nil {
		_ = r.Close()
		return ociClientToAISError("PutObject", cloudBck.Name, lom.ObjName, err)
	}

	if objectAttrs == nil {
		avoidingMPU = true
	} else {
		objectSize = objectAttrs.Size
		avoidingMPU = (objectSize <= bp.mpuThreshold)
	}

	ociSetMetadata(lom.ObjAttrs(), ociPutMetadata(lom, oreq), ociPutContentType(lom, oreq))
	if !avoidingMPU {
		return bp.putObjViaMPU(r, lom, objectSize, oreq, ifMatch, ifNoneMatch, ociReqMeta(ctx))
	}

	req := ocios.PutObjectRequest{
		RequestMetadata: ociReqMeta(ctx),
		NamespaceName:   &bp.namespace,
		BucketName:      &cloudBck.Name,
		ObjectName:      &lom.ObjName,
		PutObjectBody:   r,
		IfMatch:         ifMatch,
		IfNoneMatch:     ifNoneMatch,
		OpcMeta:         ociPutMetadata(lom, oreq),
		ContentType:     ociPutContentType(lom, oreq),
	}

	resp, err := client.PutObject(ctx, req)
	// Note: in case PutObject() failed to close r...
	_ = r.Close()
	if err != nil {
		return ociWriteError("PutObject", cloudBck.Name, lom.ObjName, err, resp, ifMatch, ifNoneMatch)
	}

	h := cmn.BackendHelpers.OCI

	lom.SetCustomKey(apc.HdrBackendProvider, apc.OCI)
	if v, ok := h.EncodeETag(resp.ETag); ok {
		lom.SetCustomKey(cmn.ETag, v)
	}
	if v, ok := h.EncodeCksum(resp.OpcContentMd5); ok {
		lom.SetCustomKey(cmn.MD5ObjMD, v)
	}

	return 0, nil
}

func (bp *ocibp) DeleteObj(ctx context.Context, lom *core.LOM) (int, error) {
	cloudBck := lom.Bck().RemoteBck()
	client, _, err := bp.ociClient(cloudBck)
	if err != nil {
		return ociClientToAISError("DeleteObject", cloudBck.Name, lom.ObjName, err)
	}
	req := ocios.DeleteObjectRequest{
		RequestMetadata: ociReqMeta(ctx),
		NamespaceName:   &bp.namespace,
		BucketName:      &cloudBck.Name,
		ObjectName:      &lom.ObjName,
	}

	resp, err := client.DeleteObject(ctx, req)
	if err != nil {
		return ociErrorToAISError("DeleteObject", cloudBck.Name, lom.ObjName, "", err, resp)
	}
	return 0, nil
}

func (bp *ocibp) HeadBucket(ctx context.Context, bck *meta.Bck) (cos.StrKVs, int, error) {
	cloudBck := bck.RemoteBck()
	client, region, err := bp.ociClient(cloudBck)
	if err != nil {
		ecode, err := ociClientToAISError("HeadBucket", cloudBck.Name, "", err)
		return nil, ecode, err
	}
	req := ocios.HeadBucketRequest{
		RequestMetadata: ociReqMeta(ctx),
		NamespaceName:   &bp.namespace,
		BucketName:      &cloudBck.Name,
	}

	resp, err := client.HeadBucket(ctx, req)
	if err != nil {
		ecode, err := ociErrorToAISError("HeadBucket", cloudBck.Name, "", "", err, resp)
		return nil, ecode, err
	}

	bckProps := make(cos.StrKVs, 3)
	bckProps[apc.HdrBackendProvider] = apc.OCI
	if cloudBck.Props != nil && cloudBck.Props.Extra.OCI.Region != "" {
		bckProps[apc.HdrOCIRegion] = region
	}
	bckProps[apc.HdrBucketVerEnabled] = "false" // [TODO] At some point, if needed, add support for bucket versioning

	return bckProps, 0, nil
}

func (bp *ocibp) HeadObj(ctx context.Context, lom *core.LOM, _ *http.Request) (*cmn.ObjAttrs, int, error) {
	h := cmn.BackendHelpers.OCI
	cloudBck := lom.Bck().RemoteBck()
	client, _, err := bp.ociClient(cloudBck)
	if err != nil {
		ecode, err := ociClientToAISError("HeadObject", cloudBck.Name, lom.ObjName, err)
		return nil, ecode, err
	}
	req := ocios.HeadObjectRequest{
		RequestMetadata: ociReqMeta(ctx),
		NamespaceName:   &bp.namespace,
		BucketName:      &cloudBck.Name,
		ObjectName:      &lom.ObjName,
	}

	resp, err := client.HeadObject(ctx, req)
	if err != nil {
		ecode, err := ociErrorToAISError("HeadObject", cloudBck.Name, lom.ObjName, "", err, resp)
		return nil, ecode, err
	}

	oa := &cmn.ObjAttrs{
		CustomMD: make(cos.StrKVs, 8),
		Size:     resp.RawResponse.ContentLength,
	}
	oa.SetCustomKey(cmn.SourceObjMD, apc.OCI)
	if v, ok := h.EncodeETag(resp.ETag); ok {
		oa.SetCustomKey(cmn.ETag, v)
	}
	if v, ok := h.EncodeCksum(resp.ContentMd5); ok {
		oa.SetCustomKey(cmn.MD5ObjMD, v)
	}
	if mtime := resp.LastModified; mtime != nil {
		oa.SetCustomKey(cos.HdrLastModified, fmtHdrTime(mtime.Time))
	}

	oa.Cksum = ociSetMetadata(oa, resp.OpcMeta, resp.ContentType)

	return oa, 0, nil
}

// Preserve user metadata when uploads originate from a request or cached LOM.
func ociPutMetadata(lom *core.LOM, oreq *http.Request) map[string]string {
	md := ociDecodeUserMetadata(ociPutHeaders(lom, oreq))
	if md == nil {
		md = make(map[string]string, 2)
	}
	// User input must never replace the checksum written by AIStore.
	md[ociChecksumType], md[ociChecksumVal] = lom.Checksum().Get()
	return md
}

// Forwarded copies carry serialized object attributes; their Content-Type describes the transport.
func ociPutHeaders(lom *core.LOM, oreq *http.Request) http.Header {
	if oreq == nil {
		header := make(http.Header)
		for k, v := range lom.GetCustomMD() {
			header.Set(k, v)
		}
		return header
	}
	header := oreq.Header.Clone()
	if header == nil {
		header = make(http.Header)
	}
	for _, kv := range oreq.Header.Values(apc.HdrObjCustomMD) {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			continue // Already validated by ObjAttrs.FromHeader before the backend PUT.
		}
		k = http.CanonicalHeaderKey(k)
		_, present := header[k]
		if !present || k == cos.HdrContentType && cmn.IsDefaultContentType(header.Get(k)) {
			header.Set(k, v)
		}
	}
	return header
}

// Keep regular PUT/GET normalization local: shared OCI helpers also serve explicit S3 multipart uploads.
func ociDecodeUserMetadata(header http.Header) map[string]string {
	md := cmn.BackendHelpers.OCI.DecodeMetadata(header)
	for k, v := range cmn.BackendHelpers.Amazon.DecodeMetadata(header) {
		if md == nil {
			md = make(map[string]string)
		}
		md[k] = v // S3 headers take precedence over native OCI headers.
	}
	for k := range md {
		if ociIsInternalMetadata(k) {
			delete(md, k)
		}
	}
	return md
}

func ociEncodeUserMetadata(md map[string]string) map[string]string {
	userMD := make(map[string]string, len(md))
	for k, v := range md {
		if !ociIsInternalMetadata(k) {
			userMD[k] = v
		}
	}
	return cmn.BackendHelpers.Amazon.EncodeMetadata(userMD)
}

func ociIsInternalMetadata(k string) bool {
	k = strings.ToLower(k)
	k = strings.TrimPrefix(k, strings.ToLower(cmn.OCIHeaderMetaPrefix))
	k = strings.TrimPrefix(k, strings.ToLower(cmn.AwsHeaderMetaPrefix))
	return strings.HasPrefix(k, strings.ToLower(apc.HdrPrefixAIS))
}

// Unlike PutObject's header map, multipart creation requires prefixed JSON keys.
func ociMptMetadata(md map[string]string) map[string]string {
	metadata := make(map[string]string, len(md))
	for k, v := range md {
		metadata[strings.ToLower(cmn.OCIHeaderMetaPrefix+k)] = v
	}
	return metadata
}

func ociPutContentType(lom *core.LOM, oreq *http.Request) *string {
	if v := ociPutHeaders(lom, oreq).Get(cos.HdrContentType); v != "" {
		return &v
	}
	return nil
}

func ociSetMetadata(oa *cmn.ObjAttrs, md map[string]string, contentType *string) *cos.Cksum {
	for k := range oa.CustomMD {
		key := http.CanonicalHeaderKey(k)
		if strings.HasPrefix(key, cmn.AwsHeaderMetaPrefix) || strings.HasPrefix(key, cmn.OCIHeaderMetaPrefix) {
			oa.DelCustomKey(k)
		}
	}
	for k, v := range ociEncodeUserMetadata(md) {
		oa.SetCustomKey(k, v)
	}
	if contentType == nil {
		oa.SetContentType("")
	} else {
		oa.SetContentType(*contentType)
	}
	if ty, ok := md[ociChecksumType]; ok {
		if value, ok := md[ociChecksumVal]; ok {
			return cos.NewCksum(ty, value)
		}
	}
	return nil
}

func (bp *ocibp) GetObj(ctx context.Context, lom *core.LOM, owt cmn.OWT, _ *http.Request) (int, error) {
	res := bp.GetObjReader(ctx, lom, 0, 0)
	if res.Err != nil {
		return res.ErrCode, res.Err
	}

	putParams := allocPutParams(&res, owt)
	err := bp.t.PutObject(lom, putParams)
	core.FreePutParams(putParams)

	return 0, err
}

func (bp *ocibp) GetObjReader(ctx context.Context, lom *core.LOM, offset, length int64, pin ...*core.ObjPin) (res core.GetReaderResult) {
	dl, ctx := newRdl(ctx, &bp.base, lom.Bck()) // read deadline (see rdl.go)
	defer dl.fini(&res)

	var (
		attemptingMPD = (length == 0)
		cloudBck      = lom.Bck().RemoteBck()
		err           error
		rangeHeader   string
	)
	client, _, err := bp.ociClient(cloudBck)
	if err != nil {
		res.ErrCode, res.Err = ociClientToAISError("GetObject", cloudBck.Name, lom.ObjName, err)
		return res
	}

	req := ocios.GetObjectRequest{
		RequestMetadata: ociReqMeta(ctx),
		NamespaceName:   &bp.namespace,
		BucketName:      &cloudBck.Name,
		ObjectName:      &lom.ObjName,
	}
	if attemptingMPD {
		rangeHeader = cmn.MakeRangeHdr(0, bp.mpdThreshold)
		req.Range = &rangeHeader
	} else {
		rangeHeader = cmn.MakeRangeHdr(offset, length)
		req.Range = &rangeHeader
		if p := core.RangePin(pin); p != nil && p.ETag != "" {
			req.IfMatch = &p.ETag
		}
	}

	var cancel context.CancelFunc
	if attemptingMPD {
		ctx, cancel = context.WithCancel(ctx) // includes the initial part, before MPD exists
		defer func() {
			if res.Err != nil {
				cancel()
			}
		}()
	}
	resp, err := client.GetObject(ctx, req)
	if err != nil {
		res.ErrCode, res.Err = ociErrorToAISError("GetObject", cloudBck.Name, lom.ObjName, rangeHeader, err, resp)
		return res
	}

	if attemptingMPD {
		h := cmn.BackendHelpers.OCI
		lom.SetCustomKey(cmn.SourceObjMD, apc.OCI)
		if v, ok := h.EncodeETag(resp.ETag); ok {
			lom.SetCustomKey(cmn.ETag, v)
		}
		if v, ok := h.EncodeCksum(resp.ContentMd5); ok {
			lom.SetCustomKey(cmn.MD5ObjMD, v)
		}
		if mtime := resp.LastModified; mtime != nil {
			lom.SetCustomKey(cmn.LsoLastModified, fmtLsoTime(mtime.Time))
			lom.SetCustomKey(cos.HdrLastModified, fmtHdrTime(mtime.Time))
		}
		expCksum := ociSetMetadata(lom.ObjAttrs(), resp.OpcMeta, resp.ContentType)

		res = bp.getObjReaderViaMPD(ctx, cancel, lom, client, &resp)
		res.ExpCksum = expCksum
		if res.Err != nil {
			cancel()
			cmn.CloseRemote(resp.Content, lom, 4, cos.ModBackend)
		}
		return res
	}

	res.R = resp.Content
	res.Size = *resp.ContentLength
	return res
}

//
// sdkRetry => OCI retry policy
//

// per call: single attempt (see sdkRetryNone); takes precedence over client policy
var ociNoRetry = sdkRetryNone.oci()

func ociReqMeta(ctx context.Context) (md ocicmn.RequestMetadata) {
	if cmn.IsNoRetry(ctx) {
		md.RetryPolicy = &ociNoRetry
	}
	return md
}

// SDK default backoff (no eventual-consistency retries)
func (sr *sdkRetry) oci() ocicmn.RetryPolicy {
	if sr.maxAttempts <= 1 {
		return ocicmn.NoRetryPolicy()
	}
	opts := []ocicmn.RetryPolicyOption{
		ocicmn.ReplaceWithValuesFromRetryPolicy(ocicmn.DefaultRetryPolicyWithoutEventualConsistency()),
		ocicmn.WithMaximumNumberAttempts(uint(sr.maxAttempts)),
	}
	if sr.noBackoff {
		opts = append(opts, ocicmn.WithFixedBackoff(0))
	}
	return ocicmn.NewRetryPolicyWithOptions(opts...)
}
