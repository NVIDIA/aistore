//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

use std::time::Duration;

pub(crate) const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
pub(crate) const DEFAULT_RESPONSE_HEADER_TIMEOUT: Duration = Duration::from_secs(20);
pub(crate) const USER_AGENT: &str = concat!("ais/rust/", env!("CARGO_PKG_VERSION"));

// Paths are relative to the endpoint so its path prefix is kept.
pub(crate) const URL_PATH_HEALTH: &str = "v1/health";

// Asks whether the primary is ready to start rebalancing the cluster.
pub(crate) const QPARAM_PRIMARY_READY_REB: &str = "prr";

pub(crate) const HDR_ERROR: &str = "Hdr-Error";

pub(crate) const MAX_REDIRECTS: usize = 5;
pub(crate) const MAX_ERROR_BODY: usize = 64 * 1024;
// Drain small redirect bodies so their connections return to the pool.
pub(crate) const MAX_REDIRECT_DRAIN: usize = 4 * 1024;
