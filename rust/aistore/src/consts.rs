//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

use std::time::Duration;

pub(crate) const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
pub(crate) const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(20);
pub(crate) const USER_AGENT: &str = concat!("ais/rust/", env!("CARGO_PKG_VERSION"));
