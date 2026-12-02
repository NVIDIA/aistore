//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

use serde::Deserialize;

// Subset of the AIS error JSON (`cmn.ErrHTTP`).
#[derive(Deserialize)]
pub(crate) struct ErrorBody {
    #[serde(default)]
    pub(crate) message: String,
    pub(crate) tcode: Option<String>,
}
