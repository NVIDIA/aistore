//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

use std::error::Error as StdError;

pub(crate) type BoxError = Box<dyn StdError + Send + Sync + 'static>;

/// Errors from [`ClientBuilder::build`](crate::ClientBuilder::build).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientBuildError {
    /// Invalid client configuration.
    #[error("invalid {setting}")]
    InvalidConfig {
        /// Invalid setting, such as `endpoint` or `bearer token`.
        setting: &'static str,
        /// Validation error.
        #[source]
        source: BoxError,
    },

    /// AIStore client initialization failed.
    #[error("failed to initialize the AIStore client")]
    ClientInit(#[source] BoxError),
}

impl ClientBuildError {
    pub(crate) fn config(setting: &'static str, source: impl Into<BoxError>) -> Self {
        Self::InvalidConfig {
            setting,
            source: source.into(),
        }
    }
}
