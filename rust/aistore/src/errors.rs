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

/// Errors from requests to an AIS cluster.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum AisError {
    /// AIS responded with an error status.
    #[error("AIS returned status {status}: {message}")]
    #[non_exhaustive]
    Http {
        /// HTTP status code.
        status: u16,
        /// AIS error type, such as `ErrBckNotFound`, when the response includes one.
        code: Option<String>,
        /// Error message from the response, or the status reason if it has none.
        message: String,
    },

    /// The cluster sent a redirect that the client does not follow.
    #[error("redirect rejected: {reason}")]
    #[non_exhaustive]
    Redirect {
        /// Why the redirect was rejected.
        reason: String,
    },

    /// A connect, read, or request timeout expired.
    #[error("request timed out")]
    Timeout,

    /// The request could not be sent or its response could not be read.
    #[error("request failed")]
    Transport(#[source] BoxError),
}
