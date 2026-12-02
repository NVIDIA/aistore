//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

use reqwest::header::HeaderValue;
use reqwest::{Method, StatusCode};
use url::{Origin, Url};

use crate::consts::MAX_REDIRECTS;
use crate::errors::AisError;

#[derive(Debug)]
pub(super) struct RedirectPolicy {
    endpoint: Origin,
    allowed: Vec<Origin>,
}

impl RedirectPolicy {
    pub(super) fn new(endpoint: Origin, allowed: Vec<Origin>) -> Self {
        Self { endpoint, allowed }
    }

    // Validate the destination before any credentials or data are sent to it.
    // `followed` counts the redirects already followed for this request.
    pub(super) fn next_url(
        &self,
        method: &Method,
        status: StatusCode,
        current: &Url,
        location: Option<&HeaderValue>,
        followed: usize,
    ) -> Result<Url, AisError> {
        let preserves_method = match status {
            StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT => true,
            StatusCode::MOVED_PERMANENTLY | StatusCode::FOUND => {
                *method == Method::GET || *method == Method::HEAD
            }
            _ => false,
        };
        if !preserves_method {
            return Err(Self::rejected(format!(
                "unsupported status {status} for {method}"
            )));
        }

        let location = location
            .ok_or_else(|| Self::rejected("missing Location header"))?
            .to_str()
            .map_err(|_| Self::rejected("invalid Location header"))?;
        let next = current
            .join(location)
            .map_err(|_| Self::rejected("invalid Location header"))?;

        if !matches!(next.scheme(), "http" | "https") {
            return Err(Self::rejected("scheme must be http or https"));
        }
        if current.scheme() == "https" && next.scheme() == "http" {
            return Err(Self::rejected("redirect from HTTPS to HTTP"));
        }
        if !next.username().is_empty() || next.password().is_some() {
            return Err(Self::rejected("credentials in Location header"));
        }
        let origin = next.origin();
        if origin != self.endpoint && !self.allowed.contains(&origin) {
            return Err(Self::rejected(format!(
                "origin {} is not allowed",
                origin.ascii_serialization()
            )));
        }
        if followed >= MAX_REDIRECTS {
            return Err(Self::rejected("too many redirects"));
        }
        Ok(next)
    }

    // Messages never include the Location URL, which can carry signed parameters.
    fn rejected(reason: impl Into<String>) -> AisError {
        AisError::Redirect {
            reason: reason.into(),
        }
    }
}
