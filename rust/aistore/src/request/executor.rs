//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

use std::time::Duration;

use reqwest::header::LOCATION;
use reqwest::{Method, Response, StatusCode};
use url::{Origin, Url};

use super::redirect::RedirectPolicy;
use crate::consts::{HDR_ERROR, MAX_ERROR_BODY, MAX_REDIRECT_DRAIN};
use crate::errors::AisError;
use crate::types::ErrorBody;

// Each redirect hop rebuilds the HTTP request from this description.
#[derive(Debug)]
pub(crate) struct Request {
    method: Method,
    path: String,
    query: Vec<(String, String)>,
}

impl Request {
    pub(crate) fn new(method: Method, path: impl Into<String>) -> Self {
        Self {
            method,
            path: path.into(),
            query: Vec::new(),
        }
    }

    pub(crate) fn query(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.query.push((key.into(), value.into()));
        self
    }
}

#[derive(Debug)]
pub(crate) struct RequestExecutor {
    http: reqwest::Client,
    endpoint: Url,
    redirects: RedirectPolicy,
    // reqwest's read timeout also bounds the upload until response headers
    // arrive, so the executor applies this to each wait instead.
    response_header_timeout: Duration,
    // reqwest enforces the connect timeout; including it here keeps the full
    // response header timeout for the wait after connecting.
    attempt_timeout: Duration,
    timeout: Option<Duration>,
}

impl RequestExecutor {
    pub(crate) fn new(
        http: reqwest::Client,
        endpoint: Url,
        redirect_origins: Vec<Origin>,
        connect_timeout: Duration,
        response_header_timeout: Duration,
        timeout: Option<Duration>,
    ) -> Self {
        Self {
            http,
            redirects: RedirectPolicy::new(endpoint.origin(), redirect_origins),
            endpoint,
            response_header_timeout,
            attempt_timeout: connect_timeout.saturating_add(response_header_timeout),
            timeout,
        }
    }

    pub(crate) fn endpoint(&self) -> &Url {
        &self.endpoint
    }

    // Return the final response if its status is successful.
    pub(crate) async fn execute(&self, request: &Request) -> Result<Response, AisError> {
        let send = self.send_following_redirects(request);
        match self.timeout {
            Some(timeout) => tokio::time::timeout(timeout, send)
                .await
                .map_err(|_| AisError::Timeout)?,
            None => send.await,
        }
    }

    async fn send_following_redirects(&self, request: &Request) -> Result<Response, AisError> {
        // Start at the endpoint so the proxy chooses the route.
        let mut url = self
            .endpoint
            .join(&request.path)
            .map_err(|err| AisError::Transport(err.into()))?;
        // Only the first URL gets the query; redirect locations carry their own.
        if !request.query.is_empty() {
            url.query_pairs_mut().extend_pairs(&request.query);
        }
        let mut followed = 0;
        loop {
            let response = self.attempt(request, &url).await?;
            let status = response.status();
            if status.is_success() {
                return Ok(response);
            }
            if !status.is_redirection() {
                return Err(self.error_from_response(response).await);
            }

            let next = self.redirects.next_url(
                &request.method,
                status,
                &url,
                response.headers().get(LOCATION),
                followed,
            )?;
            followed += 1;
            self.discard(response).await;
            url = next;
        }
    }

    async fn attempt(&self, request: &Request, url: &Url) -> Result<Response, AisError> {
        let send = self
            .http
            .request(request.method.clone(), url.clone())
            .send();
        // Valid only while requests have no body; with one, this would also
        // bound the upload.
        tokio::time::timeout(self.attempt_timeout, send)
            .await
            .map_err(|_| AisError::Timeout)?
            .map_err(Self::request_error)
    }

    async fn discard(&self, mut response: Response) {
        // A failed or oversized drain only means the connection is not reused.
        self.read_limited(&mut response, MAX_REDIRECT_DRAIN).await;
    }

    async fn error_from_response(&self, mut response: Response) -> AisError {
        let status = response.status();
        let mut body = self.read_limited(&mut response, MAX_ERROR_BODY).await;
        // HEAD responses carry the error in a header instead of the body.
        if body.is_empty()
            && let Some(header) = response.headers().get(HDR_ERROR)
        {
            body = header.as_bytes().to_vec();
        }
        Self::decode_error(status, &body)
    }

    // One deadline for the whole read so a slow sender cannot stall the
    // request; keeps whatever arrived before the deadline or a read error.
    async fn read_limited(&self, response: &mut Response, limit: usize) -> Vec<u8> {
        let mut body = Vec::new();
        let read = async {
            while body.len() < limit {
                let Ok(Some(chunk)) = response.chunk().await else {
                    break;
                };
                let len = chunk.len().min(limit - body.len());
                body.extend_from_slice(&chunk[..len]);
            }
        };
        let _ = tokio::time::timeout(self.response_header_timeout, read).await;
        body
    }

    fn request_error(err: reqwest::Error) -> AisError {
        if err.is_timeout() {
            AisError::Timeout
        } else {
            // reqwest includes the request URL, which can carry signed parameters.
            AisError::Transport(err.without_url().into())
        }
    }

    fn decode_error(status: StatusCode, body: &[u8]) -> AisError {
        if let Ok(ErrorBody { message, tcode }) = serde_json::from_slice::<ErrorBody>(body)
            && !message.is_empty()
        {
            return AisError::Http {
                status: status.as_u16(),
                code: tcode.filter(|code| !code.is_empty()),
                message,
            };
        }
        let text = String::from_utf8_lossy(body).trim().to_owned();
        let message = if text.is_empty() {
            status
                .canonical_reason()
                .unwrap_or("unknown status")
                .to_owned()
        } else {
            text
        };
        AisError::Http {
            status: status.as_u16(),
            code: None,
            message,
        }
    }
}
