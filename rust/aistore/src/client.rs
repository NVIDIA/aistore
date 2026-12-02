//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{self, HeaderMap, HeaderValue};
use reqwest::{Method, StatusCode};
use url::{Origin, Url};

use crate::consts::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_RESPONSE_HEADER_TIMEOUT, QPARAM_PRIMARY_READY_REB,
    URL_PATH_HEALTH, USER_AGENT,
};
use crate::errors::{AisError, BoxError, ClientBuildError};
use crate::request::{Request, RequestExecutor};

/// AIStore client configured to connect to a cluster's proxy endpoint.
///
/// Create a client with [`Client::builder`]. Reuse it across requests to share
/// HTTP connections. Cloning a client is cheap and shares its connections, so
/// clone it to use it from concurrent tasks.
#[derive(Clone, Debug)]
pub struct Client {
    executor: Arc<RequestExecutor>,
}

impl Client {
    /// Returns a builder for a client that sends requests to `endpoint`.
    ///
    /// `endpoint` is the URL of an AIS proxy, such as `http://localhost:8080`.
    /// It is validated by [`ClientBuilder::build`].
    pub fn builder(endpoint: impl Into<String>) -> ClientBuilder {
        ClientBuilder::new(endpoint.into())
    }

    /// Returns the AIS proxy URL that requests are sent to.
    #[must_use]
    pub fn endpoint(&self) -> &str {
        self.executor.endpoint().as_str()
    }

    /// Checks whether the cluster is up and its primary is ready to rebalance it.
    ///
    /// Returns `false` if the proxy responds that the cluster is not healthy,
    /// such as while it is starting up.
    ///
    /// # Errors
    ///
    /// Returns an [`AisError`] if the proxy cannot be reached, such as before it
    /// starts listening, or responds with an error other than not healthy.
    pub async fn is_healthy(&self) -> Result<bool, AisError> {
        let request =
            Request::new(Method::GET, URL_PATH_HEALTH).query(QPARAM_PRIMARY_READY_REB, "true");
        match self.executor.execute(&request).await {
            Ok(_) => Ok(true),
            // AIS returns 503 until the cluster has started and the primary is
            // ready to rebalance it.
            Err(AisError::Http { status, .. })
                if status == StatusCode::SERVICE_UNAVAILABLE.as_u16() =>
            {
                Ok(false)
            }
            Err(err) => Err(err),
        }
    }
}

/// Connection, authentication, and redirect settings for a [`Client`].
///
/// Start with [`Client::builder`], set any options, then call
/// [`build`](Self::build) to validate the settings and create the client.
#[derive(Clone)]
#[must_use = "a builder does nothing until `build` is called"]
pub struct ClientBuilder {
    endpoint: String,
    bearer_token: Option<String>,
    ca_cert_pem: Option<Vec<u8>>,
    redirect_origins: Vec<String>,
    connect_timeout: Duration,
    response_header_timeout: Duration,
    timeout: Option<Duration>,
}

impl ClientBuilder {
    fn new(endpoint: String) -> Self {
        Self {
            endpoint,
            bearer_token: None,
            ca_cert_pem: None,
            redirect_origins: Vec::new(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            response_header_timeout: DEFAULT_RESPONSE_HEADER_TIMEOUT,
            timeout: None,
        }
    }

    /// Sets the bearer token sent in the `Authorization` header of each request.
    pub fn bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    /// Sets the PEM-encoded CA certificates used to verify HTTPS connections.
    ///
    /// The certificates replace the system trust roots.
    pub fn ca_cert_pem(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.ca_cert_pem = Some(pem.into());
        self
    }

    /// Sets the origins, in `scheme://host[:port]` form, that the proxy may
    /// redirect requests to.
    ///
    /// Redirected requests include the bearer token, so list only trusted AIS
    /// nodes. Redirects within the endpoint's origin are always allowed. Each call
    /// replaces the previously set origins.
    pub fn allowed_redirect_origins<I>(mut self, origins: I) -> Self
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        self.redirect_origins = origins.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the timeout for establishing a connection.
    ///
    /// Defaults to 3 seconds.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets the maximum time to wait for response headers after connecting.
    ///
    /// The same limit applies to reading the body of each redirect or error
    /// response. Defaults to 20 seconds.
    pub fn response_header_timeout(mut self, timeout: Duration) -> Self {
        self.response_header_timeout = timeout;
        self
    }

    /// Sets the maximum time to receive a response, including redirects.
    ///
    /// No limit by default.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Builds the [`Client`].
    ///
    /// # Errors
    ///
    /// Returns [`ClientBuildError::InvalidConfig`] if a setting is invalid, such as an
    /// endpoint or redirect origin that is not an `http` or `https` URL, and
    /// [`ClientBuildError::ClientInit`] if the AIStore client cannot be initialized,
    /// including when the TLS backend rejects a CA certificate.
    pub fn build(self) -> Result<Client, ClientBuildError> {
        let endpoint = Self::parse_endpoint(&self.endpoint)
            .map_err(|e| ClientBuildError::config("endpoint", e))?;
        let https_only = endpoint.scheme() == "https";

        let redirect_origins = self
            .redirect_origins
            .iter()
            .map(|origin| Self::parse_origin(origin, https_only))
            .collect::<Result<_, _>>()
            .map_err(|e| ClientBuildError::config("redirect origin", e))?;

        let mut http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            // The executor follows redirects so it can restrict their origins.
            .redirect(reqwest::redirect::Policy::none())
            .https_only(https_only)
            .connect_timeout(self.connect_timeout)
            // Another crate can enable these reqwest features through Cargo
            // feature unification; the SDK returns stored bytes unchanged.
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd();

        if let Some(token) = &self.bearer_token {
            let value = Self::bearer_header(token)
                .map_err(|e| ClientBuildError::config("bearer token", e))?;
            http = http.default_headers(HeaderMap::from_iter([(header::AUTHORIZATION, value)]));
        }

        if let Some(pem) = &self.ca_cert_pem {
            let certs = reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|e| ClientBuildError::config("CA certificate", e))?;
            if certs.is_empty() {
                return Err(ClientBuildError::config(
                    "CA certificate",
                    "no certificates found in PEM data",
                ));
            }
            http = http.tls_certs_only(certs);
        }

        let http = http
            .build()
            .map_err(|e| ClientBuildError::ClientInit(e.into()))?;

        Ok(Client {
            executor: Arc::new(RequestExecutor::new(
                http,
                endpoint,
                redirect_origins,
                self.connect_timeout,
                self.response_header_timeout,
                self.timeout,
            )),
        })
    }

    fn parse_http_url(input: &str) -> Result<Url, BoxError> {
        let url = Url::parse(input)?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err("scheme must be http or https".into());
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err("credentials are not allowed in the URL".into());
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err("query and fragment are not allowed".into());
        }
        Ok(url)
    }

    fn parse_endpoint(input: &str) -> Result<Url, BoxError> {
        let mut url = Self::parse_http_url(input)?;
        // Keep any path prefix when API paths are joined to the endpoint.
        if !url.path().ends_with('/') {
            let path = format!("{}/", url.path());
            url.set_path(&path);
        }
        Ok(url)
    }

    fn parse_origin(input: &str, https_only: bool) -> Result<Origin, BoxError> {
        let url = Self::parse_http_url(input)?;
        if url.path() != "/" {
            return Err("expected scheme://host[:port] without a path".into());
        }
        if https_only && url.scheme() != "https" {
            return Err("must use https when the endpoint uses https".into());
        }
        Ok(url.origin())
    }

    fn clean_debug_url(input: &str) -> String {
        Self::parse_http_url(input)
            .map(|url| url.to_string())
            .unwrap_or_else(|_| "<invalid URL>".to_owned())
    }

    fn bearer_header(token: &str) -> Result<HeaderValue, BoxError> {
        if token.is_empty() {
            return Err("token is empty".into());
        }
        let mut value = HeaderValue::try_from(format!("Bearer {token}"))?;
        value.set_sensitive(true);
        Ok(value)
    }
}

// Omit URL credentials and bearer tokens from debug output.
impl fmt::Debug for ClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientBuilder")
            .field("endpoint", &Self::clean_debug_url(&self.endpoint))
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "<redacted>"),
            )
            .field("ca_cert_pem", &self.ca_cert_pem.as_ref().map(|_| "<pem>"))
            .field(
                "redirect_origins",
                &self
                    .redirect_origins
                    .iter()
                    .map(|origin| Self::clean_debug_url(origin))
                    .collect::<Vec<_>>(),
            )
            .field("connect_timeout", &self.connect_timeout)
            .field("response_header_timeout", &self.response_header_timeout)
            .field("timeout", &self.timeout)
            .finish()
    }
}
