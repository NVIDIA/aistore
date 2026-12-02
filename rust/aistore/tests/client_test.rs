//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

use std::error::Error as _;
use std::time::Duration;

use aistore::{AisError, Client, ClientBuildError, ClientBuilder};

const TOKEN: &str = "test-token-value";

fn rejected_setting(builder: ClientBuilder) -> &'static str {
    match builder.build() {
        Ok(client) => panic!(
            "expected build to fail, got client for {}",
            client.endpoint()
        ),
        Err(ClientBuildError::InvalidConfig { setting, source }) => {
            assert!(!source.to_string().is_empty(), "{setting}: empty source");
            setting
        }
        Err(err) => panic!("expected InvalidConfig, got {err:?}"),
    }
}

#[test]
fn client_is_send_sync() {
    fn assert_send_sync<T: Send + Sync + 'static>() {}
    assert_send_sync::<Client>();
    assert_send_sync::<ClientBuildError>();
    assert_send_sync::<AisError>();

    fn assert_clone<T: Clone>() {}
    assert_clone::<Client>();

    fn assert_send<T: Send>(_: &T) {}
    let client = Client::builder("http://localhost:8080").build().unwrap();
    assert_send(&client.is_healthy());
}

#[test]
fn build_with_all_settings() {
    let client = Client::builder("https://proxy.example:8080")
        .bearer_token(TOKEN)
        .allowed_redirect_origins([
            "https://target-1.example:8080",
            "https://target-2.example:8080/",
        ])
        .connect_timeout(Duration::from_secs(5))
        .response_header_timeout(Duration::from_secs(60))
        .build()
        .unwrap();
    assert_eq!(client.endpoint(), "https://proxy.example:8080/");
}

#[test]
fn endpoint_path_prefix_is_preserved() {
    let cases = [
        ("http://localhost:8080", "http://localhost:8080/"),
        ("https://proxy.example/ais", "https://proxy.example/ais/"),
        ("https://proxy.example/ais/", "https://proxy.example/ais/"),
    ];
    for (input, expected) in cases {
        let client = Client::builder(input).build().unwrap();
        assert_eq!(client.endpoint(), expected, "endpoint {input}");
    }
}

#[test]
fn redirect_origins_are_replaced() {
    Client::builder("https://proxy.example:8080")
        .allowed_redirect_origins(["http://target-1.example:8080"])
        .allowed_redirect_origins(["https://target-1.example:8080"])
        .build()
        .unwrap();
}

#[test]
fn invalid_endpoint() {
    let cases = [
        "",
        "localhost:8080",
        "ftp://localhost:8080",
        "http://user:pass@localhost:8080",
        "http://localhost:8080?provider=ais",
    ];
    for input in cases {
        assert_eq!(
            rejected_setting(Client::builder(input)),
            "endpoint",
            "endpoint {input:?}"
        );
    }
}

#[test]
fn invalid_redirect_origin() {
    let cases = [
        ("http://proxy.example:8080", "target-1.example:8080"),
        (
            "http://proxy.example:8080",
            "http://target-1.example:8080/v1",
        ),
        ("https://proxy.example:8080", "http://target-1.example:8080"),
    ];
    for (endpoint, origin) in cases {
        let builder = Client::builder(endpoint).allowed_redirect_origins([origin]);
        assert_eq!(
            rejected_setting(builder),
            "redirect origin",
            "origin {origin:?} with endpoint {endpoint:?}"
        );
    }
}

#[test]
fn invalid_bearer_token() {
    for token in ["", "line\nbreak"] {
        let builder = Client::builder("http://localhost:8080").bearer_token(token);
        assert_eq!(rejected_setting(builder), "bearer token", "token {token:?}");
    }
}

#[test]
fn ca_cert_without_certificates() {
    let builder = Client::builder("https://proxy.example:8080").ca_cert_pem("not a certificate");
    assert_eq!(rejected_setting(builder), "CA certificate");
}

#[test]
fn error_does_not_echo_endpoint_credentials() {
    let err = Client::builder("http://user:secret-password@localhost:8080")
        .build()
        .unwrap_err();
    let mut chain = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        chain.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    assert!(!chain.contains("secret-password"), "{chain}");
}

#[test]
fn debug_redacts_credentials() {
    let builder = Client::builder("http://localhost:8080").bearer_token(TOKEN);
    let builder_debug = format!("{builder:?}");
    assert!(!builder_debug.contains(TOKEN), "{builder_debug}");

    let client_debug = format!("{:?}", builder.build().unwrap());
    assert!(!client_debug.contains(TOKEN), "{client_debug}");

    let builder = Client::builder("http://user:secret@localhost:8080")
        .allowed_redirect_origins(["http://user:secret@target:8080"]);
    assert!(!format!("{builder:?}").contains("secret"));
}

#[tokio::test]
async fn is_healthy() {
    let endpoint =
        std::env::var("AIS_ENDPOINT").unwrap_or_else(|_| "http://localhost:8080".to_owned());
    let client = Client::builder(endpoint).build().unwrap();
    assert!(client.is_healthy().await.unwrap());
}
