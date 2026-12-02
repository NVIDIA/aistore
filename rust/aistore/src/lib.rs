//
// Copyright (c) 2026, NVIDIA CORPORATION. All rights reserved.
//

//! Rust SDK for AIStore.
//!
//! AIStore (AIS) is a lightweight distributed storage stack for AI workloads. It
//! can run on a single Linux machine or across production clusters, with native
//! support for in-cluster storage, remote cloud buckets, batch jobs, SDKs, and
//! observability.
//!
//! The SDK is designed around a typed API for managing buckets and
//! listing, reading, and writing objects across local and remote storage.
//! The SDK follows AIStore redirects and automatic pagination as
//! applications iterate through object listings.
//!
//! Requests run on Tokio; use `#[tokio::main]` or a Tokio runtime with
//! `enable_all()`.

mod client;
mod consts;
mod errors;
mod request;
mod types;

pub use client::{Client, ClientBuilder};
pub use errors::{AisError, ClientBuildError};
