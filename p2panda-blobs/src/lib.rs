// SPDX-License-Identifier: MIT OR Apache-2.0

#![cfg_attr(docsrs, feature(doc_cfg))]

//! Blobs service offering storage, retrieval and synchronisation of content-addressed data.
//!
//! `p2panda-blobs` relies on the
//! [`iroh-blobs`](https://docs.rs/iroh-blobs/latest/iroh_blobs/index.html) crate and offers an API
//! to import blobs into a store and use the resulting BLAKE3 hashes to address them for downloads.
//! In-memory and filesystem-based store options are provided.
//!
//! The blobs service integrates with `p2panda-net` to provide a means of synchronising files
//! between devices using BLAKE3 verified streaming. Memory usage is generally low, even when
//! transferring very large files.
//!
//! # The API at a glance
//!
//! - `import` adds a blob from a byte stream and returns its hash.
//! - `download` fetches a blob from peers known to share a given topic.
//! - `get` reads a complete blob into memory; `read` opens a streaming, seekable reader for
//!   large blobs you don't want to load all at once.
//! - `status` and `has` report what is present in the local store.
mod blobs;
mod download;
mod import;

pub use blobs::Blobs;
pub use download::DownloadBlobEvent;
pub use import::ImportBlobEvent;
pub use iroh_blobs::api::Store;
pub use iroh_blobs::api::blobs::BlobReader;
pub use iroh_blobs::store::fs::FsStore as FilesystemStore;
pub use iroh_blobs::store::mem::MemStore as MemoryStore;
pub use iroh_blobs::{ALPN as BLOBS_ALPN, BlobsProtocol};
