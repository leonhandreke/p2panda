// SPDX-License-Identifier: MIT OR Apache-2.0

//! Tiny "dropbox" demo: sync the files in a directory between two peers on the same LAN.
//!
//! Each instance:
//!   1. Imports every regular file in `--dir` into an in-memory blob store.
//!   2. Periodically gossips `(filename, hash)` announcements on `--topic`.
//!   3. On receiving an announcement for a file it does not yet have on disk, downloads
//!      the blob from peers interested in the same topic and writes it to `--dir`.
//!
//! Discovery is mDNS-only (no relay), so this works for two processes on the same machine
//! or on the same LAN. Storage is in-memory — the files on disk are the source of truth and
//! are re-imported on every start.
//!
//! ## Usage
//!
//! ```sh
//! # Terminal A
//! mkdir -p /tmp/dropA && echo "hello from A" > /tmp/dropA/a.txt
//! cargo run -p p2panda-blobs --example dropbox -- \
//!     --topic 0000000000000000000000000000000000000000000000000000000000000001 \
//!     --dir /tmp/dropA
//!
//! # Terminal B
//! mkdir -p /tmp/dropB && echo "hello from B" > /tmp/dropB/b.txt
//! cargo run -p p2panda-blobs --example dropbox -- \
//!     --topic 0000000000000000000000000000000000000000000000000000000000000001 \
//!     --dir /tmp/dropB
//! ```

use std::io;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use clap::Parser;
use futures_util::{StreamExt, stream};
use p2panda_blobs::{Blobs, DownloadBlobEvent, ImportBlobEvent, MemoryStore};
use p2panda_core::cbor::{decode_cbor, encode_cbor};
use p2panda_core::test_utils::setup_logging;
use p2panda_core::{Hash, SigningKey, Topic};
use p2panda_net::iroh_mdns::MdnsDiscoveryMode;
use p2panda_net::{AddressBook, Discovery, Endpoint, Gossip, MdnsDiscovery};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

#[derive(Parser)]
struct Args {
    /// 32-byte hex topic identifier shared by all peers in the swarm.
    #[arg(short = 't', long, value_name = "TOPIC_ID")]
    topic: Topic,

    /// Directory whose files will be advertised, and into which received files will be written.
    #[arg(short = 'd', long, value_name = "DIR")]
    dir: PathBuf,
}

/// Ephemeral announcement gossiped to peers: "I have <filename> with this hash".
#[derive(Debug, Serialize, Deserialize)]
struct Announcement {
    filename: String,
    hash: Hash,
}

#[tokio::main]
async fn main() -> Result<()> {
    setup_logging();

    let args = Args::parse();
    let Args { topic, dir } = args;

    anyhow::ensure!(
        dir.is_dir(),
        "--dir {} is not a directory",
        dir.display()
    );

    // Network setup: mDNS-only LAN discovery, gossip overlay for ephemeral announcements.
    let signing_key = SigningKey::generate();
    let address_book = AddressBook::builder().spawn().await?;
    let endpoint = Endpoint::builder(address_book.clone())
        .signing_key(signing_key)
        .spawn()
        .await?;

    let _mdns = MdnsDiscovery::builder(address_book.clone(), endpoint.clone())
        .mode(MdnsDiscoveryMode::Active)
        .spawn()
        .await?;
    let _discovery = Discovery::builder(address_book.clone(), endpoint.clone())
        .spawn()
        .await?;
    let gossip = Gossip::builder(address_book.clone(), endpoint.clone())
        .spawn()
        .await?;

    let blobs = Blobs::new(endpoint.clone(), address_book.clone(), MemoryStore::new().into())
        .await?;

    println!("node id:  {}", endpoint.node_id());
    println!("topic:    {}", topic);
    println!("dir:      {}", dir.display());

    // Import every regular file in --dir into the in-memory store. We hold on to the
    // resulting hashes so we can re-broadcast announcements forever.
    let local_files = import_dir(&blobs, &dir).await?;
    for (name, hash) in &local_files {
        println!("imported {name} -> {hash}");
    }

    let gossip_tx = gossip.stream(topic).await?;
    let mut gossip_rx = gossip_tx.subscribe();

    // Periodically re-broadcast our announcements so peers joining later still learn about
    // our files.
    {
        let gossip_tx = gossip_tx.clone();
        let local_files = local_files.clone();
        tokio::spawn(async move {
            loop {
                for (filename, hash) in &local_files {
                    let msg = Announcement {
                        filename: filename.clone(),
                        hash: *hash,
                    };
                    match encode_cbor(&msg) {
                        Ok(bytes) => {
                            if let Err(err) = gossip_tx.publish(bytes).await {
                                warn!("gossip publish failed: {err}");
                            }
                        }
                        Err(err) => warn!("cbor encode failed: {err}"),
                    }
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });
    }

    // Receive loop: download any announced file we don't already have on disk.
    {
        let dir = dir.clone();
        tokio::spawn(async move {
            while let Some(Ok(bytes)) = gossip_rx.next().await {
                let msg: Announcement = match decode_cbor(&bytes[..]) {
                    Ok(msg) => msg,
                    Err(err) => {
                        warn!("dropping malformed announcement: {err}");
                        continue;
                    }
                };

                // Path traversal guard: only accept simple file names, not paths.
                if msg.filename.is_empty() || msg.filename.contains('/') {
                    warn!("ignoring suspicious filename: {:?}", msg.filename);
                    continue;
                }

                let target = dir.join(&msg.filename);
                if tokio::fs::try_exists(&target).await.unwrap_or(false) {
                    continue;
                }

                info!("downloading {} ({})", msg.filename, msg.hash);
                let mut download = blobs.download(topic, msg.hash).await;
                match download.next().await {
                    Some(DownloadBlobEvent::Done) => {}
                    Some(DownloadBlobEvent::Abort(err)) => {
                        warn!("download of {} aborted: {err}", msg.filename);
                        continue;
                    }
                    None => {
                        warn!("download of {} ended without a result", msg.filename);
                        continue;
                    }
                }

                let payload = match blobs.get(msg.hash).await {
                    Ok(bytes) => bytes,
                    Err(err) => {
                        warn!("reading downloaded blob {} failed: {err}", msg.hash);
                        continue;
                    }
                };
                if let Err(err) = tokio::fs::write(&target, &payload).await {
                    warn!("writing {} failed: {err}", target.display());
                    continue;
                }
                println!("received {} ({} bytes)", msg.filename, payload.len());
            }
        });
    }

    tokio::signal::ctrl_c().await?;
    Ok(())
}

/// Imports every regular file directly inside `dir` (non-recursive, dotfiles skipped)
/// into the blobs store and returns `(filename, hash)` pairs.
async fn import_dir(blobs: &Blobs, dir: &PathBuf) -> Result<Vec<(String, Hash)>> {
    let mut out = Vec::new();
    let mut entries = tokio::fs::read_dir(dir)
        .await
        .with_context(|| format!("reading directory {}", dir.display()))?;

    while let Some(entry) = entries.next_entry().await? {
        let metadata = entry.metadata().await?;
        if !metadata.is_file() {
            continue;
        }
        let filename = match entry.file_name().into_string() {
            Ok(name) => name,
            Err(raw) => {
                warn!("skipping non-utf8 filename: {:?}", raw);
                continue;
            }
        };
        if filename.starts_with('.') {
            continue;
        }

        let path = entry.path();
        let payload = tokio::fs::read(&path)
            .await
            .with_context(|| format!("reading {}", path.display()))?;
        let input = stream::once(async move { Ok::<_, io::Error>(Bytes::from(payload)) });

        let mut import = blobs.import(input).await;
        match import.next().await {
            Some(ImportBlobEvent::Done(hash)) => out.push((filename, hash)),
            Some(ImportBlobEvent::Abort(err)) => {
                anyhow::bail!("importing {} failed: {err}", path.display());
            }
            None => anyhow::bail!("import of {} ended without a result", path.display()),
        }
    }

    Ok(out)
}
