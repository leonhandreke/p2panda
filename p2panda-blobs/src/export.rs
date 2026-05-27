// SPDX-License-Identifier: MIT OR Apache-2.0

use std::path::Path;

use anyhow::{Context, Result};
use iroh_blobs::Hash as IrohHash;
use iroh_blobs::api::Store;
use p2panda_core::Hash;
use tracing::trace;

/// Export a blob from the store to the given filesystem path.
pub(crate) async fn export_blob(store: &Store, hash: Hash, outpath: &Path) -> Result<()> {
    if let Some(parent) = outpath.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    trace!("exporting blob {} to {}", hash, outpath.display());
    let hash = IrohHash::from_bytes(*hash.as_bytes());
    store
        .export(hash, outpath)
        .await
        .context("failed to export blob")?;

    Ok(())
}
