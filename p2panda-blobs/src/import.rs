// SPDX-License-Identifier: MIT OR Apache-2.0

use std::io;
use std::path::PathBuf;

use bytes::Bytes;
use futures_lite::Stream;
use iroh_blobs::api::Store;
use p2panda_core::Hash;
use serde::{Deserialize, Serialize};
use serde_error::Error as RpcError;

/// Status of a blob import attempt.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum ImportBlobEvent {
    Done(Hash),
    Abort(RpcError),
}

pub(crate) async fn import_blob(
    store: Store,
    path: PathBuf,
) -> impl Stream<Item = ImportBlobEvent> {
    let (sender, receiver) = async_channel::bounded(32);

    tokio::spawn(async move {
        // The import yields a temporary tag which protects the blob from garbage collection only
        // while it is held. A persistent (named) tag API can be added later.
        let event = match store.add_path(path).temp_tag().await {
            Ok(tag) => ImportBlobEvent::Done(Hash::from_bytes(*tag.hash().as_bytes())),
            Err(err) => ImportBlobEvent::Abort(RpcError::new(&err)),
        };
        sender.send(event).await.ok();
    });

    receiver
}

pub(crate) async fn import_blob_from_stream<D>(
    store: Store,
    data: D,
) -> impl Stream<Item = ImportBlobEvent>
where
    D: Stream<Item = io::Result<Bytes>> + Send + Sync + 'static,
{
    let (sender, receiver) = async_channel::bounded(32);

    tokio::spawn(async move {
        let event = match store.add_stream(data).await.temp_tag().await {
            Ok(tag) => ImportBlobEvent::Done(Hash::from_bytes(*tag.hash().as_bytes())),
            Err(err) => ImportBlobEvent::Abort(RpcError::new(&err)),
        };
        sender.send(event).await.ok();
    });

    receiver
}
