// SPDX-License-Identifier: MIT OR Apache-2.0

use anyhow::{Result, ensure};
use futures_lite::{Stream, StreamExt};
use iroh_blobs::Hash as IrohHash;
use iroh_blobs::api::downloader::{DownloadProgressItem, Downloader};
use p2panda_core::{Hash, Topic};
use p2panda_net::AddressBook;
use p2panda_net::utils::from_verifying_key;
use serde::{Deserialize, Serialize};
use serde_error::Error as RpcError;

/// Status of a blob download attempt.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DownloadBlobEvent {
    Done,
    Abort(RpcError),
}

pub(crate) async fn download(
    address_book: AddressBook,
    downloader: Downloader,
    topic: Topic,
    hash: Hash,
) -> impl Stream<Item = DownloadBlobEvent> + Unpin {
    let (sender, receiver) = async_channel::bounded(1024);
    let hash = IrohHash::from_bytes(*hash.as_bytes());

    tokio::spawn(async move {
        let event = match download_inner(address_book, downloader, topic, hash).await {
            Ok(()) => DownloadBlobEvent::Done,
            Err(err) => DownloadBlobEvent::Abort(RpcError::new(&*err)),
        };
        sender.send(event).await.ok();
    });

    Box::pin(receiver)
}

async fn download_inner(
    address_book: AddressBook,
    downloader: Downloader,
    topic: Topic,
    hash: IrohHash,
) -> Result<()> {
    // Candidate providers are the peers known to be interested in this topic. Transport address
    // resolution is delegated to the endpoint's discovery layer, so we only need their node ids.
    let node_infos = address_book.node_infos_by_topics([topic]).await?;
    ensure!(
        !node_infos.is_empty(),
        "no known providers for topic to download from"
    );
    let providers: Vec<iroh::EndpointId> = node_infos
        .into_iter()
        .map(|info| from_verifying_key(info.node_id))
        .collect();

    let mut stream = downloader.download(hash, providers).stream().await?;
    while let Some(item) = stream.next().await {
        match item {
            DownloadProgressItem::Error(err) => anyhow::bail!("download failed: {err}"),
            DownloadProgressItem::DownloadError => anyhow::bail!("download failed"),
            _ => {}
        }
    }

    Ok(())
}
