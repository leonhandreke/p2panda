// SPDX-License-Identifier: MIT OR Apache-2.0

use std::io;
use std::path::{Path, PathBuf};

use anyhow::Result;
use bytes::Bytes;
use futures_lite::Stream;
use iroh_blobs::Hash as IrohHash;
use iroh_blobs::api::Store;
use iroh_blobs::api::downloader::Downloader;
use iroh_blobs::api::proto::BlobStatus;
use iroh_blobs::{ALPN, BlobsProtocol};
use p2panda_core::{Hash, Topic};
use p2panda_net::{AddressBook, Endpoint, NetworkId};

use crate::download::{DownloadBlobEvent, download_blob};
use crate::export::export_blob;
use crate::import::{ImportBlobEvent, import_blob, import_blob_from_stream};

/// Blobs service offering storage, retrieval and synchronisation of content-addressed data.
#[derive(Debug, Clone)]
pub struct Blobs {
    address_book: AddressBook,
    downloader: Downloader,
    store: Store,
}

impl Blobs {
    /// Returns a new instance of `Blobs`.
    ///
    /// The blobs protocol handler is registered on the given `p2panda-net` endpoint, allowing the
    /// node to serve blobs to peers. The caller is responsible for constructing the store (for
    /// example [`MemoryStore`](crate::MemoryStore) or [`FilesystemStore`](crate::FilesystemStore)).
    pub async fn new(
        endpoint: Endpoint,
        address_book: AddressBook,
        store: Store,
    ) -> Result<Self> {
        // `p2panda-net` does not register the ALPN we pass here verbatim: it namespaces every ALPN
        // with the network id (via a BLAKE3 hash) before handing it to iroh, so two deployments on
        // different networks can't even complete a TLS handshake. As a result the provider side
        // actually listens on `hash(iroh_blobs::ALPN, network_id)`, not plain `iroh_blobs::ALPN` —
        // any dialer (in particular the blobs `Downloader` below) must offer the same mixed value.
        endpoint
            .accept(ALPN, BlobsProtocol::new(&store, None))
            .await?;

        // The blobs `Downloader` dials the raw iroh endpoint directly, bypassing
        // `Endpoint::connect` (which would namespace the ALPN for us). With the default
        // `Store::downloader` it would offer the plain `iroh_blobs::ALPN`, which doesn't match what
        // the provider above is listening on, and every connection would fail ALPN negotiation. We
        // therefore compute the same namespaced value `Endpoint::accept` registered under and pass
        // it explicitly via `Store::downloader_with_alpn`.
        let alpn = mixed_alpn(endpoint.network_id());
        let iroh_endpoint = endpoint.endpoint().await?;
        let downloader = store.downloader_with_alpn(&iroh_endpoint, &alpn);

        Ok(Self {
            address_book,
            downloader,
            store,
        })
    }

    /// Returns a reference to the underlying `iroh-blobs` store.
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Returns the status of a blob in the local store.
    pub async fn status(&self, hash: Hash) -> Result<BlobStatus> {
        let hash = IrohHash::from_bytes(*hash.as_bytes());
        Ok(self.store.status(hash).await?)
    }

    /// Returns whether a complete blob is present in the local store.
    pub async fn has(&self, hash: Hash) -> Result<bool> {
        let hash = IrohHash::from_bytes(*hash.as_bytes());
        Ok(self.store.has(hash).await?)
    }

    /// Import a blob from the given path.
    pub async fn import_blob(&self, path: PathBuf) -> impl Stream<Item = ImportBlobEvent> {
        import_blob(self.store.clone(), path).await
    }

    /// Import a blob from the given stream.
    pub async fn import_blob_from_stream<D>(&self, data: D) -> impl Stream<Item = ImportBlobEvent>
    where
        D: Stream<Item = io::Result<Bytes>> + Send + Sync + 'static,
    {
        import_blob_from_stream(self.store.clone(), data).await
    }

    /// Download a blob from peers known to be interested in the given topic.
    pub async fn download_blob(
        &self,
        topic: Topic,
        hash: Hash,
    ) -> impl Stream<Item = DownloadBlobEvent> {
        download_blob(
            self.address_book.clone(),
            self.downloader.clone(),
            topic,
            hash,
        )
        .await
    }

    /// Export a blob to the given filesystem path.
    pub async fn export_blob(&self, hash: Hash, path: &Path) -> Result<()> {
        export_blob(&self.store, hash, path).await
    }
}

/// Namespace the blobs ALPN with the network id.
///
/// This mirrors `p2panda-net`'s internal protocol-id mixing (`hash_protocol_id_with_network_id`):
/// `Endpoint::accept` registers the provider under this value, so the downloader must dial with the
/// same ALPN. Kept in sync with `p2panda-net` by hand since the helper there is not public.
fn mixed_alpn(network_id: NetworkId) -> Vec<u8> {
    Hash::digest([ALPN, &network_id].concat())
        .as_bytes()
        .to_vec()
}
