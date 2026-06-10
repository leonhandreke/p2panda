// SPDX-License-Identifier: MIT OR Apache-2.0

//! End-to-end test: two in-process nodes exchange a blob.
//!
//! Provider discovery for blobs goes through the `AddressBook` (`download_blob` looks peers up via
//! `node_infos_by_topics`), which in a running node is populated by the discovery service. Here we
//! seed the downloader's address book manually with the provider's node info and topic — the same
//! "out-of-band discovery" stand-in used by the `p2panda-net` gossip tests — so the test stays
//! deterministic and needs no real network discovery.

use std::io;
use std::time::Duration;

use bytes::Bytes;
use futures_lite::{StreamExt, stream};
use p2panda_blobs::{Blobs, DownloadBlobEvent, ImportBlobEvent, MemoryStore};
use p2panda_core::Topic;
use p2panda_net::test_utils::test_args;
use p2panda_net::{AddressBook, Endpoint};

#[tokio::test(flavor = "multi_thread")]
async fn two_node_blob_exchange() {
    let mut alice_args = test_args();
    let bob_args = test_args();
    let topic: Topic = [42; 32].into();

    // Spawn an address book and endpoint for each node.
    let alice_address_book = AddressBook::builder().spawn().await.unwrap();
    let bob_address_book = AddressBook::builder().spawn().await.unwrap();

    let alice_endpoint = Endpoint::builder(alice_address_book.clone())
        .config(alice_args.iroh_config.clone())
        .signing_key(alice_args.signing_key.clone())
        .spawn()
        .await
        .unwrap();
    let bob_endpoint = Endpoint::builder(bob_address_book.clone())
        .config(bob_args.iroh_config.clone())
        .signing_key(bob_args.signing_key.clone())
        .spawn()
        .await
        .unwrap();

    // Bob learns about Alice as a provider for the topic (stand-in for discovery).
    let alice_info = alice_args.node_info().bootstrap();
    bob_address_book
        .insert_node_info(alice_info.clone())
        .await
        .unwrap();
    bob_address_book
        .set_topics(alice_info.node_id, [topic])
        .await
        .unwrap();

    // Each node runs its own blobs service over an in-memory store.
    let alice_blobs = Blobs::new(
        alice_endpoint.clone(),
        alice_address_book.clone(),
        MemoryStore::new().into(),
    )
    .await
    .unwrap();
    let bob_blobs = Blobs::new(
        bob_endpoint.clone(),
        bob_address_book.clone(),
        MemoryStore::new().into(),
    )
    .await
    .unwrap();

    // Alice imports a blob from a byte stream.
    let payload: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
    let input = stream::once(Ok::<_, io::Error>(Bytes::from(payload.clone())));

    let mut import = alice_blobs.import(input).await;
    let hash = match import.next().await {
        Some(ImportBlobEvent::Done(hash)) => hash,
        Some(ImportBlobEvent::Abort(err)) => panic!("import failed: {err}"),
        None => panic!("import stream ended without a result"),
    };

    // Bob downloads it by hash from peers interested in the topic.
    let mut download = bob_blobs.download(topic, hash).await;
    match download.next().await {
        Some(DownloadBlobEvent::Done) => {}
        Some(DownloadBlobEvent::Abort(err)) => panic!("download failed: {err}"),
        None => panic!("download stream ended without a result"),
    }

    assert!(bob_blobs.has(hash).await.unwrap(), "bob should hold the blob");

    // Bob reads it back as bytes and the payload round-trips.
    let exported = bob_blobs.get(hash).await.unwrap();
    assert_eq!(exported.as_ref(), payload.as_slice());

    // Keep endpoints alive until the end of the test.
    drop((alice_endpoint, bob_endpoint));
    // Avoid an abrupt teardown racing in-flight actor shutdown.
    tokio::time::sleep(Duration::from_millis(50)).await;
}
