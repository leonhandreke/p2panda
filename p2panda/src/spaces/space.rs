// SPDX-License-Identifier: MIT OR Apache-2.0

use std::fmt::Display;
use std::hash::Hash as StdHash;
use std::marker::PhantomData;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::Stream;
use p2panda_auth::AccessLevel;
use p2panda_core::Topic;
use p2panda_core::topic::TOPIC_LENGTH;
use p2panda_spaces::{ActorId, SpaceContext};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::oneshot;

use crate::operation::{Extensions, LogId};
use crate::processor::{Event, Pipeline};
use crate::spaces::types::{InnerSpace, InnerSpaceError, SpacesManager, SpacesManagerError};
use crate::spaces::{GroupActor, Member};
use crate::streams::{ProcessedOperation, Source, StreamFrom};

#[derive(Copy, Clone, Debug, PartialEq, Eq, StdHash, Serialize, Deserialize)]
pub struct SpaceId(Topic);

impl p2panda_spaces::traits::SpaceId for SpaceId {}

impl SpaceId {
    pub fn random() -> Self {
        Self(Topic::random())
    }

    pub fn as_bytes(&self) -> &[u8; TOPIC_LENGTH] {
        self.0.as_bytes()
    }

    pub fn to_bytes(self) -> [u8; TOPIC_LENGTH] {
        self.0.to_bytes()
    }

    pub fn to_hex(&self) -> String {
        self.0.to_hex()
    }
}

impl From<SpaceId> for Topic {
    fn from(space_id: SpaceId) -> Self {
        Topic::from(space_id.to_bytes())
    }
}

impl From<Topic> for SpaceId {
    fn from(topic: Topic) -> Self {
        Self(topic)
    }
}

impl Display for SpaceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.to_hex())
    }
}

#[derive(Debug)]
pub struct Space {
    pub(crate) inner: InnerSpace,
    #[allow(unused)]
    pub(crate) manager: SpacesManager,
    #[allow(unused)]
    pub(crate) pipeline: Pipeline<LogId, Extensions, Topic>,
}

impl Space {
    pub fn id(&self) -> SpaceId {
        self.inner.id()
    }

    pub async fn stream<M>(&self) -> Result<(SpacePublisher<M>, SpaceSubscription<M>), SpaceError> {
        todo!()
    }

    pub async fn stream_from<M>(
        &self,
        _from: StreamFrom,
    ) -> Result<(SpacePublisher<M>, SpaceSubscription<M>), SpaceError> {
        todo!()
    }

    pub async fn add(
        &self,
        _actor: impl Into<ActorId>,
        _access: AccessLevel,
    ) -> Result<SpaceFuture, SpaceError> {
        todo!()
    }

    pub async fn remove(&self, _actor: impl Into<ActorId>) -> Result<SpaceFuture, SpaceError> {
        todo!()
    }

    pub async fn members(&self) -> Vec<(Member, AccessLevel)> {
        todo!()
    }

    pub async fn actors(&self) -> Vec<(GroupActor, AccessLevel)> {
        todo!()
    }
}

pub struct SpacePublisher<M> {
    _marker: PhantomData<M>,
}

impl<M> SpacePublisher<M> {
    pub fn publish(&self, _message: M) -> Result<SpaceFuture, SpacePublishError> {
        todo!()
    }
}

pub struct SpaceSubscription<M> {
    _marker: PhantomData<M>,
}

impl<M> Stream for SpaceSubscription<M>
where
    M: Serialize + for<'de> Deserialize<'de>,
{
    type Item = SpaceEvent<M>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        todo!()
    }
}

#[derive(Debug)]
pub enum SpaceEvent<M> {
    Processed {
        operation: Box<ProcessedOperation<M>>,
        source: Source,
    },
    Created {
        initial_members: Vec<ActorId>,
        context: SpaceContext,
    },
    Added {
        added: ActorId,
        context: SpaceContext,
    },
    Removed {
        removed: ActorId,
        context: SpaceContext,
    },
    Ejected,
}

pub struct SpaceFuture {
    pub(crate) space_id: SpaceId,
    pub(crate) group_id: ActorId,
    #[allow(unused)]
    pub(crate) rx: oneshot::Receiver<Vec<Event<LogId, Extensions, Topic>>>,
    #[allow(unused)]
    pub(crate) manager: SpacesManager,
    #[allow(unused)]
    pub(crate) pipeline: Pipeline<LogId, Extensions, Topic>,
}

impl SpaceFuture {
    pub fn id(&self) -> SpaceId {
        self.space_id
    }

    pub fn group_id(&self) -> ActorId {
        self.group_id
    }
}

impl Future for SpaceFuture {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        todo!()
    }
}

#[derive(Debug, Error)]
pub enum SpaceError {
    #[error(transparent)]
    Space(#[from] InnerSpaceError),

    #[error(transparent)]
    Manager(#[from] SpacesManagerError),
}

#[derive(Debug, Error)]
pub enum SpacePublishError {
    #[error(transparent)]
    Manager(#[from] SpacesManagerError),
}
