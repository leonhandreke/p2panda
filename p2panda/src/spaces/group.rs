// SPDX-License-Identifier: MIT OR Apache-2.0

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::FutureExt;
use p2panda_auth::{Access, AccessLevel};
use p2panda_spaces::{ActorId, GroupContext};
use thiserror::Error;
use tokio::sync::oneshot;

use crate::node::CreateStreamError;
use crate::spaces::types::{
    InnerGroup, InnerGroupError, NoBody, SpacesManager, SpacesManagerError,
};
use crate::spaces::{GroupActor, Member};
use crate::streams::{ExternalStreamFuture, ImportError, StreamPublisher, StreamSubscription};

#[derive(Debug)]
pub struct Group {
    pub(crate) inner: InnerGroup,
    pub(crate) manager: SpacesManager,
    pub(crate) tx: StreamPublisher<NoBody>,
    pub(crate) rx: StreamSubscription<NoBody>,
}

impl Group {
    pub fn id(&self) -> ActorId {
        self.inner.id()
    }

    pub fn event_stream(&self) -> Result<(), GroupError> {
        todo!()
    }

    pub async fn add(
        &self,
        actor: impl Into<ActorId>,
        access: AccessLevel,
    ) -> Result<GroupFuture, GroupError> {
        let Ok(auth_y) = self.manager.auth().await;

        let (_, message) = self
            .inner
            .add(
                auth_y,
                actor.into(),
                Access {
                    conditions: None,
                    level: access,
                },
            )
            .await?;

        let processed = self
            .tx
            .import(futures_util::stream::once(async {
                message.into_operation()
            }))
            .await?;

        Ok(GroupFuture {
            processed,
            group_id: self.inner.id(),
            manager: self.manager.clone(),
        })
    }

    pub async fn remove(&self, actor: impl Into<ActorId>) -> Result<GroupFuture, GroupError> {
        let Ok(auth_y) = self.manager.auth().await;
        let (_, message) = self.inner.remove(auth_y, actor.into()).await?;

        let processed = self
            .tx
            .import(futures_util::stream::once(async {
                message.into_operation()
            }))
            .await?;

        Ok(GroupFuture {
            processed,
            group_id: self.inner.id(),
            manager: self.manager.clone(),
        })
    }

    pub async fn members(&self) -> Vec<(Member, AccessLevel)> {
        todo!()
    }

    pub async fn actors(&self) -> Vec<(GroupActor, AccessLevel)> {
        todo!()
    }
}

#[allow(clippy::from_over_into)]
impl Into<ActorId> for Group {
    fn into(self) -> ActorId {
        self.inner.id()
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum GroupEvent {
    Created {
        initial_members: Vec<(GroupActor, AccessLevel)>,
        context: GroupContext<()>,
    },
    Added {
        added: GroupActor,
        context: GroupContext<()>,
    },
    Removed {
        removed: GroupActor,
        context: GroupContext<()>,
    },
}

pub struct CreateGroupFuture {
    pub(crate) group_id: ActorId,
    pub(crate) processed: ExternalStreamFuture,
    pub(crate) tx: StreamPublisher<NoBody>,
    pub(crate) rx: StreamSubscription<NoBody>,
    pub(crate) manager: SpacesManager,
}

impl CreateGroupFuture {
    pub fn id(&self) -> ActorId {
        self.group_id
    }
}

impl Future for CreateGroupFuture {
    type Output = Result<Group, oneshot::error::RecvError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // TODO: Convert to Group here? Or do we want to first return a processing result?
        self.processed.poll_unpin(cx).map_ok(|_| Group {
            manager: self.manager.clone(),
            tx: todo!(),
            rx: todo!(),
            inner: todo!(),
        })
    }
}

pub struct GroupFuture {
    pub(crate) group_id: ActorId,
    pub(crate) processed: ExternalStreamFuture,
    pub(crate) manager: SpacesManager,
}

impl GroupFuture {
    pub fn id(&self) -> ActorId {
        self.group_id
    }
}

impl Future for GroupFuture {
    // TODO: Processing result?
    type Output = Result<(), oneshot::error::RecvError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.processed.poll_unpin(cx)
    }
}

#[allow(clippy::from_over_into)]
impl Into<ActorId> for GroupFuture {
    fn into(self) -> ActorId {
        self.group_id
    }
}

#[derive(Debug, Error)]
pub enum GroupError {
    #[error(transparent)]
    Space(#[from] InnerGroupError),

    #[error(transparent)]
    Manager(#[from] SpacesManagerError),

    #[error(transparent)]
    Import(#[from] ImportError),

    #[error(transparent)]
    CreateStream(#[from] CreateStreamError),
}
