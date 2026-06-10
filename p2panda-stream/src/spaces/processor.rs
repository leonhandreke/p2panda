// SPDX-License-Identifier: MIT OR Apache-2.0

use std::borrow::Borrow;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt::Debug;

use p2panda_auth::traits::Conditions;
use p2panda_spaces::manager::{Manager, ManagerError};
use p2panda_spaces::traits::{
    AuthStore, Forge, KeyRegistryStore, KeySecretStore, MessageStore, SpaceId, SpacesStore,
};
use p2panda_spaces::{Event, StrongRemoveResolver};
use thiserror::Error;
use tokio::sync::Notify;
use tracing::trace;

use crate::Processor;
use crate::spaces::{SpacesArgs, SpacesMessage};

// TODO: Replace generics where possible.
//
// `SqliteStore` will eventually satisfy all of the store-related bounds.
type SpacesManager<SID, S, K, F, C> =
    Manager<SID, S, K, F, SpacesMessage<SID, C>, C, StrongRemoveResolver<C>>;
type SpacesManagerError<SID, S, K, F, C> =
    ManagerError<SID, S, K, F, SpacesMessage<SID, C>, C, StrongRemoveResolver<C>>;

#[derive(Clone)]
pub enum SpacesResult<SID, C> {
    Processed { events: Vec<Event<SID, C>> },
    Noop,
}

impl<SID, C> SpacesResult<SID, C> {
    pub fn was_processed(self) -> bool {
        match self {
            Self::Processed { .. } => true,
            Self::Noop => false,
        }
    }
}

/// Processor for spaces operations.
pub struct Spaces<T, SID, S, K, F, C> {
    manager: SpacesManager<SID, S, K, F, C>,
    notify: Notify,
    queue: RefCell<VecDeque<(T, SpacesResult<SID, C>)>>,
}

impl<T, SID, S, K, F, C> Spaces<T, SID, S, K, F, C> {
    pub fn new(manager: SpacesManager<SID, S, K, F, C>) -> Self {
        Self {
            manager,
            notify: Notify::new(),
            queue: RefCell::new(VecDeque::new()),
        }
    }
}

impl<T, SID, S, K, F, C> Processor<T> for Spaces<T, SID, S, K, F, C>
where
    T: Borrow<SpacesArgs<SID, C>>,
    SID: SpaceId,
    S: SpacesStore<SID, SpacesMessage<SID, C>, C>
        + AuthStore<C>
        + MessageStore<SpacesMessage<SID, C>>
        + Debug,
    K: KeyRegistryStore + KeySecretStore + Debug,
    F: Forge<SID, SpacesMessage<SID, C>, C> + Debug,
    C: Conditions,
{
    type Output = (T, SpacesResult<SID, C>);

    type Error = (T, SpacesError<SID, S, K, F, C>);

    async fn process(&self, input: T) -> Result<(), Self::Error> {
        let input_args: &SpacesArgs<SID, C> = input.borrow();

        let result = if let SpacesArgs::Process { msg } = input_args {
            let events = match self.manager.process(msg).await {
                Ok(events) => events,
                Err(err) => return Err((input, err.into())),
            };

            (input, SpacesResult::Processed { events })
        } else {
            trace!("ignore non-spaces operation");
            (input, SpacesResult::Noop)
        };

        self.queue.borrow_mut().push_back(result);
        self.notify.notify_one();

        Ok(())
    }

    async fn next(&self) -> Result<Self::Output, Self::Error> {
        loop {
            if let Some(item) = self.queue.borrow_mut().pop_front() {
                return Ok(item);
            }

            self.notify.notified().await;
        }
    }
}

/// Error types which can occur in the spaces processor.
#[derive(Debug, Error)]
pub enum SpacesError<SID, S, K, F, C>
where
    SID: SpaceId,
    S: SpacesStore<SID, SpacesMessage<SID, C>, C>
        + AuthStore<C>
        + MessageStore<SpacesMessage<SID, C>>,
    K: KeyRegistryStore + KeySecretStore + Debug,
    F: Forge<SID, SpacesMessage<SID, C>, C> + Debug,
    C: Conditions,
{
    #[error(transparent)]
    ManagerError(#[from] SpacesManagerError<SID, S, K, F, C>),
}
