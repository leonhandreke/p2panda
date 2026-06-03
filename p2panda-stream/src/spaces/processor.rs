// SPDX-License-Identifier: MIT OR Apache-2.0

use std::borrow::Borrow;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::marker::PhantomData;

use p2panda_spaces::Event;
use thiserror::Error;
use tokio::sync::Notify;
use tracing::trace;

use crate::Processor;
use crate::spaces::SpacesArgs;

#[derive(Clone)]
pub enum SpacesResult<ID, C> {
    // TODO: Return emitted events here?
    Processed { events: Vec<Event<ID, C>> },
    Noop,
}

impl<ID, C> SpacesResult<ID, C> {
    pub fn was_processed(self) -> bool {
        match self {
            Self::Processed { .. } => true,
            Self::Noop => false,
        }
    }
}

pub struct Spaces<T, ID, C> {
    notify: Notify,
    queue: RefCell<VecDeque<(T, SpacesResult<ID, C>)>>,
    _marker: PhantomData<()>,
}

impl<T, ID, C> Spaces<T, ID, C> {
    pub fn new() -> Self {
        Self {
            notify: Notify::new(),
            queue: RefCell::new(VecDeque::new()),
            _marker: Default::default(),
        }
    }
}

impl<T, ID, C> Processor<T> for Spaces<T, ID, C>
where
    T: Borrow<SpacesArgs>,
{
    type Output = (T, SpacesResult<ID, C>);

    type Error = (T, SpacesError);

    async fn process(&self, input: T) -> Result<(), Self::Error> {
        let input_args: &SpacesArgs = input.borrow();

        let result = if let SpacesArgs::Process = input_args {
            // Do work.
            (input, SpacesResult::Processed { events: Vec::new() })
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

            // Wait for notification that an item was added.
            self.notify.notified().await;
        }
    }
}

#[derive(Debug, Error)]
pub enum SpacesError {
    #[error("bbng")]
    BadBadNotGood,
}
