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

pub struct Spaces<T, E, ID, C> {
    notify: Notify,
    queue: RefCell<VecDeque<(T, SpacesResult<ID, C>)>>,
    _marker: PhantomData<E>,
}

impl<T, E, ID, C> Spaces<T, E, ID, C> {
    pub fn new() -> Self {
        Self {
            notify: Notify::new(),
            queue: RefCell::new(VecDeque::new()),
            _marker: Default::default(),
        }
    }
}

// NOTE: This is only here temporarily to satisfy clippy. We will, presumably, be supplying some
// arguments to the `new()` method in the final implementation.
impl<T, E, ID, C> Default for Spaces<T, E, ID, C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T, E, ID, C> Processor<T> for Spaces<T, E, ID, C>
where
    T: Borrow<SpacesArgs<E, ID, C>>,
{
    type Output = (T, SpacesResult<ID, C>);

    type Error = (T, SpacesError);

    async fn process(&self, input: T) -> Result<(), Self::Error> {
        let input_args: &SpacesArgs<E, ID, C> = input.borrow();

        let result = if let SpacesArgs::Process {
            operation: _,
            args: _,
        } = input_args
        {
            // Do work.
            //
            //
            // Manager::process(message)
            //
            // The input needs to satisfy:
            // AuthoredMessage + SpacesMessage<ID, C>
            //
            // AuthoredMessage (AuthorId and OperationId) can potentially be satisfied by traits
            // from p2panda-core; such as OperationId and Author. These can be pulled directly from
            // the operation supplied as part of the input.
            //
            // Sometimes we need to call:
            //
            // Manager::spaces_repair_required()
            //  - this will return a vec of id's
            //
            // If spaces_repair_required() returns id's, we consider repairing:
            //
            // Manager::repair(spaces_ids)
            //
            // But we might not want to call this immediately (perhaps we increment a counter and
            // allow several messages to be processed before initiating the repair; this would be
            // aimed at reducing redundant repairs across multiple peers in a single space).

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
