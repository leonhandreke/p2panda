// SPDX-License-Identifier: MIT OR Apache-2.0

use std::borrow::Borrow;

use p2panda_spaces::traits::AuthoredMessage;
use p2panda_spaces::{ActorId, SpacesArgs};

use crate::operation::Operation;
use crate::spaces::SpaceId;
use crate::spaces::types::AuthCapabilities;

#[derive(Clone, Debug)]
pub struct SpacesMessage(Operation);

impl SpacesMessage {
    pub fn into_operation(self) -> Operation {
        self.0
    }
}

impl From<Operation> for SpacesMessage {
    fn from(operation: Operation) -> Self {
        Self(operation)
    }
}

impl Borrow<SpacesArgs<SpaceId, AuthCapabilities>> for SpacesMessage {
    fn borrow(&self) -> &SpacesArgs<SpaceId, AuthCapabilities> {
        todo!()
    }
}

impl AuthoredMessage for SpacesMessage {
    fn id(&self) -> p2panda_spaces::OperationId {
        self.0.hash.into()
    }

    fn author(&self) -> ActorId {
        self.0.header.verifying_key.into()
    }
}
