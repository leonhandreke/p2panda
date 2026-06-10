// SPDX-License-Identifier: MIT OR Apache-2.0

use p2panda_spaces::traits::{self, AuthoredMessage};
use p2panda_spaces::{ActorId, OperationId, SpacesArgs as SpacesMessageArgs};

// TODO: Consider moving this into p2panda-spaces.
#[derive(Clone, Debug)]
pub struct SpacesMessage<SID, C> {
    operation_id: OperationId,
    actor_id: ActorId,
    args: SpacesMessageArgs<SID, C>,
}

impl<SID, C> AuthoredMessage for SpacesMessage<SID, C> {
    fn id(&self) -> OperationId {
        self.operation_id
    }

    fn author(&self) -> ActorId {
        self.actor_id
    }
}

impl<SID, C> traits::SpacesMessage<SID, C> for SpacesMessage<SID, C> {
    fn args(&self) -> &SpacesMessageArgs<SID, C> {
        &self.args
    }
}

#[derive(Clone, Debug, Default)]
#[allow(clippy::large_enum_variant)]
pub enum SpacesArgs<SID, C> {
    Process {
        msg: SpacesMessage<SID, C>,
    },
    #[default]
    Ignore,
}
