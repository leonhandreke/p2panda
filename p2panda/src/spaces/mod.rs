// SPDX-License-Identifier: MIT OR Apache-2.0

mod group;
mod member;
pub(crate) mod message;
mod space;
pub(crate) mod types;

use p2panda_auth::Access;
use p2panda_core::Topic;

// Re-export useful types.
pub use p2panda_auth::AccessLevel;
pub use p2panda_spaces::ActorId;
pub use p2panda_spaces::manager::ManagerError;

pub use group::{CreateGroupFuture, Group, GroupError, GroupFuture};
pub use member::{GroupActor, Member, MemberError};
pub use space::{Space, SpaceError, SpaceFuture, SpaceId};
pub use types::SpacesManagerError;

use crate::spaces::types::AuthCapabilities;

pub(crate) fn actor_to_topic(actor_id: impl Into<ActorId>) -> Topic {
    actor_id.into().as_bytes().to_owned().into()
}

pub(crate) fn to_initial_members<T: Clone + Into<ActorId>>(
    initial_members: &[(T, AccessLevel)],
) -> Vec<(ActorId, Access<AuthCapabilities>)> {
    initial_members
        .iter()
        .map(|(item, level)| {
            (
                item.clone().into(),
                Access {
                    conditions: None,
                    level: level.clone(),
                },
            )
        })
        .collect()
}
