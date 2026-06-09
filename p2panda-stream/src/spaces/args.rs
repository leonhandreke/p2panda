// SPDX-License-Identifier: MIT OR Apache-2.0

use p2panda_core::{Hash, VerifyingKey};
use p2panda_spaces::SpacesArgs as SpacesMessageArgs;

#[derive(Clone, Debug, Default)]
#[allow(clippy::large_enum_variant)]
pub enum SpacesArgs<ID, C> {
    Process {
        operation_id: Hash,
        verifying_key: VerifyingKey,
        args: SpacesMessageArgs<ID, C>,
    },
    #[default]
    Ignore,
}
