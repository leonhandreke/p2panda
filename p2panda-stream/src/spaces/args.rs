// SPDX-License-Identifier: MIT OR Apache-2.0

use p2panda_core::Operation;
use p2panda_spaces::SpacesArgs as SpacesMessageArgs;

#[derive(Clone, Debug, Default)]
#[allow(clippy::large_enum_variant)]
pub enum SpacesArgs<E, ID, C> {
    Process {
        operation: Operation<E>,
        args: SpacesMessageArgs<ID, C>,
    },
    #[default]
    Ignore,
}
