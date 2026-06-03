// SPDX-License-Identifier: MIT OR Apache-2.0

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum SpacesArgs {
    Process,
    #[default]
    Ignore,
}
