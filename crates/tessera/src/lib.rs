//! Tessera: the agent daemon. `main.rs` is a thin shell over this library so
//! integration tests drive the same code paths the binary runs.

pub mod cli;
pub mod generation;
