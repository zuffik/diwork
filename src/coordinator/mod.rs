//! Owns the queue: asks the scheduler, tells the runners what to do and serves
//! the socket for clients and other apps.
//!
//! `state` decides, without any I/O, on the types of `model`. `store` keeps the
//! state on disk. `core` joins them with the connections: every input is applied,
//! stored and only then acted upon. `logs` and `server` talk to a single
//! connection.

mod core;
mod logs;
mod model;
pub mod server;
pub mod state;
pub mod store;

pub use server::serve;
