#![forbid(unsafe_code)]

mod connection;
mod implementations;
pub mod persistent;
mod protocol;
mod rpc;
mod sexp;
mod transport;

pub use connection::{Config, Connection, HandshakeError, Reason};
pub use implementations::{Duplicate, Implementation, Implementations, OnUnknown, Unknown};
pub use protocol::{QueryId, RpcError};
pub use rpc::{OneWay, PipeCloseReason, PipeRpc, Rpc, RpcShapes, StateRpc, Subscription};
pub use sexp::Sexp;
pub use transport::{Transport, pipe_pair};
