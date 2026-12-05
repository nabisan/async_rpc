use std::error::Error;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;

use persistent_connection::Closable;
pub use persistent_connection::{Config, Event, Failed, Jitter, Persistent};

use crate::connection::{self, Connection, HandshakeError};
use crate::transport::Transport;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectError {
    Address(String),
    Io(io::ErrorKind, String),
    Handshake(HandshakeError),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectError::Address(e) => write!(f, "address: {e}"),
            ConnectError::Io(_, e) => write!(f, "connect: {e}"),
            ConnectError::Handshake(e) => e.fmt(f),
        }
    }
}

impl Error for ConnectError {}

impl Closable for Connection {
    async fn close(&self) {
        Connection::close(self).await;
    }

    fn is_closed(&self) -> bool {
        Connection::is_closed(self)
    }

    fn close_finished(&self) -> impl Future<Output = ()> + 'static {
        Connection::close_finished(self)
    }
}

pub fn tcp<G, F>(
    h: &async_unix::Handle,
    config: Config<SocketAddr, Connection, ConnectError>,
    rpc: connection::Config,
    get_address: G,
) -> Persistent<Connection, ConnectError>
where
    G: FnMut() -> F + 'static,
    F: Future<Output = Result<SocketAddr, ConnectError>> + 'static,
{
    let (k, h) = (h.kernel().clone(), h.clone());
    Persistent::new(&k, config, get_address, move |addr| {
        let (h, rpc) = (h.clone(), rpc.clone());
        async move {
            let (r, w) = async_unix::connect(&h, addr, rpc.handshake_timeout)
                .await
                .map_err(|e| ConnectError::Io(e.kind(), e.to_string()))?;
            Connection::client(h.kernel(), Transport::Tcp(r, w), &rpc)
                .await
                .map_err(ConnectError::Handshake)
        }
    })
}
