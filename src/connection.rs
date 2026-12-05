use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;

use async_kernel::{Handle, Ivar, IvarRead, TimeSource};
use bin_prot::BinWrite;
use time_ns::{Span, Time};

use crate::implementations::{Implementations, Instance};
use crate::protocol::{self, Heartbeat, Message, QueryId, QueryOut, ResponseOut, RpcError};
use crate::transport::{FrameReader, FrameWriter, Transport};

const CLOSE_FLUSH: Span = Span::seconds(5);

#[derive(Clone, Debug)]
pub struct Config {
    pub handshake_timeout: Span,
    pub heartbeat_timeout: Span,
    pub send_every: Span,
    pub max_version: i64,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            handshake_timeout: Span::seconds(30),
            heartbeat_timeout: Span::seconds(30),
            send_every: Span::seconds(10),
            max_version: 2,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reason {
    Local,
    Eof,
    HeartbeatTimeout(Span),
    Read(String),
    Write(String),
    Protocol(RpcError),
    UnknownRpc { name: String, version: i64 },
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Reason::Local => f.write_str("closed locally"),
            Reason::Eof => f.write_str("EOF or connection closed"),
            Reason::HeartbeatTimeout(s) => write!(f, "no heartbeats received for {s:?}"),
            Reason::Read(e) => write!(f, "read failed: {e}"),
            Reason::Write(e) => write!(f, "write failed: {e}"),
            Reason::Protocol(e) => write!(f, "rpc message handling loop stopped: {e}"),
            Reason::UnknownRpc { name, version } => {
                write!(f, "unknown rpc {name} version {version}")
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandshakeError {
    Timeout,
    Eof,
    Transport(String),
    Decode(String),
    Negotiation(String),
}

impl fmt::Display for HandshakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HandshakeError::Timeout => f.write_str("handshake timed out"),
            HandshakeError::Eof => f.write_str("peer closed before the handshake"),
            HandshakeError::Transport(e) => write!(f, "handshake transport error: {e}"),
            HandshakeError::Decode(e) => write!(f, "handshake header: {e}"),
            HandshakeError::Negotiation(e) => write!(f, "handshake negotiation: {e}"),
        }
    }
}

impl Error for HandshakeError {}

pub(crate) enum Handled {
    Keep,
    Wait(Pin<Box<dyn Future<Output = ()>>>),
    Remove(Result<(), RpcError>),
}

pub(crate) type Handler = Box<dyn FnMut(&Connection, QueryId, Result<&[u8], RpcError>) -> Handled>;

pub(crate) enum Flow {
    Continue,
    Wait(Pin<Box<dyn Future<Output = ()>>>),
    Stop(Reason),
}

pub(crate) enum Either<A, B> {
    Left(A),
    Right(B),
}

pub(crate) async fn select<A: Future, B: Future>(a: A, b: B) -> Either<A::Output, B::Output> {
    let mut a = pin!(a);
    let mut b = pin!(b);
    poll_fn(|cx| {
        if let Poll::Ready(v) = a.as_mut().poll(cx) {
            return Poll::Ready(Either::Left(v));
        }
        b.as_mut().poll(cx).map(Either::Right)
    })
    .await
}

struct Inner {
    handle: Handle,
    time: TimeSource,
    config: Config,
    writer: RefCell<Option<FrameWriter>>,
    version: i64,
    next_id: Cell<i64>,
    open: RefCell<HashMap<QueryId, Handler>>,
    last_seen: Cell<Time>,
    close_started: Ivar<Reason>,
    close_finished: Ivar<()>,
}

#[derive(Clone)]
pub struct Connection(Rc<Inner>);

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("version", &self.0.version)
            .field("open_queries", &self.0.open.borrow().len())
            .field("close_reason", &self.close_reason())
            .finish()
    }
}

async fn handshake(
    time: &TimeSource,
    reader: &mut FrameReader,
    writer: &FrameWriter,
    us: &[i64],
    timeout: Span,
) -> Result<i64, HandshakeError> {
    writer.write(us).map_err(HandshakeError::Transport)?;
    let frame = time
        .with_timeout(timeout, reader.next())
        .await
        .map_err(|_| HandshakeError::Timeout)?
        .map_err(|e| HandshakeError::Transport(e.to_string()))?
        .ok_or(HandshakeError::Eof)?;
    let peer = protocol::read_header(frame).map_err(|e| HandshakeError::Decode(e.to_string()))?;
    protocol::negotiate(us, &peer).map_err(HandshakeError::Negotiation)
}

impl Connection {
    pub async fn client(
        h: &Handle,
        transport: Transport,
        config: &Config,
    ) -> Result<Connection, HandshakeError> {
        Connection::server(h, transport, config, Rc::new(Implementations::client()), ()).await
    }

    pub async fn server<S: 'static>(
        h: &Handle,
        transport: Transport,
        config: &Config,
        implementations: Rc<Implementations<S>>,
        state: S,
    ) -> Result<Connection, HandshakeError> {
        assert!(
            (1..=2).contains(&config.max_version),
            "max_version {} is not 1 or 2",
            config.max_version
        );
        let time = h.time_source();
        let (mut reader, writer) = transport.split();
        let us = protocol::header(config.max_version);
        let version =
            match handshake(&time, &mut reader, &writer, &us, config.handshake_timeout).await {
                Ok(v) => v,
                Err(e) => {
                    writer.close().await;
                    return Err(e);
                }
            };
        let conn = Connection(Rc::new(Inner {
            handle: h.clone(),
            last_seen: Cell::new(time.now()),
            time,
            config: config.clone(),
            writer: RefCell::new(Some(writer)),
            version,
            next_id: Cell::new(0),
            open: RefCell::new(HashMap::new()),
            close_started: Ivar::new(),
            close_finished: Ivar::new(),
        }));
        let instance = Instance::new(implementations, state);
        drop(h.spawn(read_loop(conn.clone(), reader, instance)));
        drop(h.spawn(heartbeat(conn.clone())));
        Ok(conn)
    }

    pub fn version(&self) -> i64 {
        self.0.version
    }

    pub fn is_closed(&self) -> bool {
        self.0.close_started.is_full()
    }

    pub fn close_reason(&self) -> Option<Reason> {
        self.0.close_started.peek()
    }

    pub fn close_started(&self) -> IvarRead<Reason> {
        self.0.close_started.read()
    }

    pub fn close_finished(&self) -> IvarRead<()> {
        self.0.close_finished.read()
    }

    pub async fn close(&self) {
        self.close_with(Reason::Local);
        self.close_finished().await;
    }

    pub(crate) fn close_with(&self, reason: Reason) {
        if self.0.close_started.fill(reason).is_err() {
            return;
        }
        let conn = self.clone();
        self.spawn(async move {
            let writer = conn.0.writer.borrow().clone();
            if let Some(w) = writer {
                let flushed = async {
                    conn.0.handle.yield_now().await;
                    w.close().await;
                };
                let _ = conn.0.time.with_timeout(CLOSE_FLUSH, flushed).await;
            }
            *conn.0.writer.borrow_mut() = None;
            let _ = conn.0.close_finished.fill(());
        });
    }

    pub(crate) fn spawn(&self, f: impl Future<Output = ()> + 'static) {
        drop(self.0.handle.spawn(f));
    }

    pub(crate) fn write<T: BinWrite + ?Sized>(&self, v: &T) -> Result<(), RpcError> {
        if self.is_closed() {
            return Err(RpcError::ConnectionClosed);
        }
        let r = match &*self.0.writer.borrow() {
            Some(w) => w.write(v),
            None => return Err(RpcError::ConnectionClosed),
        };
        r.map_err(|e| {
            self.close_with(Reason::Write(e));
            RpcError::ConnectionClosed
        })
    }

    pub(crate) async fn pushback(&self) {
        let writer = self.0.writer.borrow().clone();
        if let Some(w) = writer {
            w.pushback().await;
        }
    }

    pub(crate) fn next_id(&self) -> QueryId {
        let id = self.0.next_id.get() + 1;
        self.0.next_id.set(id);
        QueryId(id)
    }

    pub(crate) fn send_query<P: BinWrite + ?Sized>(
        &self,
        tag: &str,
        version: i64,
        id: QueryId,
        data: &P,
    ) -> Result<(), RpcError> {
        self.write(&QueryOut {
            v1: self.0.version == 1,
            tag,
            version,
            id,
            data,
        })
    }

    pub(crate) fn dispatch<P: BinWrite + ?Sized>(
        &self,
        tag: &str,
        version: i64,
        data: &P,
        handler: Handler,
    ) -> Result<QueryId, RpcError> {
        if self.is_closed() {
            return Err(RpcError::ConnectionClosed);
        }
        let id = self.next_id();
        self.0.open.borrow_mut().insert(id, handler);
        if let Err(e) = self.send_query(tag, version, id, data) {
            self.0.open.borrow_mut().remove(&id);
            return Err(e);
        }
        Ok(id)
    }

    pub(crate) fn respond<P: BinWrite + ?Sized>(
        &self,
        id: QueryId,
        data: Result<&P, &RpcError>,
    ) -> Result<(), RpcError> {
        self.write(&ResponseOut { id, data })
    }

    fn handle_response(&self, id: QueryId, data: Result<&[u8], RpcError>) -> Flow {
        let Some(mut h) = self.0.open.borrow_mut().remove(&id) else {
            return Flow::Stop(Reason::Protocol(RpcError::UnknownQueryId(id)));
        };
        match h(self, id, data) {
            Handled::Keep => {
                self.0.open.borrow_mut().insert(id, h);
                Flow::Continue
            }
            Handled::Wait(f) => {
                self.0.open.borrow_mut().insert(id, h);
                Flow::Wait(f)
            }
            Handled::Remove(Ok(()) | Err(RpcError::UnimplementedRpc { .. })) => Flow::Continue,
            Handled::Remove(Err(e)) => Flow::Stop(Reason::Protocol(e)),
        }
    }

    fn on_message<S>(&self, instance: &mut Instance<S>, frame: &[u8]) -> Flow {
        match protocol::decode(frame) {
            Ok(Message::Heartbeat) => Flow::Continue,
            Ok(Message::Query(q)) => instance.handle_query(self, &q),
            Ok(Message::Response { id, data }) => self.handle_response(id, data),
            Err(e) => Flow::Stop(Reason::Protocol(RpcError::bin_io(
                "connection message un-bin-io'ing",
                &e,
            ))),
        }
    }
}

async fn read_loop<S>(conn: Connection, mut reader: FrameReader, mut instance: Instance<S>) {
    let reason = loop {
        let frame = match select(conn.close_started(), reader.next()).await {
            Either::Left(_) => break None,
            Either::Right(Ok(Some(frame))) => frame,
            Either::Right(Ok(None)) => break Some(Reason::Eof),
            Either::Right(Err(e)) => break Some(Reason::Read(e.to_string())),
        };
        conn.0.last_seen.set(conn.0.time.now());
        match conn.on_message(&mut instance, frame) {
            Flow::Continue => {}
            Flow::Wait(f) => {
                if let Either::Left(_) = select(conn.close_started(), f).await {
                    break None;
                }
            }
            Flow::Stop(r) => break Some(r),
        }
    };
    if let Some(r) = reason {
        conn.close_with(r);
    }
    instance.stop();
    drop(reader);
    let open = std::mem::take(&mut *conn.0.open.borrow_mut());
    for (id, mut h) in open {
        let _ = h(&conn, id, Err(RpcError::ConnectionClosed));
    }
}

async fn heartbeat(conn: Connection) {
    let time = conn.0.time.clone();
    let every = conn.0.config.send_every;
    let timeout = conn.0.config.heartbeat_timeout;
    let mut tick = time.interval(time.now().checked_add(every).unwrap_or(Time::MAX), every);
    loop {
        if let Either::Left(_) = select(conn.close_started(), tick.tick()).await {
            return;
        }
        let quiet = time
            .now()
            .checked_since(conn.0.last_seen.get())
            .unwrap_or(Span::ZERO);
        if quiet > timeout {
            conn.close_with(Reason::HeartbeatTimeout(timeout));
            return;
        }
        let _ = conn.write(&Heartbeat);
    }
}
