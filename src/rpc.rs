use std::fmt;
use std::future::Future;
use std::marker::PhantomData;

use async_kernel::{Ivar, PipeReader, PipeWriter, pipe};
use bin_prot::{BinRead, BinShape, BinWrite, Digest, digest, from_slice};

use crate::connection::{Connection, Either, Flow, Handled, Handler, Reason, select};
use crate::implementations::{Implementation, Streams};
use crate::protocol::{self, ABORT, EOF, Initial, OK, QUERY, QueryId, RpcError, Tagged, untag};

const PIPE_BUDGET: usize = 100;
const INITIAL_AT: &str = "client-side streaming_rpc initial_response un-bin-io'ing";
const UPDATE_AT: &str = "client-side streaming_rpc response un-bin-io'ing";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcShapes {
    Rpc {
        query: Digest,
        response: Digest,
    },
    OneWay {
        msg: Digest,
    },
    Streaming {
        query: Digest,
        initial: Digest,
        update: Digest,
        error: Digest,
    },
}

macro_rules! descriptor {
    ($name:ident<$($t:ident),+>) => {
        pub struct $name<$($t),+> {
            name: &'static str,
            version: i64,
            _t: PhantomData<fn($($t),+)>,
        }

        impl<$($t),+> $name<$($t),+> {
            pub const fn new(name: &'static str, version: i64) -> Self {
                $name { name, version, _t: PhantomData }
            }

            pub fn name(&self) -> &'static str {
                self.name
            }

            pub fn version(&self) -> i64 {
                self.version
            }
        }

        impl<$($t),+> Clone for $name<$($t),+> {
            fn clone(&self) -> Self {
                *self
            }
        }

        impl<$($t),+> Copy for $name<$($t),+> {}

        impl<$($t),+> fmt::Debug for $name<$($t),+> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("name", &self.name)
                    .field("version", &self.version)
                    .finish()
            }
        }
    };
}

descriptor!(Rpc<Q, R>);
descriptor!(OneWay<M>);
descriptor!(PipeRpc<Q, U, E>);
descriptor!(StateRpc<Q, I, U, E>);

fn read<'a, T: BinRead<'a>>(data: &'a [u8], location: &str) -> Result<T, RpcError> {
    from_slice(data).map_err(|e| RpcError::bin_io(location, &e))
}

impl<Q: BinWrite, R: for<'a> BinRead<'a> + 'static> Rpc<Q, R> {
    pub async fn dispatch(&self, conn: &Connection, query: &Q) -> Result<R, RpcError> {
        let (tx, mut rx) = pipe(1);
        let handler: Handler = Box::new(move |_, _, data| {
            let r = data.and_then(|b| read(b, "client-side rpc response un-bin-io'ing"));
            let _ = tx.write(r);
            Handled::Remove(Ok(()))
        });
        conn.dispatch(self.name, self.version, query, handler)?;
        rx.read().await.unwrap_or(Err(RpcError::ConnectionClosed))
    }
}

impl<Q: for<'a> BinRead<'a> + 'static, R: BinWrite + 'static> Rpc<Q, R> {
    pub fn implement<S: 'static>(&self, f: impl Fn(&mut S, Q) -> R + 'static) -> Implementation<S> {
        Implementation::new(
            self.name,
            self.version,
            Box::new(move |s, cx| {
                drop(
                    match read::<Q>(cx.data, "server-side rpc query un-bin-io'ing") {
                        Ok(q) => cx.conn.respond(cx.id, Ok(&f(s, q))),
                        Err(e) => cx.conn.respond::<R>(cx.id, Err(&e)),
                    },
                );
                Flow::Continue
            }),
        )
    }

    pub fn implement_async<S: 'static, F: Future<Output = R> + 'static>(
        &self,
        f: impl Fn(&S, Q) -> F + 'static,
    ) -> Implementation<S> {
        Implementation::new(
            self.name,
            self.version,
            Box::new(move |s, cx| {
                match read::<Q>(cx.data, "server-side rpc query un-bin-io'ing") {
                    Ok(q) => {
                        let response = f(s, q);
                        let conn = cx.conn.clone();
                        let id = cx.id;
                        cx.conn.spawn(async move {
                            let _ = conn.respond(id, Ok(&response.await));
                        });
                    }
                    Err(e) => drop(cx.conn.respond::<R>(cx.id, Err(&e))),
                }
                Flow::Continue
            }),
        )
    }
}

impl<Q: BinShape, R: BinShape> Rpc<Q, R> {
    pub fn shapes(&self) -> RpcShapes {
        RpcShapes::Rpc {
            query: digest::<Q>(),
            response: digest::<R>(),
        }
    }
}

impl<M: BinWrite> OneWay<M> {
    pub fn dispatch(&self, conn: &Connection, msg: &M) -> Result<(), RpcError> {
        conn.send_query(self.name, self.version, conn.next_id(), msg)
    }
}

impl<M: for<'a> BinRead<'a> + 'static> OneWay<M> {
    pub fn implement<S: 'static>(&self, f: impl Fn(&mut S, M) + 'static) -> Implementation<S> {
        Implementation::new(
            self.name,
            self.version,
            Box::new(move |s, cx| {
                match read::<M>(cx.data, "server-side one-way rpc message un-bin-io'ing") {
                    Ok(m) => {
                        f(s, m);
                        Flow::Continue
                    }
                    Err(e) => Flow::Stop(Reason::Protocol(e)),
                }
            }),
        )
    }
}

impl<M: BinShape> OneWay<M> {
    pub fn shapes(&self) -> RpcShapes {
        RpcShapes::OneWay { msg: digest::<M>() }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PipeCloseReason {
    ClosedLocally,
    ClosedRemotely,
    Error(RpcError),
}

#[derive(Debug)]
pub struct Subscription<U> {
    pub id: QueryId,
    pub updates: PipeReader<U>,
    pub close_reason: Ivar<PipeCloseReason>,
}

struct Updates<U> {
    name: &'static str,
    version: i64,
    writer: PipeWriter<U>,
    close_reason: Ivar<PipeCloseReason>,
    pushes_back: bool,
}

impl<U: for<'a> BinRead<'a> + 'static> Updates<U> {
    fn abort(&self, conn: &Connection, id: QueryId) {
        if self
            .close_reason
            .fill(PipeCloseReason::ClosedLocally)
            .is_ok()
        {
            let _ = conn.send_query(self.name, self.version, id, &Tagged::<()>::Bare(ABORT));
        }
    }

    fn fail(&self, e: RpcError) -> Handled {
        let _ = self.close_reason.fill(PipeCloseReason::Error(e.clone()));
        self.writer.close();
        Handled::Remove(Err(e))
    }

    fn on_update(&self, conn: &Connection, id: QueryId, data: Result<&[u8], RpcError>) -> Handled {
        let update = match data
            .and_then(|b| untag(b, OK, EOF).map_err(|e| RpcError::bin_io(UPDATE_AT, &e)))
        {
            Ok(Some(u)) => u,
            Ok(None) => {
                let _ = self.close_reason.fill(PipeCloseReason::ClosedRemotely);
                self.writer.close();
                return Handled::Remove(Ok(()));
            }
            Err(e) => return self.fail(e),
        };
        let update = match read::<U>(update, UPDATE_AT) {
            Ok(u) => u,
            Err(e) => return self.fail(e),
        };
        if self.writer.write(update).is_err() {
            self.abort(conn, id);
            return Handled::Keep;
        }
        if self.pushes_back && self.writer.len() >= PIPE_BUDGET {
            let w = self.writer.clone();
            return Handled::Wait(Box::pin(async move { w.pushback().await }));
        }
        Handled::Keep
    }
}

type Started<I, E> = Result<Result<I, E>, RpcError>;

impl<Q, I, U, E> StateRpc<Q, I, U, E>
where
    Q: BinWrite,
    I: for<'a> BinRead<'a> + 'static,
    U: for<'a> BinRead<'a> + 'static,
    E: for<'a> BinRead<'a> + 'static,
{
    pub async fn dispatch(
        &self,
        conn: &Connection,
        query: &Q,
    ) -> Result<Result<(I, Subscription<U>), E>, RpcError> {
        self.dispatch_with(conn, query, false).await
    }

    pub async fn dispatch_with(
        &self,
        conn: &Connection,
        query: &Q,
        client_pushes_back: bool,
    ) -> Result<Result<(I, Subscription<U>), E>, RpcError> {
        let (tx, mut rx) = pipe::<Started<I, E>>(1);
        let (writer, updates) = pipe::<U>(0);
        let close_reason = Ivar::new();
        let state = Updates {
            name: self.name,
            version: self.version,
            writer,
            close_reason: close_reason.clone(),
            pushes_back: client_pushes_back,
        };
        let watch = state.writer.clone();
        let mut tx = Some(tx);
        let handler: Handler = Box::new(move |conn, id, data| {
            let Some(tx) = tx.take() else {
                return state.on_update(conn, id, data);
            };
            let initial = data.and_then(|b| {
                protocol::read_initial::<I, E>(b).map_err(|e| RpcError::bin_io(INITIAL_AT, &e))
            });
            let started = matches!(initial, Ok(Ok(_)));
            if tx.write(initial).is_err() && started {
                state.abort(conn, id);
            }
            if started {
                Handled::Keep
            } else {
                Handled::Remove(Ok(()))
            }
        });
        let id = conn.dispatch(
            self.name,
            self.version,
            &Tagged::Sized(QUERY, query),
            handler,
        )?;
        let initial = match rx.read().await.unwrap_or(Err(RpcError::ConnectionClosed))? {
            Ok(i) => i,
            Err(e) => return Ok(Err(e)),
        };
        let (name, version, reason) = (self.name, self.version, close_reason.clone());
        let c = conn.clone();
        conn.spawn(async move {
            watch.closed().await;
            if reason.fill(PipeCloseReason::ClosedLocally).is_ok() {
                let _ = c.send_query(name, version, id, &Tagged::<()>::Bare(ABORT));
            }
        });
        Ok(Ok((
            initial,
            Subscription {
                id,
                updates,
                close_reason,
            },
        )))
    }
}

impl<Q, I, U, E> StateRpc<Q, I, U, E>
where
    Q: for<'a> BinRead<'a> + 'static,
    I: BinWrite + 'static,
    U: BinWrite + 'static,
    E: BinWrite + 'static,
{
    pub fn implement<S, F>(&self, f: impl Fn(&S, Q) -> F + 'static) -> Implementation<S>
    where
        S: 'static,
        F: Future<Output = Result<(I, PipeReader<U>), E>> + 'static,
    {
        Implementation::new(
            self.name,
            self.version,
            Box::new(move |s, cx| {
                match untag(cx.data, QUERY, ABORT) {
                    Err(_) => {}
                    Ok(None) => {
                        if let Some(abort) = cx.streams.borrow().get(&cx.id) {
                            let _ = abort.fill(());
                        }
                    }
                    Ok(Some(q)) => match read::<Q>(q, "server-side pipe_rpc query un-bin-io'ing") {
                        Ok(q) => cx.conn.spawn(serve(
                            cx.conn.clone(),
                            cx.streams.clone(),
                            cx.id,
                            f(s, q),
                        )),
                        Err(e) => drop(cx.conn.respond::<()>(cx.id, Err(&e))),
                    },
                }
                Flow::Continue
            }),
        )
    }
}

async fn serve<I: BinWrite, U: BinWrite, E: BinWrite>(
    conn: Connection,
    streams: Streams,
    id: QueryId,
    started: impl Future<Output = Result<(I, PipeReader<U>), E>>,
) {
    let mut reader = match started.await {
        Ok((initial, reader)) => {
            if conn
                .respond(id, Ok(&Initial::<I, E>(Ok(&initial))))
                .is_err()
            {
                return;
            }
            reader
        }
        Err(e) => {
            let _ = conn.respond(id, Ok(&Initial::<I, E>(Err(&e))));
            return;
        }
    };
    let abort = Ivar::new();
    streams.borrow_mut().insert(id, abort.clone());
    while let Either::Right(Some(u)) = select(abort.read(), reader.read()).await {
        if conn.respond(id, Ok(&Tagged::Sized(OK, &u))).is_err() {
            break;
        }
        conn.pushback().await;
    }
    drop(reader);
    streams.borrow_mut().remove(&id);
    let _ = conn.respond(id, Ok(&Tagged::<()>::Bare(EOF)));
}

impl<Q: BinShape, I: BinShape, U: BinShape, E: BinShape> StateRpc<Q, I, U, E> {
    pub fn shapes(&self) -> RpcShapes {
        RpcShapes::Streaming {
            query: digest::<Q>(),
            initial: digest::<I>(),
            update: digest::<U>(),
            error: digest::<E>(),
        }
    }
}

impl<Q, U, E> PipeRpc<Q, U, E> {
    fn state(&self) -> StateRpc<Q, (), U, E> {
        StateRpc::new(self.name, self.version)
    }
}

impl<Q, U, E> PipeRpc<Q, U, E>
where
    Q: BinWrite,
    U: for<'a> BinRead<'a> + 'static,
    E: for<'a> BinRead<'a> + 'static,
{
    pub async fn dispatch(
        &self,
        conn: &Connection,
        query: &Q,
    ) -> Result<Result<Subscription<U>, E>, RpcError> {
        self.dispatch_with(conn, query, false).await
    }

    pub async fn dispatch_with(
        &self,
        conn: &Connection,
        query: &Q,
        client_pushes_back: bool,
    ) -> Result<Result<Subscription<U>, E>, RpcError> {
        let r = self
            .state()
            .dispatch_with(conn, query, client_pushes_back)
            .await?;
        Ok(r.map(|((), s)| s))
    }
}

impl<Q, U, E> PipeRpc<Q, U, E>
where
    Q: for<'a> BinRead<'a> + 'static,
    U: BinWrite + 'static,
    E: BinWrite + 'static,
{
    pub fn implement<S, F>(&self, f: impl Fn(&S, Q) -> F + 'static) -> Implementation<S>
    where
        S: 'static,
        F: Future<Output = Result<PipeReader<U>, E>> + 'static,
    {
        self.state().implement(move |s, q| {
            let started = f(s, q);
            async move { started.await.map(|r| ((), r)) }
        })
    }
}

impl<Q: BinShape, U: BinShape, E: BinShape> PipeRpc<Q, U, E> {
    pub fn shapes(&self) -> RpcShapes {
        self.state().shapes()
    }
}
