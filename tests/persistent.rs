use std::cell::RefCell;
use std::future::poll_fn;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use async_kernel::{Ivar, Task};
use async_rpc::persistent::{self, ConnectError, Event, Jitter};
use async_rpc::{Config, Connection, Implementations, OnUnknown, Reason, Rpc, Transport};
use async_unix::{Handle, Runtime};
use time_ns::Span;

const PING: Rpc<i64, i64> = Rpc::new("ping", 1);

struct Server {
    stop: Ivar<()>,
    conns: Rc<RefCell<Vec<Connection>>>,
    accept: Task<()>,
}

impl Server {
    fn start(h: &Handle, addr: SocketAddr) -> (Server, SocketAddr) {
        let mut listener = async_unix::listen(h, addr, 16).expect("listen");
        let addr = listener.local_addr().expect("addr");
        let imps = Rc::new(
            Implementations::new(vec![PING.implement(|(), x| x + 1)], OnUnknown::Continue)
                .expect("unique rpcs"),
        );
        let (stop, conns) = (Ivar::new(), Rc::new(RefCell::new(Vec::new())));
        let (stopped, kept, k) = (stop.read(), conns.clone(), h.kernel().clone());
        let accept = h.spawn(async move {
            let mut stopped = pin!(stopped);
            loop {
                let mut next = pin!(listener.accept());
                let accepted = poll_fn(|cx| {
                    if stopped.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(None);
                    }
                    next.as_mut().poll(cx).map(Some)
                })
                .await;
                let Some(Ok((reader, writer, _))) = accepted else {
                    return;
                };
                let (imps, kept, k2) = (imps.clone(), kept.clone(), k.clone());
                drop(k.spawn(async move {
                    let t = Transport::Tcp(reader, writer);
                    if let Ok(c) = Connection::server(&k2, t, &Config::default(), imps, ()).await {
                        kept.borrow_mut().push(c);
                    }
                }));
            }
        });
        (
            Server {
                stop,
                conns,
                accept,
            },
            addr,
        )
    }

    async fn kill(self) {
        let _ = self.stop.fill(());
        self.accept.await;
        let conns = self.conns.borrow().clone();
        for c in conns {
            c.close().await;
        }
    }
}

fn show(e: &Event<SocketAddr, Connection, ConnectError>) -> String {
    match e {
        Event::AttemptingToConnect => "attempting".into(),
        Event::ObtainedAddress(_) => "address".into(),
        Event::FailedToConnect(ConnectError::Io(k, _)) => format!("failed {k:?}"),
        Event::FailedToConnect(e) => format!("failed {e}"),
        Event::Connected(_) => "connected".into(),
        Event::Disconnected => "disconnected".into(),
    }
}

#[test]
fn reconnects_after_server_restart() {
    let mut rt = Runtime::new(&async_unix::Config::default()).expect("runtime");
    let h = rt.handle();
    let (r1, reason, r2, log) = rt
        .block_on(async move {
            let (first, addr) = Server::start(&h, (Ipv4Addr::LOCALHOST, 0).into());
            let log = Rc::new(RefCell::new(Vec::new()));
            let refused = Ivar::new();
            let mut config = persistent::Config::new("ping server");
            config.retry_delay = Box::new(|| Span::milliseconds(20));
            config.jitter = Jitter::Off;
            let (seen, first_refusal) = (log.clone(), refused.clone());
            config.on_event = Box::new(move |e| {
                if matches!(e, Event::FailedToConnect(_)) {
                    let _ = first_refusal.fill(());
                }
                seen.borrow_mut().push(show(&e));
                Box::pin(async {})
            });
            let p = persistent::tcp(
                &h,
                config,
                Config::default(),
                move || async move { Ok(addr) },
            );
            let c1 = p.connected().await.expect("open");
            let r1 = PING.dispatch(&c1, &1).await;
            first.kill().await;
            let reason = c1.close_started().await;
            refused.read().await;
            let (second, _) = Server::start(&h, addr);
            let c2 = p.connected().await.expect("open");
            let r2 = PING.dispatch(&c2, &2).await;
            p.close().await;
            second.kill().await;
            let log = log.borrow().clone();
            (r1, reason, r2, log)
        })
        .expect("runs");
    assert_eq!(r1, Ok(2));
    assert_eq!(reason, Reason::Eof);
    assert_eq!(r2, Ok(3));
    assert_eq!(
        log,
        [
            "attempting",
            "address",
            "connected",
            "disconnected",
            "attempting",
            "address",
            "failed ConnectionRefused",
            "connected",
            "disconnected",
        ]
    );
}
