use std::cell::RefCell;
use std::net::Ipv4Addr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use async_rpc::persistent::{self, Jitter};
use async_rpc::{Config, Connection, Implementations, OnUnknown, Rpc, Transport};
use async_unix::Runtime;
use time_ns::Span;

const PING: Rpc<i64, i64> = Rpc::new("ping", 1);
const ROUNDS: usize = 2_000;

fn main() {
    let mut rt = Runtime::new(&async_unix::Config::default()).expect("runtime");
    let h = rt.handle();
    let mut spent = rt
        .block_on(async move {
            let mut listener =
                async_unix::listen(&h, (Ipv4Addr::LOCALHOST, 0).into(), 16).expect("listen");
            let addr = listener.local_addr().expect("addr");
            let imps = Rc::new(
                Implementations::new(vec![PING.implement(|(), x| x + 1)], OnUnknown::Continue)
                    .expect("unique rpcs"),
            );
            let kept: Rc<RefCell<Vec<Connection>>> = Rc::new(RefCell::new(Vec::new()));
            let (kernel, server_side) = (h.kernel().clone(), kept.clone());
            drop(h.spawn(async move {
                while let Ok((reader, writer, _)) = listener.accept().await {
                    let (imps, server_side, k) =
                        (imps.clone(), server_side.clone(), kernel.clone());
                    drop(kernel.spawn(async move {
                        let t = Transport::Tcp(reader, writer);
                        if let Ok(c) = Connection::server(&k, t, &Config::default(), imps, ()).await
                        {
                            server_side.borrow_mut().push(c);
                        }
                    }));
                }
            }));
            let mut config = persistent::Config::new("ping server");
            config.retry_delay = Box::new(|| Span::ZERO);
            config.jitter = Jitter::Off;
            let p = persistent::tcp(
                &h,
                config,
                Config::default(),
                move || async move { Ok(addr) },
            );
            let mut spent = Vec::with_capacity(ROUNDS);
            for _ in 0..ROUNDS {
                let conn = p.connected().await.expect("open");
                assert_eq!(PING.dispatch(&conn, &1).await, Ok(2));
                while kept.borrow().is_empty() {
                    h.kernel().yield_now().await;
                }
                let server = kept.borrow_mut().pop().expect("server side");
                let start = Instant::now();
                drop(h.spawn(async move { server.close().await }));
                conn.close_finished().await;
                let next = p.connected().await.expect("open");
                spent.push(start.elapsed());
                drop(next);
            }
            p.close().await;
            spent
        })
        .expect("runs");
    spent.sort();
    let us = |d: Duration| d.as_secs_f64() * 1e6;
    println!(
        "server drops, client reconnects over loopback ({ROUNDS} rounds): \
         p50 {:.1} us  p99 {:.1} us  max {:.1} us",
        us(spent[ROUNDS / 2]),
        us(spent[ROUNDS * 99 / 100]),
        us(spent[ROUNDS - 1])
    );
}
