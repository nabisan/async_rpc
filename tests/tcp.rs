use std::rc::Rc;

use async_rpc::{Config, Connection, Implementations, OnUnknown, Reason, Rpc, Transport};
use async_unix::socket2::{Domain, Socket, Type};
use async_unix::{Handle, Runtime, stream};

const ECHO: Rpc<String, String> = Rpc::new("echo", 1);
const PING: Rpc<i64, i64> = Rpc::new("ping", 1);

fn pair(h: &Handle) -> (Transport, Transport) {
    let (a, b) = Socket::pair(Domain::UNIX, Type::STREAM, None).expect("socketpair");
    let (ar, aw) = stream(h, a).expect("stream");
    let (br, bw) = stream(h, b).expect("stream");
    (Transport::Tcp(ar, aw), Transport::Tcp(br, bw))
}

fn serve(h: &Handle, t: Transport) {
    let imps = Rc::new(
        Implementations::new(
            vec![ECHO.implement(|(), s| s), PING.implement(|(), x| x + 1)],
            OnUnknown::Continue,
        )
        .expect("unique rpcs"),
    );
    let k = h.kernel().clone();
    drop(h.spawn(async move {
        let conn = Connection::server(&k, t, &Config::default(), imps, ())
            .await
            .expect("handshake");
        conn.close_finished().await;
    }));
}

#[test]
fn frames_split_across_reads_and_grow_the_buffer() {
    let config = async_unix::Config {
        read_buf: 16,
        ..async_unix::Config::default()
    };
    let mut rt = Runtime::new(&config).expect("runtime");
    let h = rt.handle();
    let sizes = [0, 1, 7, 8, 9, 4095, 4096, 200_000];
    let got = rt
        .block_on(async move {
            let (c, s) = pair(&h);
            serve(&h, s);
            let c = Connection::client(h.kernel(), c, &Config::default())
                .await
                .expect("handshake");
            let mut got = Vec::new();
            for n in sizes {
                let s: String = "abcdefgh".chars().cycle().take(n).collect();
                got.push(ECHO.dispatch(&c, &s).await == Ok(s));
            }
            let pings: Vec<_> = (0..100)
                .map(|i| {
                    let c = c.clone();
                    h.spawn(async move { PING.dispatch(&c, &i).await })
                })
                .collect();
            for (i, p) in (0..100).zip(pings) {
                got.push(p.await == Ok(i + 1));
            }
            c.close().await;
            got
        })
        .expect("runs");
    assert!(got.iter().all(|ok| *ok), "{got:?}");
}

#[test]
fn oversized_frame_closes_the_reader() {
    let config = async_unix::Config {
        read_buf: 64,
        read_max: 1024,
        ..async_unix::Config::default()
    };
    let mut rt = Runtime::new(&config).expect("runtime");
    let h = rt.handle();
    let reason = rt
        .block_on(async move {
            let (c, s) = pair(&h);
            serve(&h, s);
            let c = Connection::client(h.kernel(), c, &Config::default())
                .await
                .expect("handshake");
            let big = "x".repeat(4096);
            let r = ECHO.dispatch(&c, &big).await;
            (r, c.close_started().await)
        })
        .expect("runs");
    assert_eq!(reason.0, Err(async_rpc::RpcError::ConnectionClosed));
    assert_eq!(reason.1, Reason::Eof);
}
