use std::fmt::Write as _;
use std::future::Future;
use std::rc::Rc;

use async_kernel::{Config as KernelConfig, Handle, PipeReader, PipeWriter, Scheduler, pipe};
use async_rpc::{
    Config, Connection, Implementations, OnUnknown, OneWay, PipeRpc, Rpc, StateRpc, Transport,
    pipe_pair,
};
use bin_prot::to_vec;
use expect_test::expect;
use time_ns::{Span, Time};

const PING: Rpc<i64, i64> = Rpc::new("ping", 1);
const ECHO: Rpc<String, String> = Rpc::new("echo", 1);
const NOPE: Rpc<i64, i64> = Rpc::new("nope", 1);
const TICKS: PipeRpc<i64, i64, String> = PipeRpc::new("ticks", 1);
const BOOK: StateRpc<String, i64, i64, String> = StateRpc::new("book", 1);
const BURST: PipeRpc<i64, i64, String> = PipeRpc::new("burst", 1);
const LOG: OneWay<String> = OneWay::new("log", 1);

fn run<F: Future<Output = ()> + 'static>(f: impl FnOnce(Handle) -> F) {
    let mut s = Scheduler::new(&KernelConfig::default(), Time::EPOCH).unwrap();
    let h = s.handle();
    let limit = h
        .time_source()
        .with_timeout(Span::minutes(10), f(h.clone()));
    s.block_on(limit)
        .unwrap()
        .expect("scenario finishes within 10 virtual minutes");
}

fn at(h: &Handle) -> String {
    let ms = h.time_source().now().unix_ns() / 1_000_000;
    format!("{:>3}.{:03}", ms / 1000, ms % 1000)
}

fn hex(b: &[u8]) -> String {
    b.iter().fold(String::new(), |mut s, x| {
        write!(s, "{x:02x}").unwrap();
        s
    })
}

fn split(t: Transport) -> (PipeReader<Vec<u8>>, PipeWriter<Vec<u8>>) {
    let Transport::Pipe(r, w) = t else {
        unreachable!()
    };
    (r, w)
}

async fn relay(h: Handle, dir: &'static str, mut r: PipeReader<Vec<u8>>, w: PipeWriter<Vec<u8>>) {
    while let Some(frame) = r.read().await {
        println!("{} {dir} {}", at(&h), hex(&frame));
        if w.write(frame).is_err() {
            break;
        }
    }
    w.close();
    println!("{} {dir} eof", at(&h));
}

fn tapped(h: &Handle) -> (Transport, Transport) {
    let (c, cs) = pipe_pair(64);
    let (sc, s) = pipe_pair(64);
    let (cs_r, cs_w) = split(cs);
    let (sc_r, sc_w) = split(sc);
    drop(h.spawn(relay(h.clone(), "c>s", cs_r, sc_w)));
    drop(h.spawn(relay(h.clone(), "s>c", sc_r, cs_w)));
    (c, s)
}

fn implementations(h: &Handle, on_unknown: OnUnknown<()>) -> Rc<Implementations<()>> {
    let time = h.time_source();
    let ticks = h.clone();
    let book = h.clone();
    let burst = h.clone();
    Rc::new(
        Implementations::new(
            vec![
                PING.implement(|(), x| x + 1),
                ECHO.implement_async(move |(), s| {
                    let time = time.clone();
                    async move {
                        time.after(Span::seconds(5)).await;
                        s
                    }
                }),
                TICKS.implement(move |(), n| {
                    let h = ticks.clone();
                    async move {
                        if n < 0 {
                            return Err(format!("{n} ticks"));
                        }
                        let (w, r) = pipe(16);
                        drop(h.clone().spawn(async move {
                            for i in 0..n {
                                if w.write(i).is_err() {
                                    println!("{} server: tick {i} has no reader", at(&h));
                                    return;
                                }
                                h.time_source().after(Span::seconds(1)).await;
                            }
                        }));
                        Ok(r)
                    }
                }),
                BOOK.implement(move |(), sym| {
                    let (w, r) = pipe(16);
                    let ok = sym == "AAPL";
                    if ok {
                        w.write(-1).unwrap();
                        w.write(1).unwrap();
                    }
                    drop(book.spawn(async move { drop(w) }));
                    async move {
                        if ok {
                            Ok((100, r))
                        } else {
                            Err(format!("no book for {sym}"))
                        }
                    }
                }),
                BURST.implement(move |(), n| {
                    let (w, r) = pipe(0);
                    for i in 0..n {
                        w.write(i).unwrap();
                    }
                    let h = burst.clone();
                    drop(burst.spawn(async move {
                        h.time_source().after(Span::milliseconds(500)).await;
                        println!("{} server queue {}", at(&h), w.len());
                    }));
                    async move { Ok(r) }
                }),
                LOG.implement(|(), m| println!("server log: {m}")),
            ],
            on_unknown,
        )
        .unwrap(),
    )
}

async fn connect(
    h: &Handle,
    config: &Config,
    on_unknown: OnUnknown<()>,
) -> (Connection, Connection) {
    let (c, s) = tapped(h);
    let imps = implementations(h, on_unknown);
    let (h2, cfg) = (h.clone(), config.clone());
    let server = h.spawn(async move { Connection::server(&h2, s, &cfg, imps, ()).await });
    let client = Connection::client(h, c, config).await.unwrap();
    (client, server.await.unwrap())
}

async fn connect_quiet(h: &Handle) -> (Connection, Connection) {
    let (c, s) = pipe_pair(64);
    let imps = implementations(h, OnUnknown::Continue);
    let h2 = h.clone();
    let server =
        h.spawn(async move { Connection::server(&h2, s, &Config::default(), imps, ()).await });
    let client = Connection::client(h, c, &Config::default()).await.unwrap();
    (client, server.await.unwrap())
}

fn rpc_roundtrip() {
    run(|h| async move {
        let (c, s) = connect(&h, &Config::default(), OnUnknown::Continue).await;
        println!("version {}", c.version());
        println!("ping {:?}", PING.dispatch(&c, &41).await);
        println!(
            "echo {:?} at {}",
            ECHO.dispatch(&c, &"hi".to_owned()).await,
            at(&h)
        );
        c.close().await;
        println!("client {:?}", c.close_reason());
        s.close_finished().await;
        println!("server {:?}", s.close_reason());
        println!("ping after close {:?}", PING.dispatch(&c, &1).await);
    });
    expect!(
        r#"
          0.000 c>s 03fd525043000102
          0.000 s>c 03fd525043000102
        version 2
          0.000 c>s 030470696e670101000129
          0.000 s>c 020100012a
        ping Ok(42)
          0.000 c>s 03046563686f01020003026869
          5.000 s>c 02020003026869
        echo Ok("hi") at   5.000
          5.000 c>s eof
        client Some(Local)
          5.000 s>c eof
        server Some(Eof)
        ping after close Err(ConnectionClosed)
        "#
    );
}

fn v1_peer() {
    run(|h| async move {
        let config = Config {
            max_version: 1,
            ..Config::default()
        };
        let (c, s) = connect(&h, &config, OnUnknown::Continue).await;
        println!("versions {} {}", c.version(), s.version());
        println!("ping {:?}", PING.dispatch(&c, &1).await);
    });
    expect!(
        r"
          0.000 c>s 02fd5250430001
          0.000 s>c 02fd5250430001
        versions 1 1
          0.000 c>s 010470696e6701010101
          0.000 s>c 0201000102
        ping Ok(2)
        "
    );
}

fn unknown_rpcs() {
    run(|h| async move {
        let (c, _) = connect(&h, &Config::default(), OnUnknown::Continue).await;
        println!("nope {:?}", NOPE.dispatch(&c, &1).await);
        println!("ping {:?}", PING.dispatch(&c, &1).await);
    });
    expect!(
        r#"
          0.000 c>s 03fd525043000102
          0.000 s>c 03fd525043000102
          0.000 c>s 03046e6f70650101000101
          0.000 s>c 02010104046e6f7065f11d869401
        nope Err(UnimplementedRpc { name: "nope", version: 1 })
          0.000 c>s 030470696e670102000101
          0.000 s>c 0202000102
        ping Ok(2)
        "#
    );
    run(|h| async move {
        let (c, s) = connect(&h, &Config::default(), OnUnknown::Close).await;
        println!("nope {:?}", NOPE.dispatch(&c, &1).await);
        c.close_finished().await;
        println!("client {:?}", c.close_reason());
        println!("server {:?}", s.close_reason());
    });
    expect!(
        r#"
          0.000 c>s 03fd525043000102
          0.000 s>c 03fd525043000102
          0.000 c>s 03046e6f70650101000101
          0.000 s>c 02010104046e6f7065f11d869401
        nope Err(UnimplementedRpc { name: "nope", version: 1 })
          0.000 s>c eof
          0.000 c>s eof
        client Some(Eof)
        server Some(UnknownRpc { name: "nope", version: 1 })
        "#
    );
}

fn one_way() {
    run(|h| async move {
        let (c, _) = connect(&h, &Config::default(), OnUnknown::Continue).await;
        println!("log {:?}", LOG.dispatch(&c, &"filled 100".to_owned()));
        println!("ping {:?}", PING.dispatch(&c, &1).await);
    });
    expect!(
        r"
          0.000 c>s 03fd525043000102
          0.000 s>c 03fd525043000102
        log Ok(())
          0.000 c>s 03036c6f670101000b0a66696c6c656420313030
          0.000 c>s 030470696e670102000101
        server log: filled 100
          0.000 s>c 0202000102
        ping Ok(2)
        "
    );
}

fn pipe_rpc() {
    run(|h| async move {
        let (c, _) = connect(&h, &Config::default(), OnUnknown::Continue).await;
        let mut sub = TICKS.dispatch(&c, &3).await.unwrap().unwrap();
        println!("subscribed id {}", sub.id);
        while let Some(t) = sub.updates.read().await {
            println!("{} tick {t}", at(&h));
        }
        println!("closed {:?}", sub.close_reason.peek());
        println!(
            "refused {:?}",
            TICKS.dispatch(&c, &-1).await.map(|r| r.map(|s| s.id))
        );
    });
    expect!(
        r#"
          0.000 c>s 03fd525043000102
          0.000 s>c 03fd525043000102
          0.000 c>s 03057469636b7301010006d1f52fe20103
          0.000 s>c 02010003000000
          0.000 s>c 02010006798a00000100
        subscribed id 1
          0.000 tick 0
          1.000 s>c 02010006798a00000101
          1.000 tick 1
          2.000 s>c 02010006798a00000102
          2.000 tick 2
          3.000 s>c 0201000439796900
        closed Some(ClosedRemotely)
          3.000 c>s 03057469636b7301020007d1f52fe202ffff
          3.000 s>c 0202000b0001082d31207469636b73
        refused Ok(Err("-1 ticks"))
        "#
    );
}

fn pipe_rpc_abort() {
    run(|h| async move {
        let (c, _) = connect(&h, &Config::default(), OnUnknown::Continue).await;
        let mut sub = TICKS.dispatch(&c, &1000).await.unwrap().unwrap();
        for _ in 0..2 {
            let t = sub.updates.read().await;
            println!("{} tick {t:?}", at(&h));
        }
        let reason = sub.close_reason.clone();
        drop(sub);
        h.time_source().after(Span::seconds(3)).await;
        println!("closed {:?}", reason.peek());
        println!("ping {:?}", PING.dispatch(&c, &1).await);
    });
    expect!(
        r"
          0.000 c>s 03fd525043000102
          0.000 s>c 03fd525043000102
          0.000 c>s 03057469636b7301010008d1f52fe203fee803
          0.000 s>c 02010003000000
          0.000 s>c 02010006798a00000100
          0.000 tick Some(0)
          1.000 s>c 02010006798a00000101
          1.000 tick Some(1)
          1.000 c>s 03057469636b730101000421774e5c
          1.000 s>c 0201000439796900
          2.000 server: tick 2 has no reader
        closed Some(ClosedLocally)
          4.000 c>s 030470696e670102000101
          4.000 s>c 0202000102
        ping Ok(2)
        "
    );
}

fn close_mid_stream() {
    run(|h| async move {
        let (c, _) = connect_quiet(&h).await;
        let mut sub = TICKS.dispatch(&c, &1000).await.unwrap().unwrap();
        for _ in 0..2 {
            let t = sub.updates.read().await;
            println!("{} tick {t:?}", at(&h));
        }
        c.close().await;
        println!("{} closed {:?}", at(&h), sub.close_reason.peek());
        h.time_source().after(Span::seconds(3)).await;
    });
    expect!(
        r"
        0.000 tick Some(0)
        1.000 tick Some(1)
        1.000 closed Some(Error(ConnectionClosed))
        2.000 server: tick 2 has no reader
        "
    );
}

fn state_rpc() {
    run(|h| async move {
        let (c, _) = connect(&h, &Config::default(), OnUnknown::Continue).await;
        let (book, mut sub) = BOOK
            .dispatch(&c, &"AAPL".to_owned())
            .await
            .unwrap()
            .unwrap();
        println!("initial {book}");
        while let Some(d) = sub.updates.read().await {
            println!("delta {d}");
        }
        println!("closed {:?}", sub.close_reason.peek());
        let refused = BOOK.dispatch(&c, &"MSFT".to_owned()).await;
        println!("refused {:?}", refused.map(|r| r.map(|(i, _)| i)));
    });
    expect!(
        r#"
          0.000 c>s 03fd525043000102
          0.000 s>c 03fd525043000102
          0.000 c>s 0304626f6f6b0101000ad1f52fe205044141504c
          0.000 s>c 02010003000064
          0.000 s>c 02010007798a000002ffff
          0.000 s>c 02010006798a00000101
          0.000 s>c 0201000439796900
        initial 100
        delta -1
        delta 1
        closed Some(ClosedRemotely)
          0.000 c>s 0304626f6f6b0102000ad1f52fe205044d534654
          0.000 s>c 020200130001106e6f20626f6f6b20666f72204d534654
        refused Ok(Err("no book for MSFT"))
        "#
    );
}

fn client_pushback() {
    for pushes_back in [false, true] {
        run(|h| async move {
            let (c, s) = connect_quiet(&h).await;
            let mut sub = BURST
                .dispatch_with(&c, &1000, pushes_back)
                .await
                .unwrap()
                .unwrap();
            h.time_source().after(Span::seconds(1)).await;
            println!("pushes_back {pushes_back}: {} buffered", sub.updates.len());
            let mut n = 0;
            while sub.updates.read().await.is_some() {
                n += 1;
            }
            println!(
                "read {n}, closed {:?}, server open {}",
                sub.close_reason.peek(),
                !s.is_closed()
            );
        });
    }
    expect!(
        r"
          0.500 server queue 0
        pushes_back false: 1000 buffered
        read 1000, closed Some(ClosedRemotely), server open true
          0.500 server queue 835
        pushes_back true: 100 buffered
        read 1000, closed Some(ClosedRemotely), server open true
        "
    );
}

fn heartbeats() {
    run(|h| async move {
        let (c, _) = connect(&h, &Config::default(), OnUnknown::Continue).await;
        h.time_source().after(Span::seconds(65)).await;
        println!("{} open {}", at(&h), !c.is_closed());
    });
    expect!(
        r"
         0.000 c>s 03fd525043000102
         0.000 s>c 03fd525043000102
        10.000 s>c 00
        10.000 c>s 00
        20.000 s>c 00
        20.000 c>s 00
        30.000 s>c 00
        30.000 c>s 00
        40.000 s>c 00
        40.000 c>s 00
        50.000 s>c 00
        50.000 c>s 00
        60.000 s>c 00
        60.000 c>s 00
        65.000 open true
        "
    );
}

fn silent_peer() {
    run(|h| async move {
        let (t, peer) = pipe_pair(64);
        let (mut r, w) = split(peer);
        w.write(to_vec(&[4_411_474_i64, 1, 2][..])).unwrap();
        let client = h.spawn({
            let h = h.clone();
            async move { Connection::client(&h, t, &Config::default()).await.unwrap() }
        });
        let peer = h.spawn({
            let h = h.clone();
            async move {
                while let Some(f) = r.read().await {
                    println!("{} peer got {}", at(&h), hex(&f));
                }
                println!("{} peer eof", at(&h));
                drop(w);
            }
        });
        let c = client.await;
        let reason = c.close_started().await;
        println!("{} closed {reason:?}", at(&h));
        peer.await;
    });
    expect!(
        r"
         0.000 peer got 03fd525043000102
        10.000 peer got 00
        20.000 peer got 00
        30.000 peer got 00
        40.000 closed HeartbeatTimeout(Span(30000000000))
        40.000 peer eof
        "
    );
}

fn protocol_violations() {
    for frame in [vec![2, 9, 0, 0], vec![9]] {
        run(|h| async move {
            let (t, peer) = pipe_pair(64);
            let (_r, w) = split(peer);
            w.write(to_vec(&[4_411_474_i64, 1, 2][..])).unwrap();
            let c = Connection::client(&h, t, &Config::default()).await.unwrap();
            w.write(frame).unwrap();
            println!("{:?}", c.close_started().await);
        });
    }
    run(|h| async move {
        let (t, peer) = pipe_pair(64);
        let (mut r, w) = split(peer);
        w.write(to_vec(&[4_411_474_i64, 1, 2][..])).unwrap();
        let c = Connection::client(&h, t, &Config::default()).await.unwrap();
        let c2 = c.clone();
        let sub = h.spawn(async move { TICKS.dispatch(&c2, &3).await.map(|r| r.map(|s| s.id)) });
        r.read().await.unwrap();
        println!("query {}", hex(&r.read().await.unwrap()));
        w.write(vec![2, 1, 0, 3, 0, 0, 0]).unwrap();
        println!("subscribed {:?}", sub.await);
        w.write(vec![2, 1, 0, 4, 0xde, 0xad, 0xbe, 0xef]).unwrap();
        println!("{:?}", c.close_started().await);
    });
    expect!(
        r#"
        Protocol(UnknownQueryId(QueryId(9)))
        Protocol(BinIoExn(List([List([Atom("location"), Atom("connection message un-bin-io'ing")]), List([Atom("exn"), Atom("tag 9 out of range for Message")])])))
        query 03057469636b7301010006d1f52fe20103
        subscribed Ok(Ok(QueryId(1)))
        Protocol(BinIoExn(List([List([Atom("location"), Atom("client-side streaming_rpc response un-bin-io'ing")]), List([Atom("exn"), Atom("tag 44510 out of range for polymorphic variant")])])))
        "#
    );
}

fn handshake_failures() {
    let headers: [Option<Vec<i64>>; 4] = [
        None,
        Some(vec![843_207_243, 1]),
        Some(vec![4_411_474, 3]),
        Some(vec![1]),
    ];
    for header in headers {
        run(|h| async move {
            let (t, peer) = pipe_pair(64);
            let (_r, w) = split(peer);
            if let Some(header) = header {
                w.write(to_vec(&header[..])).unwrap();
            }
            let c = Connection::client(&h, t, &Config::default()).await;
            println!("{} {:?}", at(&h), c.map(|c| c.version()));
        });
    }
    run(|h| async move {
        let (t, peer) = pipe_pair(64);
        drop(peer);
        println!(
            "{:?}",
            Connection::client(&h, t, &Config::default())
                .await
                .map(|c| c.version())
        );
    });
    expect!(
        r#"
         30.000 Err(Timeout)
          0.000 Err(Negotiation("peer speaks another protocol, magic 843207243"))
          0.000 Err(Negotiation("no shared version: us [4411474, 1, 2], peer [4411474, 3]"))
          0.000 Ok(1)
        Err(Transport("pipe closed"))
        "#
    );
}

fn close_fails_open_queries() {
    run(|h| async move {
        let (c, _) = connect(&h, &Config::default(), OnUnknown::Continue).await;
        let c2 = c.clone();
        let echo = h.spawn(async move { ECHO.dispatch(&c2, &"slow".to_owned()).await });
        h.time_source().after(Span::seconds(1)).await;
        c.close().await;
        println!("{} echo {:?}", at(&h), echo.await);
    });
    expect!(
        r"
        0.000 c>s 03fd525043000102
        0.000 s>c 03fd525043000102
        0.000 c>s 03046563686f0101000504736c6f77
        1.000 c>s eof
        1.000 echo Err(ConnectionClosed)
        1.000 s>c eof
        "
    );
}

fn duplicate_implementations() {
    let imps = Implementations::new(
        vec![PING.implement(|(), x| x), PING.implement(|(), x| x)],
        OnUnknown::<()>::Continue,
    );
    println!("{:?}", imps.map(|i| i.descriptions()));
    expect!(
        r#"
        Err(Duplicate { name: "ping", version: 1 })
        "#
    );
}

fn shapes() {
    println!("{:?}", PING.shapes());
    println!("{:?}", TICKS.shapes());
    expect!(
        r"
        Rpc { query: 0078f5c24ad346a7066cb6673cd5c3cb, response: 0078f5c24ad346a7066cb6673cd5c3cb }
        Streaming { query: 0078f5c24ad346a7066cb6673cd5c3cb, initial: 86ba5df747eec837f0b391dd49f33f9e, update: 0078f5c24ad346a7066cb6673cd5c3cb, error: d9a8da25d5656b016fb4dbdc2e4197fb }
        "
    );
}

expect_test::main!(
    rpc_roundtrip,
    v1_peer,
    unknown_rpcs,
    one_way,
    pipe_rpc,
    pipe_rpc_abort,
    close_mid_stream,
    state_rpc,
    client_pushback,
    heartbeats,
    silent_peer,
    protocol_violations,
    handshake_failures,
    close_fails_open_queries,
    duplicate_implementations,
    shapes,
);
