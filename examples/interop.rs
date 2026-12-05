use std::env;
use std::net::SocketAddr;
use std::process::ExitCode;
use std::rc::Rc;

use async_kernel::pipe;
use async_rpc::{
    Config, Connection, Implementations, OnUnknown, OneWay, PipeCloseReason, PipeRpc, Rpc,
    RpcError, StateRpc, Transport,
};
use async_unix::{Handle, Runtime};
use time_ns::Span;

const PING: Rpc<i64, i64> = Rpc::new("ping", 1);
const ECHO: Rpc<String, String> = Rpc::new("echo", 1);
const NOPE: Rpc<i64, i64> = Rpc::new("nope", 1);
const TICKS: PipeRpc<i64, i64, String> = PipeRpc::new("ticks", 1);
const BOOK: StateRpc<String, i64, i64, String> = StateRpc::new("book", 1);
const LOG: OneWay<String> = OneWay::new("log", 1);

fn implementations(h: &Handle) -> Rc<Implementations<()>> {
    let k = h.kernel().clone();
    let imps = vec![
        PING.implement(|(), x| x + 1),
        ECHO.implement_async(|(), s| async move { s }),
        TICKS.implement(move |(), n| {
            let k = k.clone();
            async move {
                if n < 0 {
                    return Err(format!("{n} ticks"));
                }
                let (w, r) = pipe(16);
                drop(k.clone().spawn(async move {
                    for i in 0..n {
                        if w.write(i).is_err() {
                            return;
                        }
                        k.time_source().after(Span::milliseconds(10)).await;
                    }
                }));
                Ok(r)
            }
        }),
        BOOK.implement(|(), sym| {
            let (w, r) = pipe(16);
            let found = sym == "AAPL";
            if found {
                w.write(-1).expect("open pipe");
                w.write(1).expect("open pipe");
            }
            async move {
                drop(w);
                if found {
                    Ok((100, r))
                } else {
                    Err(format!("no book for {sym}"))
                }
            }
        }),
        LOG.implement(|(), m| eprintln!("server log: {m}")),
    ];
    Rc::new(Implementations::new(imps, OnUnknown::Continue).expect("unique rpcs"))
}

async fn serve(h: Handle, addr: SocketAddr) -> Result<(), String> {
    let mut listener = async_unix::listen(&h, addr, 16).map_err(|e| e.to_string())?;
    println!("listening");
    let (r, w, _) = listener.accept().await.map_err(|e| e.to_string())?;
    let conn = Connection::server(
        h.kernel(),
        Transport::Tcp(r, w),
        &Config::default(),
        implementations(&h),
        (),
    )
    .await
    .map_err(|e| e.to_string())?;
    let reason = conn.close_started().await;
    conn.close_finished().await;
    eprintln!("server closed: {reason}");
    Ok(())
}

fn reason(r: Option<&PipeCloseReason>) -> &'static str {
    match r {
        Some(PipeCloseReason::ClosedRemotely) => "closed remotely",
        Some(PipeCloseReason::ClosedLocally) => "closed locally",
        Some(PipeCloseReason::Error(_)) => "error",
        None => "open",
    }
}

async fn client(h: Handle, addr: SocketAddr) -> Result<(), String> {
    let (reader, writer) = async_unix::connect(&h, addr, Span::seconds(5))
        .await
        .map_err(|e| e.to_string())?;
    let c = Connection::client(
        h.kernel(),
        Transport::Tcp(reader, writer),
        &Config::default(),
    )
    .await
    .map_err(|e| e.to_string())?;
    let e = |err: RpcError| err.to_string();
    println!("ping {}", PING.dispatch(&c, &41).await.map_err(e)?);
    println!(
        "echo {}",
        ECHO.dispatch(&c, &"hi".to_owned()).await.map_err(e)?
    );
    match NOPE.dispatch(&c, &1).await {
        Err(RpcError::UnimplementedRpc { name, version }) => {
            println!("nope unimplemented {name} {version}");
        }
        r => return Err(format!("nope {r:?}")),
    }
    LOG.dispatch(&c, &"filled 100".to_owned()).map_err(e)?;
    println!("log sent");
    let mut sub = TICKS.dispatch(&c, &3).await.map_err(e)??;
    while let Some(t) = sub.updates.read().await {
        println!("tick {t}");
    }
    println!("ticks {}", reason(sub.close_reason.peek().as_ref()));
    match TICKS.dispatch(&c, &-1).await.map_err(e)? {
        Err(why) => println!("ticks refused {why}"),
        Ok(_) => return Err("ticks -1 accepted".to_owned()),
    }
    let mut sub = TICKS.dispatch(&c, &1000).await.map_err(e)??;
    for _ in 0..2 {
        println!("tick {:?}", sub.updates.read().await);
    }
    let closed = sub.close_reason.clone();
    drop(sub);
    println!("ping {}", PING.dispatch(&c, &1).await.map_err(e)?);
    println!("ticks {}", reason(closed.peek().as_ref()));
    let (book, mut sub) = BOOK.dispatch(&c, &"AAPL".to_owned()).await.map_err(e)??;
    println!("book {book}");
    while let Some(d) = sub.updates.read().await {
        println!("delta {d}");
    }
    println!("book {}", reason(sub.close_reason.peek().as_ref()));
    match BOOK.dispatch(&c, &"MSFT".to_owned()).await.map_err(e)? {
        Err(why) => println!("book refused {why}"),
        Ok(_) => return Err("MSFT accepted".to_owned()),
    }
    c.close().await;
    println!("closed");
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    let (Some(mode), Some(Ok(addr))) = (args.get(1), args.get(2).map(|a| a.parse())) else {
        eprintln!("usage: interop server|client HOST:PORT");
        return ExitCode::FAILURE;
    };
    let mut rt = Runtime::new(&async_unix::Config::default()).expect("runtime");
    let h = rt.handle();
    let r = match mode.as_str() {
        "server" => rt.block_on(serve(h, addr)),
        "client" => rt.block_on(client(h, addr)),
        _ => Ok(Err(format!("unknown mode {mode}"))),
    };
    match r {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(e)) => {
            eprintln!("interop: {e}");
            ExitCode::FAILURE
        }
        Err(e) => {
            eprintln!("interop: {e}");
            ExitCode::FAILURE
        }
    }
}
