use std::error::Error;
use std::fmt;

use bin_prot::{BinRead, BinShape, BinWrite, Bytes, Full, ReadError, Reader, Shape, Writer};

use crate::sexp::Sexp;

pub(crate) const MAGIC: i64 = 4_411_474;
const OTHER_MAGIC: [i64; 2] = [843_207_243, 5_521_995];
const MAX_VERSION: i64 = 1_000_000;
const MAX_HEADER: usize = 100;

pub(crate) const fn poly_tag(name: &str) -> [u8; 4] {
    let b = name.as_bytes();
    let mut h: u32 = 0;
    let mut i = 0;
    while i < b.len() {
        h = h.wrapping_mul(223).wrapping_add(b[i] as u32);
        i += 1;
    }
    (((h & 0x7fff_ffff) << 1) | 1).to_le_bytes()
}

pub(crate) const QUERY: [u8; 4] = poly_tag("Query");
pub(crate) const ABORT: [u8; 4] = poly_tag("Abort");
pub(crate) const OK: [u8; 4] = poly_tag("Ok");
pub(crate) const EOF: [u8; 4] = poly_tag("Eof");
const VERSION: [u8; 4] = poly_tag("Version");

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QueryId(pub i64);

impl fmt::Display for QueryId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl BinWrite for QueryId {
    fn size(&self) -> usize {
        self.0.size()
    }

    fn write(&self, w: &mut Writer<'_>) -> Result<(), Full> {
        self.0.write(w)
    }
}

impl BinRead<'_> for QueryId {
    fn read(r: &mut Reader<'_>) -> Result<QueryId, ReadError> {
        Ok(QueryId(r.int()?))
    }
}

impl BinShape for QueryId {
    fn shape() -> Shape {
        Shape::Base("int63", Vec::new())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcError {
    BinIoExn(Sexp),
    ConnectionClosed,
    WriteError(Sexp),
    UncaughtExn(Sexp),
    UnimplementedRpc { name: String, version: i64 },
    UnknownQueryId(QueryId),
}

impl RpcError {
    pub(crate) fn bin_io(location: &str, e: &ReadError) -> RpcError {
        RpcError::BinIoExn(Sexp::List(vec![
            Sexp::field("location", Sexp::atom(location)),
            Sexp::field("exn", Sexp::atom(e.to_string())),
        ]))
    }
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RpcError::BinIoExn(s) => write!(f, "bin_io error: {s}"),
            RpcError::ConnectionClosed => f.write_str("connection closed"),
            RpcError::WriteError(s) => write!(f, "write error: {s}"),
            RpcError::UncaughtExn(s) => write!(f, "uncaught exception in peer: {s}"),
            RpcError::UnimplementedRpc { name, version } => {
                write!(f, "unimplemented rpc {name} version {version}")
            }
            RpcError::UnknownQueryId(id) => write!(f, "unknown query id {id}"),
        }
    }
}

impl Error for RpcError {}

impl BinWrite for RpcError {
    fn size(&self) -> usize {
        1 + match self {
            RpcError::BinIoExn(s) | RpcError::WriteError(s) | RpcError::UncaughtExn(s) => s.size(),
            RpcError::ConnectionClosed => 0,
            RpcError::UnimplementedRpc { name, version } => name.size() + 4 + version.size(),
            RpcError::UnknownQueryId(id) => id.size(),
        }
    }

    fn write(&self, w: &mut Writer<'_>) -> Result<(), Full> {
        match self {
            RpcError::BinIoExn(s) => {
                w.u8(0)?;
                s.write(w)
            }
            RpcError::ConnectionClosed => w.u8(1),
            RpcError::WriteError(s) => {
                w.u8(2)?;
                s.write(w)
            }
            RpcError::UncaughtExn(s) => {
                w.u8(3)?;
                s.write(w)
            }
            RpcError::UnimplementedRpc { name, version } => {
                w.u8(4)?;
                name.write(w)?;
                w.bytes(&VERSION)?;
                version.write(w)
            }
            RpcError::UnknownQueryId(id) => {
                w.u8(5)?;
                id.write(w)
            }
        }
    }
}

impl BinRead<'_> for RpcError {
    fn read(r: &mut Reader<'_>) -> Result<RpcError, ReadError> {
        match r.u8()? {
            0 => Ok(RpcError::BinIoExn(Sexp::read(r)?)),
            1 => Ok(RpcError::ConnectionClosed),
            2 => Ok(RpcError::WriteError(Sexp::read(r)?)),
            3 => Ok(RpcError::UncaughtExn(Sexp::read(r)?)),
            4 => {
                let name = String::read(r)?;
                if r.take(4)? != VERSION {
                    return Err(ReadError::SumTag {
                        ty: "[ `Version of int ]",
                        tag: 0,
                    });
                }
                Ok(RpcError::UnimplementedRpc {
                    name,
                    version: r.int()?,
                })
            }
            5 => Ok(RpcError::UnknownQueryId(QueryId::read(r)?)),
            tag => Err(ReadError::SumTag {
                ty: "Rpc_error",
                tag: u16::from(tag),
            }),
        }
    }
}

impl BinShape for RpcError {
    fn shape() -> Shape {
        Shape::Variant(vec![
            ("Bin_io_exn", vec![Sexp::shape()]),
            ("Connection_closed", Vec::new()),
            ("Write_error", vec![Sexp::shape()]),
            ("Uncaught_exn", vec![Sexp::shape()]),
            (
                "Unimplemented_rpc",
                vec![
                    String::shape(),
                    Shape::PolyVariant(vec![("Version", Some(Shape::Base("int", Vec::new())))]),
                ],
            ),
            ("Unknown_query_id", vec![QueryId::shape()]),
        ])
    }
}

pub(crate) fn header(max_version: i64) -> Vec<i64> {
    let mut h = vec![MAGIC];
    h.extend(1..=max_version);
    h
}

pub(crate) fn read_header(frame: &[u8]) -> Result<Vec<i64>, ReadError> {
    let mut r = Reader::new(frame);
    let n = usize::read(&mut r)?;
    if n > MAX_HEADER {
        return Err(ReadError::Depth {
            ty: "Protocol_version_header",
            max: MAX_HEADER,
        });
    }
    let h = (0..n).map(|_| r.int()).collect::<Result<Vec<i64>, _>>()?;
    match r.remaining() {
        0 => Ok(h),
        _ => Err(ReadError::Trailing {
            used: r.pos(),
            len: frame.len(),
        }),
    }
}

pub(crate) fn negotiate(us: &[i64], peer: &[i64]) -> Result<i64, String> {
    let magic: Vec<i64> = peer
        .iter()
        .copied()
        .filter(|v| *v == MAGIC || OTHER_MAGIC.contains(v))
        .collect();
    match magic[..] {
        [] | [MAGIC] => {}
        [_] => return Err(format!("peer speaks another protocol, magic {}", magic[0])),
        _ => return Err(format!("peer sent several magic numbers {magic:?}")),
    }
    us.iter()
        .copied()
        .filter(|v| *v != MAGIC && peer.contains(v) && *v <= MAX_VERSION)
        .max()
        .ok_or_else(|| format!("no shared version: us {us:?}, peer {peer:?}"))
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Query<'a> {
    pub(crate) tag: &'a str,
    pub(crate) version: i64,
    pub(crate) id: QueryId,
    pub(crate) data: &'a [u8],
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Message<'a> {
    Heartbeat,
    Query(Query<'a>),
    Response {
        id: QueryId,
        data: Result<&'a [u8], RpcError>,
    },
}

fn sized<'a>(r: &mut Reader<'a>) -> Result<&'a [u8], ReadError> {
    let len = usize::read(r)?;
    let used = r.pos();
    match len.cmp(&r.remaining()) {
        std::cmp::Ordering::Equal => r.take(len),
        std::cmp::Ordering::Less => Err(ReadError::Trailing {
            used: used + len,
            len: used + r.remaining(),
        }),
        std::cmp::Ordering::Greater => Err(ReadError::Short),
    }
}

fn whole<T>(r: &Reader<'_>, len: usize, v: T) -> Result<T, ReadError> {
    match r.remaining() {
        0 => Ok(v),
        _ => Err(ReadError::Trailing { used: r.pos(), len }),
    }
}

pub(crate) fn decode(frame: &[u8]) -> Result<Message<'_>, ReadError> {
    let mut r = Reader::new(frame);
    let m = match r.u8()? {
        0 => Message::Heartbeat,
        tag @ (1 | 3) => {
            let name = <&str>::read(&mut r)?;
            let version = r.int()?;
            let id = QueryId::read(&mut r)?;
            if tag == 3 {
                Option::<Bytes<'_>>::read(&mut r)?;
            }
            Message::Query(Query {
                tag: name,
                version,
                id,
                data: sized(&mut r)?,
            })
        }
        2 => {
            let id = QueryId::read(&mut r)?;
            let data = match r.u8()? {
                0 => Ok(sized(&mut r)?),
                1 => Err(RpcError::read(&mut r)?),
                tag => {
                    return Err(ReadError::SumTag {
                        ty: "Rpc_result",
                        tag: u16::from(tag),
                    });
                }
            };
            Message::Response { id, data }
        }
        tag => {
            return Err(ReadError::SumTag {
                ty: "Message",
                tag: u16::from(tag),
            });
        }
    };
    whole(&r, frame.len(), m)
}

#[derive(Debug)]
pub(crate) struct Heartbeat;

impl BinWrite for Heartbeat {
    fn size(&self) -> usize {
        1
    }

    fn write(&self, w: &mut Writer<'_>) -> Result<(), Full> {
        w.u8(0)
    }
}

#[derive(Debug)]
pub(crate) struct QueryOut<'a, P: ?Sized> {
    pub(crate) v1: bool,
    pub(crate) tag: &'a str,
    pub(crate) version: i64,
    pub(crate) id: QueryId,
    pub(crate) data: &'a P,
}

impl<P: BinWrite + ?Sized> BinWrite for QueryOut<'_, P> {
    fn size(&self) -> usize {
        let len = self.data.size();
        1 + self.tag.size()
            + self.version.size()
            + self.id.size()
            + usize::from(!self.v1)
            + len.size()
            + len
    }

    fn write(&self, w: &mut Writer<'_>) -> Result<(), Full> {
        w.u8(if self.v1 { 1 } else { 3 })?;
        self.tag.write(w)?;
        self.version.write(w)?;
        self.id.write(w)?;
        if !self.v1 {
            w.u8(0)?;
        }
        self.data.size().write(w)?;
        self.data.write(w)
    }
}

#[derive(Debug)]
pub(crate) struct ResponseOut<'a, P: ?Sized> {
    pub(crate) id: QueryId,
    pub(crate) data: Result<&'a P, &'a RpcError>,
}

impl<P: BinWrite + ?Sized> BinWrite for ResponseOut<'_, P> {
    fn size(&self) -> usize {
        2 + self.id.size()
            + match self.data {
                Ok(p) => p.size().size() + p.size(),
                Err(e) => e.size(),
            }
    }

    fn write(&self, w: &mut Writer<'_>) -> Result<(), Full> {
        w.u8(2)?;
        self.id.write(w)?;
        match self.data {
            Ok(p) => {
                w.u8(0)?;
                p.size().write(w)?;
                p.write(w)
            }
            Err(e) => {
                w.u8(1)?;
                e.write(w)
            }
        }
    }
}

#[derive(Debug)]
pub(crate) enum Tagged<'a, P: ?Sized> {
    Sized([u8; 4], &'a P),
    Bare([u8; 4]),
}

impl<P: BinWrite + ?Sized> BinWrite for Tagged<'_, P> {
    fn size(&self) -> usize {
        match self {
            Tagged::Sized(_, p) => 4 + p.size().size() + p.size(),
            Tagged::Bare(_) => 4,
        }
    }

    fn write(&self, w: &mut Writer<'_>) -> Result<(), Full> {
        match self {
            Tagged::Sized(tag, p) => {
                w.bytes(tag)?;
                p.size().write(w)?;
                p.write(w)
            }
            Tagged::Bare(tag) => w.bytes(tag),
        }
    }
}

pub(crate) fn untag(
    data: &[u8],
    sized_tag: [u8; 4],
    bare_tag: [u8; 4],
) -> Result<Option<&[u8]>, ReadError> {
    let mut r = Reader::new(data);
    let tag = r.take(4)?;
    if tag == sized_tag {
        sized(&mut r).map(Some)
    } else if tag == bare_tag {
        whole(&r, data.len(), None)
    } else {
        Err(ReadError::SumTag {
            ty: "polymorphic variant",
            tag: u16::from_le_bytes([tag[0], tag[1]]),
        })
    }
}

#[derive(Debug)]
pub(crate) struct Initial<'a, I: ?Sized, E: ?Sized>(pub(crate) Result<&'a I, &'a E>);

impl<I: BinWrite + ?Sized, E: BinWrite + ?Sized> BinWrite for Initial<'_, I, E> {
    fn size(&self) -> usize {
        2 + match self.0 {
            Ok(i) => i.size(),
            Err(e) => e.size(),
        }
    }

    fn write(&self, w: &mut Writer<'_>) -> Result<(), Full> {
        QueryId(0).write(w)?;
        match self.0 {
            Ok(i) => {
                w.u8(0)?;
                i.write(w)
            }
            Err(e) => {
                w.u8(1)?;
                e.write(w)
            }
        }
    }
}

pub(crate) fn read_initial<'a, I: BinRead<'a>, E: BinRead<'a>>(
    data: &'a [u8],
) -> Result<Result<I, E>, ReadError> {
    let mut r = Reader::new(data);
    QueryId::read(&mut r)?;
    let v = match r.u8()? {
        0 => Ok(I::read(&mut r)?),
        1 => Err(E::read(&mut r)?),
        tag => {
            return Err(ReadError::SumTag {
                ty: "Result",
                tag: u16::from(tag),
            });
        }
    };
    whole(&r, data.len(), v)
}

#[cfg(test)]
pub(crate) mod shape {
    use bin_prot::{BinShape, Shape};

    use super::{QueryId, RpcError};

    fn int() -> Shape {
        Shape::Base("int", Vec::new())
    }

    fn def(key: &'static str, args: Vec<Shape>, body: fn() -> Shape) -> Shape {
        Shape::Def { key, args, body }
    }

    pub(crate) fn result(a: Shape, e: Shape) -> Shape {
        def("Result.t", vec![a, e], || {
            Shape::Variant(vec![
                ("Ok", vec![Shape::Var(0)]),
                ("Error", vec![Shape::Var(1)]),
            ])
        })
    }

    pub(crate) fn rpc_result(a: Shape) -> Shape {
        result(a, RpcError::shape())
    }

    pub(crate) fn header() -> Shape {
        Shape::Base("list", vec![int()])
    }

    pub(crate) fn query_v1(a: Shape) -> Shape {
        def("Query_v1.needs_length", vec![a], || {
            Shape::Record(vec![
                ("tag", String::shape()),
                ("version", int()),
                ("id", QueryId::shape()),
                ("data", Shape::Var(0)),
            ])
        })
    }

    pub(crate) fn query(a: Shape) -> Shape {
        def("Query.needs_length", vec![a], || {
            Shape::Record(vec![
                ("tag", String::shape()),
                ("version", int()),
                ("id", QueryId::shape()),
                ("metadata", Option::<String>::shape()),
                ("data", Shape::Var(0)),
            ])
        })
    }

    pub(crate) fn response(a: Shape) -> Shape {
        def("Response.needs_length", vec![a], || {
            Shape::Record(vec![
                ("id", QueryId::shape()),
                ("data", rpc_result(Shape::Var(0))),
            ])
        })
    }

    pub(crate) fn message(a: Shape) -> Shape {
        def("Message.needs_length", vec![a], || {
            Shape::Variant(vec![
                ("Heartbeat", Vec::new()),
                ("Query_v1", vec![query_v1(Shape::Var(0))]),
                ("Response", vec![response(Shape::Var(0))]),
                ("Query", vec![query(Shape::Var(0))]),
            ])
        })
    }

    pub(crate) fn stream_query(a: Shape) -> Shape {
        Shape::PolyVariant(vec![("Query", Some(a)), ("Abort", None)])
    }

    pub(crate) fn stream_initial(i: Shape, e: Shape) -> Shape {
        def("Stream_initial_message.t", vec![i, e], || {
            Shape::Record(vec![
                ("unused_query_id", QueryId::shape()),
                ("initial", result(Shape::Var(0), Shape::Var(1))),
            ])
        })
    }

    pub(crate) fn stream_data(a: Shape) -> Shape {
        Shape::PolyVariant(vec![("Ok", Some(a)), ("Eof", None)])
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fmt::Write as _;

    use bin_prot::{BinShape, BinWrite, Shape, digest, from_slice, to_vec};

    use super::{
        ABORT, EOF, Initial, Message, OK, QUERY, Query, QueryId, QueryOut, ResponseOut, RpcError,
        Tagged, decode, header, negotiate, read_header, read_initial, shape, untag,
    };
    use crate::sexp::Sexp;

    fn golden(kind: &str) -> HashMap<&'static str, String> {
        include_str!("../tests/golden.txt")
            .lines()
            .filter_map(|l| {
                let mut w = l.split(' ');
                (w.next() == Some(kind)).then(|| (w.next().unwrap(), w.next().unwrap().to_owned()))
            })
            .collect()
    }

    fn hex(b: &[u8]) -> String {
        b.iter().fold(String::new(), |mut s, x| {
            write!(s, "{x:02x}").unwrap();
            s
        })
    }

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    fn query<P: BinWrite + ?Sized>(v1: bool, tag: &str, id: i64, data: &P) -> Vec<u8> {
        let version = if tag == "ping" { 3 } else { 1 };
        to_vec(&QueryOut {
            v1,
            tag,
            version,
            id: QueryId(id),
            data,
        })
    }

    fn response<P: BinWrite + ?Sized>(id: i64, data: Result<&P, &RpcError>) -> Vec<u8> {
        to_vec(&ResponseOut {
            id: QueryId(id),
            data,
        })
    }

    fn errors() -> Vec<(&'static str, RpcError)> {
        vec![
            (
                "error_bin_io_exn",
                RpcError::BinIoExn(Sexp::List(vec![
                    Sexp::atom("location"),
                    Sexp::List(vec![Sexp::atom("a b"), Sexp::atom("")]),
                ])),
            ),
            ("error_connection_closed", RpcError::ConnectionClosed),
            ("error_write_error", RpcError::WriteError(Sexp::atom("w"))),
            (
                "error_uncaught_exn",
                RpcError::UncaughtExn(Sexp::List(vec![Sexp::atom("x"), Sexp::List(Vec::new())])),
            ),
            (
                "error_unimplemented_rpc",
                RpcError::UnimplementedRpc {
                    name: "ping".to_owned(),
                    version: 3,
                },
            ),
            (
                "error_unknown_query_id",
                RpcError::UnknownQueryId(QueryId(9)),
            ),
        ]
    }

    #[test]
    fn encodes_like_async_rpc() {
        let g = golden("bytes");
        let mut ours = vec![
            ("header_v1", to_vec(&header(1)[..])),
            ("header_v2", to_vec(&header(2)[..])),
            ("heartbeat", vec![0]),
            ("query", query(false, "ping", 7, "hello")),
            ("query_v1", query(true, "ping", 7, "hello")),
            ("response_ok", response(7, Ok("hello"))),
            (
                "stream_query",
                query(false, "ticks", 8, &Tagged::Sized(QUERY, &5i64)),
            ),
            (
                "stream_abort",
                query(false, "ticks", 8, &Tagged::<()>::Bare(ABORT)),
            ),
            (
                "stream_initial_ok",
                response(8, Ok(&Initial::<(), str>(Ok(&())))),
            ),
            (
                "stream_initial_error",
                response(8, Ok(&Initial::<(), str>(Err("denied")))),
            ),
            (
                "state_initial",
                response(8, Ok(&Initial::<i64, str>(Ok(&100)))),
            ),
            ("stream_update", response(8, Ok(&Tagged::Sized(OK, &5i64)))),
            ("stream_eof", response(8, Ok(&Tagged::<()>::Bare(EOF)))),
        ];
        for (name, e) in errors() {
            ours.push((name, response::<()>(7, Err(&e))));
        }
        for (name, bytes) in ours {
            assert_eq!(hex(&bytes), g[name], "{name}");
        }
    }

    #[test]
    fn decodes_async_rpc() {
        let g = golden("bytes");
        let b = |name: &str| unhex(&g[name]);
        let hello = to_vec("hello");
        let q = |frame: &[u8]| match decode(frame).unwrap() {
            Message::Query(q) => (q.tag.to_owned(), q.version, q.id, q.data.to_vec()),
            m => panic!("{m:?}"),
        };
        let ping = ("ping".to_owned(), 3, QueryId(7), hello.clone());
        assert_eq!(q(&b("query")), ping);
        assert_eq!(q(&b("query_v1")), ping);
        assert_eq!(q(&b("query_metadata")), ping);
        assert_eq!(decode(&b("heartbeat")), Ok(Message::Heartbeat));
        assert_eq!(
            decode(&b("response_ok")),
            Ok(Message::Response {
                id: QueryId(7),
                data: Ok(&hello[..])
            })
        );
        for (name, e) in errors() {
            assert_eq!(
                decode(&b(name)),
                Ok(Message::Response {
                    id: QueryId(7),
                    data: Err(e)
                }),
                "{name}"
            );
        }
        let stream = b("stream_query");
        let Ok(Message::Query(Query { data, .. })) = decode(&stream) else {
            panic!()
        };
        assert_eq!(untag(data, QUERY, ABORT), Ok(Some(&[5][..])));
        let abort = b("stream_abort");
        let Ok(Message::Query(Query { data, .. })) = decode(&abort) else {
            panic!()
        };
        assert_eq!(untag(data, QUERY, ABORT), Ok(None));
        let payload = |name: &str| match decode(&b(name)).unwrap() {
            Message::Response { data: Ok(d), .. } => d.to_vec(),
            m => panic!("{m:?}"),
        };
        assert_eq!(
            read_initial::<(), String>(&payload("stream_initial_ok")),
            Ok(Ok(()))
        );
        assert_eq!(
            read_initial::<(), String>(&payload("stream_initial_error")),
            Ok(Err("denied".to_owned()))
        );
        assert_eq!(
            read_initial::<i64, String>(&payload("state_initial")),
            Ok(Ok(100))
        );
        assert_eq!(
            untag(&payload("stream_update"), OK, EOF),
            Ok(Some(&[5][..]))
        );
        assert_eq!(untag(&payload("stream_eof"), OK, EOF), Ok(None));
        assert_eq!(read_header(&b("header_v2")), Ok(header(2)));
    }

    #[test]
    fn rejects_bad_lengths() {
        let mut frame = query(false, "ping", 7, "hello");
        frame.push(0);
        assert!(decode(&frame).is_err());
        frame.truncate(frame.len() - 2);
        assert!(decode(&frame).is_err());
        let long: Vec<i64> = (0..101).collect();
        assert!(read_header(&to_vec(&long[..])).is_err());
    }

    #[test]
    fn negotiates_like_protocol_version_header() {
        assert_eq!(negotiate(&header(2), &header(2)), Ok(2));
        assert_eq!(negotiate(&header(2), &header(1)), Ok(1));
        assert_eq!(negotiate(&header(2), &[1, 2]), Ok(2));
        assert_eq!(
            negotiate(&header(2), &[super::MAGIC, 1, 2, 2_000_000]),
            Ok(2)
        );
        assert!(negotiate(&header(2), &[843_207_243, 1]).is_err());
        assert!(negotiate(&header(2), &[super::MAGIC, 5_521_995, 1]).is_err());
        assert!(negotiate(&header(2), &[super::MAGIC, 3]).is_err());
    }

    macro_rules! shapes {
        ($($name:ident => $e:expr,)*) => {
            vec![$({
                struct T;
                impl BinShape for T {
                    fn shape() -> Shape {
                        $e
                    }
                }
                (stringify!($name), digest::<T>().to_string())
            },)*]
        };
    }

    #[test]
    fn digests_match_protocol_ml() {
        let g = golden("digest");
        let ours = shapes! {
            query_id => QueryId::shape(),
            sexp => Sexp::shape(),
            rpc_error => RpcError::shape(),
            header => shape::header(),
            rpc_result => shape::rpc_result(<()>::shape()),
            query_v1 => shape::query_v1(<()>::shape()),
            query_v2 => shape::query(<()>::shape()),
            response => shape::response(<()>::shape()),
            message => shape::message(<()>::shape()),
            stream_query => shape::stream_query(<()>::shape()),
            stream_initial => shape::stream_initial(<()>::shape(), <()>::shape()),
            stream_data => shape::stream_data(<()>::shape()),
        };
        assert_eq!(ours.len(), g.len());
        for (name, d) in ours {
            assert_eq!(d, g[name], "{name}");
        }
    }

    #[test]
    fn rpc_error_roundtrips() {
        for (_, e) in errors() {
            assert_eq!(from_slice::<RpcError>(&to_vec(&e)), Ok(e));
        }
    }
}
