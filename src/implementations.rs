use std::cell::RefCell;
use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::rc::Rc;

use async_kernel::Ivar;

use crate::connection::{Connection, Flow, Reason};
use crate::protocol::{Query, QueryId, RpcError};

pub(crate) type Streams = Rc<RefCell<HashMap<QueryId, Ivar<()>>>>;

pub(crate) struct Ctx<'a> {
    pub(crate) conn: &'a Connection,
    pub(crate) id: QueryId,
    pub(crate) data: &'a [u8],
    pub(crate) streams: &'a Streams,
}

pub(crate) type Run<S> = Box<dyn Fn(&mut S, Ctx<'_>) -> Flow>;

pub struct Implementation<S> {
    name: &'static str,
    version: i64,
    run: Run<S>,
}

impl<S> Implementation<S> {
    pub(crate) fn new(name: &'static str, version: i64, run: Run<S>) -> Implementation<S> {
        Implementation { name, version, run }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn version(&self) -> i64 {
        self.version
    }
}

impl<S> fmt::Debug for Implementation<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Implementation")
            .field("name", &self.name)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unknown {
    Continue,
    Close,
}

type Decide<S> = Box<dyn Fn(&mut S, &str, i64) -> Unknown>;

pub enum OnUnknown<S> {
    Continue,
    Close,
    Call(Decide<S>),
}

impl<S> fmt::Debug for OnUnknown<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            OnUnknown::Continue => "Continue",
            OnUnknown::Close => "Close",
            OnUnknown::Call(_) => "Call",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Duplicate {
    pub name: &'static str,
    pub version: i64,
}

impl fmt::Display for Duplicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "rpc {} version {} implemented twice",
            self.name, self.version
        )
    }
}

impl Error for Duplicate {}

pub struct Implementations<S> {
    by_name: HashMap<&'static str, Vec<Implementation<S>>>,
    on_unknown: OnUnknown<S>,
}

impl<S> fmt::Debug for Implementations<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Implementations")
            .field("rpcs", &self.descriptions())
            .field("on_unknown", &self.on_unknown)
            .finish_non_exhaustive()
    }
}

impl Implementations<()> {
    pub(crate) fn client() -> Implementations<()> {
        Implementations {
            by_name: HashMap::new(),
            on_unknown: OnUnknown::Close,
        }
    }
}

impl<S> Implementations<S> {
    pub fn new(
        implementations: Vec<Implementation<S>>,
        on_unknown: OnUnknown<S>,
    ) -> Result<Implementations<S>, Duplicate> {
        let mut by_name: HashMap<&'static str, Vec<Implementation<S>>> = HashMap::new();
        for i in implementations {
            let versions = by_name.entry(i.name).or_default();
            if versions.iter().any(|v| v.version == i.version) {
                return Err(Duplicate {
                    name: i.name,
                    version: i.version,
                });
            }
            versions.push(i);
        }
        Ok(Implementations {
            by_name,
            on_unknown,
        })
    }

    pub fn descriptions(&self) -> Vec<(&'static str, i64)> {
        let mut d: Vec<(&'static str, i64)> = self
            .by_name
            .values()
            .flatten()
            .map(|i| (i.name, i.version))
            .collect();
        d.sort_unstable();
        d
    }

    fn find(&self, name: &str, version: i64) -> Option<&Implementation<S>> {
        self.by_name
            .get(name)?
            .iter()
            .find(|i| i.version == version)
    }
}

pub(crate) struct Instance<S> {
    implementations: Rc<Implementations<S>>,
    state: S,
    streams: Streams,
}

impl<S> Instance<S> {
    pub(crate) fn new(implementations: Rc<Implementations<S>>, state: S) -> Instance<S> {
        Instance {
            implementations,
            state,
            streams: Rc::default(),
        }
    }

    pub(crate) fn handle_query(&mut self, conn: &Connection, q: &Query<'_>) -> Flow {
        if let Some(i) = self.implementations.find(q.tag, q.version) {
            return (i.run)(
                &mut self.state,
                Ctx {
                    conn,
                    id: q.id,
                    data: q.data,
                    streams: &self.streams,
                },
            );
        }
        let e = RpcError::UnimplementedRpc {
            name: q.tag.to_owned(),
            version: q.version,
        };
        let _ = conn.respond::<()>(q.id, Err(&e));
        let close = Flow::Stop(Reason::UnknownRpc {
            name: q.tag.to_owned(),
            version: q.version,
        });
        match &self.implementations.on_unknown {
            OnUnknown::Continue => Flow::Continue,
            OnUnknown::Close => close,
            OnUnknown::Call(f) => match f(&mut self.state, q.tag, q.version) {
                Unknown::Continue => Flow::Continue,
                Unknown::Close => close,
            },
        }
    }

    pub(crate) fn stop(&mut self) {
        let streams = std::mem::take(&mut *self.streams.borrow_mut());
        for abort in streams.into_values() {
            let _ = abort.fill(());
        }
    }
}
