use std::fmt::{self, Write as _};

use bin_prot::{BinRead, BinShape, BinWrite, Full, ReadError, Reader, Shape, Writer};

const MAX_DEPTH: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Sexp {
    Atom(String),
    List(Vec<Sexp>),
}

impl Sexp {
    pub fn atom(s: impl Into<String>) -> Sexp {
        Sexp::Atom(s.into())
    }

    pub fn field(name: &str, value: Sexp) -> Sexp {
        Sexp::List(vec![Sexp::atom(name), value])
    }

    fn read_at(r: &mut Reader<'_>, depth: usize) -> Result<Sexp, ReadError> {
        match r.u8()? {
            0 => Ok(Sexp::Atom(String::read(r)?)),
            1 => {
                if depth == MAX_DEPTH {
                    return Err(ReadError::Depth {
                        ty: "Sexp",
                        max: MAX_DEPTH,
                    });
                }
                let n = usize::read(r)?;
                let mut l = Vec::with_capacity(n.min(r.remaining()));
                for _ in 0..n {
                    l.push(Sexp::read_at(r, depth + 1)?);
                }
                Ok(Sexp::List(l))
            }
            tag => Err(ReadError::SumTag {
                ty: "Sexp",
                tag: u16::from(tag),
            }),
        }
    }
}

impl BinWrite for Sexp {
    fn size(&self) -> usize {
        1 + match self {
            Sexp::Atom(s) => s.size(),
            Sexp::List(l) => l.size(),
        }
    }

    fn write(&self, w: &mut Writer<'_>) -> Result<(), Full> {
        match self {
            Sexp::Atom(s) => {
                w.u8(0)?;
                s.write(w)
            }
            Sexp::List(l) => {
                w.u8(1)?;
                l.write(w)
            }
        }
    }
}

impl BinRead<'_> for Sexp {
    fn read(r: &mut Reader<'_>) -> Result<Sexp, ReadError> {
        Sexp::read_at(r, 0)
    }
}

impl BinShape for Sexp {
    fn shape() -> Shape {
        Shape::Def {
            key: "Sexplib0.Sexp.t",
            args: Vec::new(),
            body: || {
                Shape::Variant(vec![
                    ("Atom", vec![String::shape()]),
                    ("List", vec![Shape::Base("list", vec![Sexp::shape()])]),
                ])
            },
        }
    }
}

fn plain(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'(' | b')' | b'"' | b';' | b'\\'))
}

impl fmt::Display for Sexp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Sexp::Atom(s) if plain(s) => f.write_str(s),
            Sexp::Atom(s) => {
                f.write_char('"')?;
                for c in s.chars() {
                    match c {
                        '"' => f.write_str("\\\"")?,
                        '\\' => f.write_str("\\\\")?,
                        '\n' => f.write_str("\\n")?,
                        '\t' => f.write_str("\\t")?,
                        '\r' => f.write_str("\\r")?,
                        c if c.is_ascii_control() => write!(f, "\\{:03}", u32::from(c))?,
                        c => f.write_char(c)?,
                    }
                }
                f.write_char('"')
            }
            Sexp::List(l) => {
                f.write_char('(')?;
                for (i, x) in l.iter().enumerate() {
                    if i > 0 {
                        f.write_char(' ')?;
                    }
                    write!(f, "{x}")?;
                }
                f.write_char(')')
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_DEPTH, Sexp};
    use bin_prot::{ReadError, from_slice, to_vec};

    #[test]
    fn prints_like_sexplib() {
        let s = Sexp::List(vec![
            Sexp::field("location", Sexp::atom("server-side rpc")),
            Sexp::atom(""),
            Sexp::atom("a\"b\n"),
            Sexp::List(Vec::new()),
        ]);
        assert_eq!(
            s.to_string(),
            r#"((location "server-side rpc") "" "a\"b\n" ())"#
        );
    }

    #[test]
    fn nesting_is_bounded() {
        let mut deep = Vec::new();
        for _ in 0..=MAX_DEPTH {
            deep.extend_from_slice(&[1, 1]);
        }
        deep.extend_from_slice(&[0, 0]);
        assert_eq!(
            from_slice::<Sexp>(&deep),
            Err(ReadError::Depth {
                ty: "Sexp",
                max: MAX_DEPTH
            })
        );
        let mut ok = Sexp::atom("x");
        for _ in 0..MAX_DEPTH {
            ok = Sexp::List(vec![ok]);
        }
        assert_eq!(from_slice::<Sexp>(&to_vec(&ok)), Ok(ok));
    }
}
