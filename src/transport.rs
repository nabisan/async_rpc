use std::fmt;
use std::io;

use async_kernel::{PipeReader, PipeWriter, pipe};
use bin_prot::BinWrite;

const HEADER: usize = 8;

pub enum Transport {
    Tcp(async_unix::Reader, async_unix::Writer),
    Pipe(PipeReader<Vec<u8>>, PipeWriter<Vec<u8>>),
}

impl fmt::Debug for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Transport::Tcp(_, w) => f.debug_tuple("Tcp").field(w).finish(),
            Transport::Pipe(..) => f.write_str("Pipe"),
        }
    }
}

pub fn pipe_pair(budget: usize) -> (Transport, Transport) {
    let (aw, br) = pipe(budget);
    let (bw, ar) = pipe(budget);
    (Transport::Pipe(ar, aw), Transport::Pipe(br, bw))
}

impl Transport {
    pub(crate) fn split(self) -> (FrameReader, FrameWriter) {
        match self {
            Transport::Tcp(r, w) => (FrameReader::Tcp(r, 0), FrameWriter::Tcp(w)),
            Transport::Pipe(r, w) => (FrameReader::Pipe(r, Vec::new()), FrameWriter::Pipe(w)),
        }
    }
}

fn frame_len(data: &[u8]) -> io::Result<Option<usize>> {
    let Some(h) = data.first_chunk::<HEADER>() else {
        return Ok(None);
    };
    usize::try_from(u64::from_le_bytes(*h))
        .ok()
        .and_then(|n| n.checked_add(HEADER))
        .map(Some)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "frame length overflows"))
}

pub(crate) enum FrameReader {
    Tcp(async_unix::Reader, usize),
    Pipe(PipeReader<Vec<u8>>, Vec<u8>),
}

impl FrameReader {
    pub(crate) async fn next(&mut self) -> io::Result<Option<&[u8]>> {
        match self {
            FrameReader::Tcp(r, pending) => {
                r.consume(std::mem::take(pending));
                let total = loop {
                    if let Some(total) = frame_len(r.data())?
                        && r.data().len() >= total
                    {
                        break total;
                    }
                    if r.fill().await? == 0 {
                        return match r.data().len() {
                            0 => Ok(None),
                            _ => Err(io::ErrorKind::UnexpectedEof.into()),
                        };
                    }
                };
                *pending = total;
                Ok(Some(&r.data()[HEADER..total]))
            }
            FrameReader::Pipe(r, cur) => match r.read().await {
                Some(frame) => {
                    *cur = frame;
                    Ok(Some(cur))
                }
                None => Ok(None),
            },
        }
    }
}

#[derive(Clone)]
pub(crate) enum FrameWriter {
    Tcp(async_unix::Writer),
    Pipe(PipeWriter<Vec<u8>>),
}

impl FrameWriter {
    pub(crate) fn write<T: BinWrite + ?Sized>(&self, v: &T) -> Result<(), String> {
        let len = v.size();
        match self {
            FrameWriter::Tcp(w) => w
                .write_with(HEADER + len, |b| {
                    b[..HEADER].copy_from_slice(&(len as u64).to_le_bytes());
                    v.write(&mut bin_prot::Writer::new(&mut b[HEADER..]))
                        .expect("size() is exact");
                })
                .map_err(|e| e.to_string()),
            FrameWriter::Pipe(w) => w
                .write(bin_prot::to_vec(v))
                .map_err(|_| "pipe closed".to_owned()),
        }
    }

    pub(crate) async fn pushback(&self) {
        match self {
            FrameWriter::Tcp(w) => drop(w.pushback().await),
            FrameWriter::Pipe(w) => w.pushback().await,
        }
    }

    pub(crate) async fn close(&self) {
        match self {
            FrameWriter::Tcp(w) => drop(w.close().await),
            FrameWriter::Pipe(w) => w.close(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;
    use std::thread;
    use std::time::Duration;

    use async_unix::socket2::{Domain, Socket, Type};
    use async_unix::{Config, Runtime, stream};

    use super::{FrameReader, HEADER};

    #[test]
    fn frames_arrive_one_byte_at_a_time() {
        let frames: Vec<Vec<u8>> = [0, 1, 7, 8, 300]
            .iter()
            .map(|&n| (0..=u8::MAX).cycle().take(n).collect())
            .collect();
        let (a, b) = Socket::pair(Domain::UNIX, Type::STREAM, None).unwrap();
        let mut wire = Vec::new();
        for f in &frames {
            wire.extend_from_slice(&(f.len() as u64).to_le_bytes());
            wire.extend_from_slice(f);
        }
        let peer = thread::spawn(move || {
            let mut s = UnixStream::from(OwnedFd::from(b));
            for byte in wire {
                s.write_all(&[byte]).unwrap();
                thread::sleep(Duration::from_micros(200));
            }
        });
        let config = Config {
            read_buf: HEADER,
            ..Config::default()
        };
        let mut rt = Runtime::new(&config).unwrap();
        let h = rt.handle();
        let got = rt
            .block_on(async move {
                let (r, _w) = stream(&h, a).unwrap();
                let mut reader = FrameReader::Tcp(r, 0);
                let mut got = Vec::new();
                while let Some(f) = reader.next().await.unwrap() {
                    got.push(f.to_vec());
                }
                got
            })
            .unwrap();
        peer.join().unwrap();
        assert_eq!(got, frames);
    }
}
