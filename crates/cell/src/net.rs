//! A connection of the loop: frames in, and bytes out in the pieces they are, over TLS or not.
use anyhow::Result;
use bytes::{Buf, Bytes, BytesMut};
use leader0_wire::proto::{Frame, Kind, MAX_FRAME_BYTES};
use mio::net::TcpStream;
use rustix::net::sockopt::{
    set_socket_keepalive, set_tcp_keepcnt, set_tcp_keepidle, set_tcp_keepintvl,
};
use rustls::{Connection, HandshakeKind};
use std::collections::VecDeque;
use std::io::{self, BufRead, IoSlice, Read, Write};
use std::time::Duration;

pub const HEAD: usize = 13;
/// A piece shorter than this is copied next to its neighbours.
const SMALL: usize = 4096;
/// Encrypted at once: the next when the socket has taken it.
const SEAL: usize = 256 << 10;

/// A frame of a length no frame has (its length word).
#[derive(Debug)]
pub struct Refused(pub usize);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "a frame of {} bytes", self.0)
    }
}

impl std::error::Error for Refused {}

/// How many bytes of `b` its first frame is, its length word too, or None until they are all
/// there. A frame shorter than its head, or longer than `most`, is refused before it is read.
/// A frame this large is not kept alive by what was read after it.
const UNPIN: usize = 64 << 10;

pub fn whole(b: &[u8], most: usize) -> Result<Option<usize>, Refused> {
    let Some(len) = crate::op::u32_at(b, 0).map(|n| n as usize) else {
        return Ok(None);
    };
    if !(HEAD - 4..=most).contains(&len) {
        return Err(Refused(len));
    }
    Ok((b.len() - 4 >= len).then(|| 4 + len))
}

#[derive(Debug)]
pub struct Wire {
    pub sock: TcpStream,
    pub tls: Option<Box<Connection>>,
    /// Its handshake had its signature.
    signed: bool,
    /// Bytes encrypted, and not all written.
    sealed: usize,
    pub input: BytesMut,
    out: VecDeque<Bytes>,
    small: BytesMut,
    /// Bytes not written yet.
    pub queued: usize,
    /// The socket has bytes, as far as is known.
    pub readable: bool,
    pub writable: bool,
    /// The other side is done, as far as is known.
    pub ended: bool,
}

impl Wire {
    pub fn new(sock: TcpStream, tls: Option<Box<Connection>>) -> Wire {
        let _ = sock.set_nodelay(true);
        // (a client may be silent for hours. One whose machine went has its connection for two
        // minutes, or while TCP sends again what it was being sent, a quarter of an hour. A shorter time for that
        // would close who is only slow to read, too)
        let _ = set_socket_keepalive(&sock, true)
            .and_then(|()| set_tcp_keepidle(&sock, Duration::from_secs(60)))
            .and_then(|()| set_tcp_keepintvl(&sock, Duration::from_secs(15)))
            .and_then(|()| set_tcp_keepcnt(&sock, 4));
        Wire {
            sock,
            tls,
            signed: false,
            sealed: 0,
            input: BytesMut::new(),
            out: VecDeque::new(),
            small: BytesMut::new(),
            queued: 0,
            readable: true,
            writable: true,
            ended: false,
        }
    }

    /// The poll says there is something to read, or (`end`) that the other side is done: said
    /// once, with the last bytes.
    pub fn came(&mut self, end: bool) {
        self.readable = true;
        self.ended |= end;
    }

    /// Reads what there is, up to about `most` bytes. False: the other side is done.
    pub fn fill(&mut self, scratch: &mut [u8], most: usize) -> io::Result<bool> {
        let mut read = 0;
        while self.readable && read < most {
            match self.sock.read(scratch) {
                Ok(0) => return Ok(false),
                Ok(n) => {
                    read += n;
                    // (short: the socket is empty, and says so when it is not)
                    self.readable = self.ended || n == scratch.len();
                    if !self.open(&scratch[..n])? {
                        return Ok(false);
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.readable = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }

    /// Takes `b` off the socket, decrypted. False: the other side says that it is done.
    fn open(&mut self, mut b: &[u8]) -> io::Result<bool> {
        let Some(t) = &mut self.tls else {
            self.input.extend_from_slice(b);
            return Ok(true);
        };
        while !b.is_empty() {
            t.read_tls(&mut b)?;
            if let Err(e) = t.process_new_packets() {
                let _ = t.write_tls(&mut self.sock); // (why, for the other side)
                return Err(io::Error::new(io::ErrorKind::InvalidData, e));
            }
            // (its first answer has it, but for one that asks for another hello)
            let again = Some(HandshakeKind::FullWithHelloRetryRequest);
            self.signed |= t.wants_write() && t.handshake_kind() != again;
            let mut r = t.reader();
            // (an error: there is no more yet)
            while let Ok(p) = r.fill_buf() {
                let n = p.len();
                if n == 0 {
                    return Ok(false);
                }
                self.input.extend_from_slice(p);
                r.consume(n);
            }
        }
        Ok(true)
    }

    /// Its handshake is not over.
    pub fn shaking(&self) -> bool {
        self.tls.as_ref().is_some_and(|t| t.is_handshaking())
    }

    /// What it reads next may cost a signature.
    pub fn signs(&self) -> bool {
        !self.signed && self.shaking()
    }

    /// It has something to write that nobody queued: a handshake's, or what waited for its end.
    pub fn owes(&self) -> bool {
        let t = self.tls.as_ref();
        t.is_some_and(|t| t.wants_write() || (self.queued > 0 && !t.is_handshaking()))
    }

    /// Says that no more comes.
    pub fn end(&mut self) {
        if let Some(t) = &mut self.tls {
            t.send_close_notify();
        }
        let _ = self.flush();
        let _ = self.sock.shutdown(std::net::Shutdown::Write);
    }

    /// Reads what is there and drops it: whether the other end closed.
    pub fn gone(&mut self, buf: &mut [u8]) -> bool {
        loop {
            match self.sock.read(buf) {
                Ok(0) => return true,
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return e.kind() != io::ErrorKind::WouldBlock,
            }
        }
    }

    /// The next whole frame read, of `most` bytes at most.
    pub fn frame(&mut self, most: usize) -> Result<Option<Frame>> {
        let Some(n) = whole(&self.input, most)? else {
            return Ok(None);
        };
        let mut f = self.input.split_to(n).freeze();
        if n > UNPIN {
            // (what is left would keep the frame's whole allocation, long after the frame is gone)
            self.input = BytesMut::from(&self.input[..]);
        }
        let kind = Kind::from_u8(f[4])?;
        let req_id = crate::op::u64_at(&f, 5).unwrap_or(0);
        f.advance(HEAD);
        Ok(Some(Frame::new(kind, req_id, f)))
    }

    /// Makes room for the whole of a frame of `n` bytes, once. Grown as it comes, its buffer doubles: it ends at
    /// up to twice the frame, and those it outgrew, as much again, are with the allocator for a while.
    pub fn room(&mut self, n: usize) {
        self.input.reserve(n.saturating_sub(self.input.len()));
    }

    pub fn text(&self) -> &[u8] {
        &self.input
    }

    /// Queues a frame whose body is `parts`.
    pub fn send(&mut self, kind: Kind, req_id: u64, parts: &[Bytes]) {
        let len = HEAD - 4 + parts.iter().map(Bytes::len).sum::<usize>();
        debug_assert!(len <= MAX_FRAME_BYTES || kind == Kind::Raft);
        self.small.extend_from_slice(&(len as u32).to_le_bytes());
        self.small.extend_from_slice(&[kind as u8]);
        self.small.extend_from_slice(&req_id.to_le_bytes());
        parts.iter().for_each(|p| self.put(p));
        self.queued += 4 + len;
    }

    fn put(&mut self, b: &Bytes) {
        if b.len() < SMALL {
            self.small.extend_from_slice(b);
            return;
        }
        if !self.small.is_empty() {
            self.out.push_back(self.small.split().freeze());
        }
        self.out.push_back(b.clone());
    }

    pub fn raw(&mut self, b: &[u8]) {
        self.small.extend_from_slice(b);
        self.queued += b.len();
    }

    /// Writes what the socket takes.
    pub fn flush(&mut self) -> io::Result<()> {
        if !self.small.is_empty() {
            self.out.push_back(self.small.split().freeze());
        }
        while self.writable {
            // (what is encrypted goes before more is)
            let sealed = self.tls.as_ref().is_some_and(|t| t.wants_write());
            if !sealed && (self.out.is_empty() || self.shaking()) {
                break;
            }
            let mut io: [IoSlice; 64] = [IoSlice::new(&[]); 64];
            let (mut n, mut room) = (0, SEAL);
            for (i, b) in io.iter_mut().zip(&self.out) {
                *i = IoSlice::new(&b[..b.len().min(room)]);
                (n, room) = (n + 1, room - i.len());
                if room == 0 {
                    break;
                }
            }
            let wrote = match &mut self.tls {
                Some(t) if sealed => t.write_tls(&mut self.sock).map(|_| 0),
                Some(t) => t.writer().write_vectored(&io[..n]),
                None => self.sock.write_vectored(&io[..n]),
            };
            match wrote {
                Ok(_) if sealed => {
                    if self.tls.as_ref().is_some_and(|t| !t.wants_write()) {
                        self.queued -= std::mem::take(&mut self.sealed);
                    }
                }
                Ok(n) => {
                    let mut n = Some(n).filter(|n| *n > 0).ok_or(io::ErrorKind::WriteZero)?;
                    match self.tls.is_some() {
                        true => self.sealed += n,
                        false => self.queued -= n,
                    }
                    while let Some(b) = self.out.front_mut() {
                        if b.len() > n {
                            b.advance(n);
                            break;
                        }
                        n -= b.len();
                        self.out.pop_front();
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => self.writable = false,
                // (a dial not answered yet)
                Err(e) if e.kind() == io::ErrorKind::NotConnected => self.writable = false,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod model {
    use super::*;

    /// Why: a frame shorter than its head, once taken, is read past its end.
    #[test]
    fn a_frame_shorter_than_its_head_is_refused() {
        let frame = |len: usize| [&(len as u32).to_le_bytes()[..], &[0; 64]].concat();
        for len in 0..HEAD - 4 {
            let no = whole(&frame(len), 64).unwrap_err();
            assert_eq!(no.to_string(), format!("a frame of {len} bytes"));
        }
        assert_eq!(whole(&frame(HEAD - 4), 64).unwrap(), Some(HEAD));
    }
    use mio::net::TcpListener;
    use proptest::prelude::*;

    /// Why: the last bytes and the end come as one event; an end not seen leaves a dead peer's
    /// link up till its silence is noticed.
    #[test]
    fn an_end_that_comes_with_the_last_bytes_is_seen() {
        let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut a = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
        a.write_all(b"last").unwrap();
        drop(a);
        let mut b = Wire::new(l.accept().unwrap().0, None);
        std::thread::sleep(std::time::Duration::from_millis(20));
        let mut scratch = [0; 64];
        b.came(true);
        let mut open = b.fill(&mut scratch, 1 << 20).unwrap();
        if b.readable {
            open = b.fill(&mut scratch, 1 << 20).unwrap();
        }
        assert_eq!((open, b.text()), (false, &b"last"[..]));
    }

    /// Why: the loop has one thread. A connection that is sent to as fast as it is read would have all of
    /// a turn, and the others none of it.
    #[test]
    fn as_much_is_read_of_a_connection_at_once_as_is_asked() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut far = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
        far.write_all(&[1; 1000]).unwrap();
        let near = l.accept().unwrap().0;
        while near.peek(&mut [0; 1000]).unwrap() < 1000 {}
        near.set_nonblocking(true).unwrap();
        let mut w = Wire::new(TcpStream::from_std(near), None);
        let mut scratch = [0; 10];
        for left in [50, 100, 150] {
            assert!(w.fill(&mut scratch, 50).unwrap());
            assert_eq!((w.text().len(), w.readable), (left, true));
        }
    }

    /// Why: what is read after a frame is a part of the buffer the frame is in: a node with a connection
    /// that sent one frame of 15 MiB and is quiet kept the 15 MiB, though no frame was held.
    #[test]
    fn what_is_left_after_a_large_frame_does_not_keep_its_room() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let _far = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let near = l.accept().unwrap().0;
        near.set_nonblocking(true).unwrap();
        let mut w = Wire::new(TcpStream::from_std(near), None);
        for (len, small) in [
            (200 << 10, true),
            (UNPIN - 4, false),
            (UNPIN - 3, true),
            (1000, false),
        ] {
            let mut b = BytesMut::with_capacity(1 << 20);
            b.extend_from_slice(&(len as u32).to_le_bytes());
            b.extend_from_slice(&[Kind::Control as u8]);
            b.extend_from_slice(&vec![0; len - 1]);
            b.extend_from_slice(&[7; 10]);
            w.input = b;
            let f = w.frame(1 << 20).unwrap().unwrap();
            assert_eq!(f.body.len(), len - (HEAD - 4));
            assert_eq!(w.text(), &[7; 10]);
            assert_eq!(w.input.capacity() < 64 << 10, small, "{len}");
        }
    }

    /// Both ends' TLS, or neither's.
    fn ends(tls: bool) -> [Option<Box<Connection>>; 2] {
        static OF: std::sync::OnceLock<(tempfile::TempDir, crate::tls::Tls)> =
            std::sync::OnceLock::new();
        let (_, t) = OF.get_or_init(crate::tls::model::pair);
        match tls {
            true => [t.dials("tls://127.0.0.1:1"), t.serves()].map(|t| Some(t.unwrap())),
            false => [None, None],
        }
    }

    /// Why: a turn signs for a few alone. Who sends its hello in two pieces would else be signed for past them.
    #[test]
    fn a_hello_in_pieces_is_signed_for_only_once_it_is_whole() {
        let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut a = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let [dials, serves] = ends(true);
        let mut b = Wire::new(l.accept().unwrap().0, serves);
        let mut hello = vec![];
        dials.unwrap().write_tls(&mut hello).unwrap();
        let (one, two) = hello.split_at(hello.len() / 2);
        for (part, signs) in [(one, true), (two, false)] {
            a.write_all(part).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(20));
            b.readable = true;
            assert!(b.fill(&mut [0; 9000], 1).unwrap());
            assert_eq!(b.signs(), signs);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        /// Why: a frame split or joined by the network anywhere is the frame that was sent, or a
        /// client's append would be another's bytes. Over TLS too, where what was queued before
        /// the handshake waits for it; and `queued` is what is not written, or a client that
        /// reads nothing would not be stopped.
        #[test]
        fn frames_arrive_whole_and_in_order_whatever_pieces_they_go_in(
            frames in prop::collection::vec(prop::collection::vec(0usize..60_000, 0..4), 1..12),
            large in prop::option::of(300_000usize..900_000),
            read in 1usize..9000, most in 1usize..20_000, tls: bool,
        ) {
            let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let a = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
            a.set_nonblocking(true).unwrap();
            let [dials, serves] = ends(tls);
            let mut a = Wire::new(TcpStream::from_std(a), dials);
            let mut b = Wire::new(l.accept().unwrap().0, serves);
            let (mut want, mut put) = (VecDeque::new(), 0);
            let large = large.map(|n| vec![n]);
            for (i, parts) in frames.iter().chain(&large).enumerate() {
                let parts: Vec<Bytes> = parts.iter().enumerate()
                    .map(|(j, &n)| vec![(i * 7 + j) as u8; n].into()).collect();
                a.send(Kind::Push, i as u64, &parts);
                want.push_back((i as u64, parts.concat()));
                put += HEAD + want.back().unwrap().1.len();
                prop_assert_eq!(a.queued, put);
            }
            let mut scratch = vec![0; read];
            while !want.is_empty() {
                let mut go = |x: &mut Wire, y: &mut Wire| {
                    x.writable = true;
                    x.flush().unwrap();
                    assert!(!x.writable || !x.owes());
                    y.readable = true;
                    assert!(y.fill(&mut scratch, most).unwrap());
                };
                go(&mut a, &mut b);
                go(&mut b, &mut a);
                while let Some(f) = b.frame(MAX_FRAME_BYTES).unwrap() {
                    let (id, body) = want.pop_front().unwrap();
                    prop_assert_eq!((f.kind, f.req_id, &f.body[..]), (Kind::Push, id, &body[..]));
                }
            }
            a.writable = true;
            a.flush().unwrap();
            prop_assert_eq!((a.queued, b.shaking()), (0, false));
            // and who says that no more comes is heard
            a.end();
            b.readable = true;
            while b.fill(&mut scratch, most).unwrap() {
                b.readable = true;
            }
        }

        /// Why: who is not of the cell may send a TLS port anything. It gets no frame through.
        #[test]
        fn any_bytes_to_a_tls_port_are_no_frame(
            b in prop::collection::vec(any::<u8>(), 1..400), hello: bool,
        ) {
            let l = TcpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let mut a = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
            let mut w = Wire::new(l.accept().unwrap().0, ends(true)[1].take());
            // (as a record of a handshake says it is)
            let head = [22, 3, 1, (b.len() >> 8) as u8, b.len() as u8];
            a.write_all(&[if hello { &head[..] } else { &[] }, &b].concat()).unwrap();
            drop(a);
            w.came(true);
            let _ = w.fill(&mut [0; 1000], 1 << 20);
            prop_assert!(w.text().is_empty() && w.frame(1000).unwrap().is_none());
        }
    }

    /// Why: a node that stops waits for a client to take its last answers and close; what the
    /// client sends meanwhile is no end.
    #[test]
    fn a_wire_is_gone_only_once_it_is_closed() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut far = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let near = l.accept().unwrap().0;
        near.set_nonblocking(true).unwrap();
        let mut w = Wire::new(TcpStream::from_std(near), None);
        let mut buf = [0; 4];
        assert!(!w.gone(&mut buf));
        far.write_all(&[1; 30]).unwrap();
        assert!(!w.gone(&mut buf));
        drop(far);
        while !w.gone(&mut buf) {}
    }
}

#[cfg(kani)]
mod proofs {
    /// The bytes are a socket's: finding a frame never panics, and one it finds is within what
    /// was read, has its head, and is no longer than asked.
    #[kani::proof]
    fn a_frame_is_within_what_was_read() {
        let b: [u8; 24] = kani::any();
        let (n, most): (usize, usize) = (kani::any(), kani::any());
        kani::assume(n <= b.len());
        match super::whole(&b[..n], most) {
            Ok(Some(k)) => {
                assert!((super::HEAD..=n).contains(&k) && k - 4 <= most);
                assert!(crate::op::u32_at(&b, 0) == Some((k - 4) as u32));
            }
            Ok(None) => assert!(n < 4 + crate::op::u32_at(&b, 0).unwrap_or(0) as usize),
            Err(_) => {
                let len = crate::op::u32_at(&b[..n], 0).unwrap() as usize;
                assert!(len < super::HEAD - 4 || len > most);
            }
        }
    }
}
