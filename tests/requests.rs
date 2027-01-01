//! Every listener binds to an ephemeral IPv4 loopback port.

use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::Duration;

use gear_fetch::{Client, Config, Method, Request, Retry, Rules};

const WAIT: Duration = Duration::from_secs(3);
const SHORT: Duration = Duration::from_millis(250);

fn client(rules: Rules) -> Client {
    Client::new(Config { rules, connect: WAIT, hf_token: Some("hf_secret".into()), ..Config::default() })
}

fn listener() -> (TcpListener, String) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    (l, url)
}

fn pending(l: &TcpListener) -> usize {
    l.set_nonblocking(true).unwrap();
    let mut count = 0;
    loop {
        match l.accept() {
            Ok(_) => count += 1,
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                // (on Linux the clones of the listener share the mode)
                l.set_nonblocking(false).unwrap();
                return count;
            }
            Err(e) => panic!("{e}"),
        }
    }
}

fn serve(l: &TcpListener, answer: impl FnOnce(TcpStream) + Send + 'static) -> thread::JoinHandle<(String, Vec<u8>)> {
    let l = l.try_clone().unwrap();
    thread::spawn(move || {
        let (s, _) = l.accept().unwrap();
        s.set_read_timeout(Some(WAIT)).unwrap();
        let mut reader = BufReader::new(s);
        let mut head = String::new();
        while reader.read_line(&mut head).unwrap() > 2 {}
        let head = head.to_ascii_lowercase();
        let len = head.lines().find_map(|line| line.strip_prefix("content-length: ")).unwrap_or("0").parse().unwrap();
        let mut body = vec![0; len];
        reader.read_exact(&mut body).unwrap();
        answer(reader.into_inner());
        (head, body)
    })
}

#[test]
fn open_follows_a_relative_redirect_and_keeps_the_range() {
    let (l, url) = listener();
    let first = serve(&l, |mut s| s.write_all(b"HTTP/1.1 302 Found\r\nLocation: ../file\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap());
    let c = client(Rules::default());
    let job = thread::spawn(move || c.get_range(&format!("{url}/dir/start"), 2, 4, Retry { tries: 1, stall: WAIT, ..Retry::default() }));
    assert!(first.join().unwrap().0.starts_with("get /dir/start "));
    let second = serve(&l, |mut s| s.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\n\r\nabc").unwrap());
    assert_eq!(job.join().unwrap().unwrap(), b"abc");
    let head = second.join().unwrap().0;
    assert!(head.starts_with("get /file ") && head.contains("range: bytes=2-4"));
}

#[test]
fn send_once_returns_a_redirect_even_when_open() {
    let (l, url) = listener();
    let server = serve(&l, |mut s| s.write_all(b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /other\r\nContent-Length: 0\r\n\r\n").unwrap());
    let reply = client(Rules::Open).send_once(&url, Request { headers: &[("Authorization", "Bearer private")], total: WAIT, ..Request::default() }).unwrap();
    assert_eq!(reply.status(), 307);
    assert_eq!(reply.header("location"), Some("/other"));
    assert!(server.join().unwrap().0.contains("authorization: bearer private"));
    assert_eq!(pending(&l), 0);
}

#[test]
fn send_reader_streams_a_fixed_length_post_once() {
    let (l, url) = listener();
    let (tx, rx) = mpsc::channel();
    let socket = l.try_clone().unwrap();
    let server = thread::spawn(move || {
        let mut r = BufReader::new(socket.accept().unwrap().0);
        r.get_mut().set_read_timeout(Some(WAIT)).unwrap();
        let mut head = String::new();
        while r.read_line(&mut head).unwrap() > 2 {}
        let head = head.to_ascii_lowercase();
        assert!(head.starts_with("post / ") && head.contains("x-extra: yes") && head.contains("content-type: application/octet-stream"));
        assert!(head.contains("content-length: 1048580\r\n") && !head.contains("transfer-encoding"));
        r.get_mut().write_all(b"HTTP/1.1 100 Continue\r\n\r\n").unwrap();
        let mut prefix = [0; 4];
        r.read_exact(&mut prefix).unwrap();
        assert_eq!(&prefix, b"head");
        tx.send(()).unwrap();
        let mut block = [0; 8192];
        for _ in 0..128 {
            r.read_exact(&mut block).unwrap();
            assert_eq!(block, [42; 8192]);
        }
        r.get_mut().write_all(b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /other\r\nContent-Length: 2\r\n\r\nok").unwrap();
    });
    // The rest of the reader doesn't exist until the server has seen the first four bytes.
    struct Rest(mpsc::Receiver<()>, bool);
    impl Read for Rest {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if !self.1 {
                self.0.recv_timeout(WAIT).unwrap();
                self.1 = true;
            }
            buf.fill(42);
            Ok(buf.len())
        }
    }
    let mut body = (&b"head"[..]).chain(Rest(rx, false).take(1 << 20));
    let req = Request { headers: &[("X-Extra", "yes")], total: WAIT, ..Default::default() };
    let reply = client(Rules::Open).send_reader(&url, "application/octet-stream", &mut body, 1048580, req).unwrap();
    assert_eq!(reply.status(), 307);
    assert_eq!(reply.into_bytes(2).unwrap(), b"ok");
    server.join().unwrap();
    assert_eq!(pending(&l), 0);
}

#[test]
fn send_reader_checks_both_ends_of_the_length() {
    let c = client(Rules::LocalOnly);
    for (size, why) in [(0, "longer"), (2, "longer"), (4, "shorter")] {
        let (l, url) = listener();
        // No reply, even on EOF. A length error must stop the request itself.
        let e = c.send_reader(&url, "text/plain", &mut &b"abc"[..], size, Request { total: WAIT, ..Default::default() }).unwrap_err();
        assert!(e.to_string().contains(why), "{e}");
        assert_eq!(pending(&l), usize::from(size != 0));
    }
    let (l, url) = listener();
    for name in ["CONTENT-LENGTH", "Transfer-Encoding"] {
        let req = Request { headers: &[(name, "1")], ..Default::default() };
        assert!(c.send_reader(&url, "text/plain", &mut &b"abc"[..], 3, req).is_err());
    }
    assert_eq!(pending(&l), 0);
    let server = serve(&l, |mut s| s.write_all(b"HTTP/1.1 503 Busy\r\nContent-Length: 0\r\n\r\n").unwrap());
    let reply = c.send_reader(&url, "text/plain", &mut std::io::empty(), 0, Request { total: WAIT, ..Default::default() }).unwrap();
    assert_eq!(reply.status(), 503);
    assert!(server.join().unwrap().0.contains("content-length: 0\r\n"));
    assert_eq!(pending(&l), 0);
}

#[test]
fn send_reader_works_without_a_continue_and_bounds_reply_reads() {
    for (stall, total) in [(SHORT, WAIT), (WAIT, SHORT)] {
        let (l, url) = listener();
        let (tx, rx) = mpsc::channel();
        let server = serve(&l, move |mut s| {
            s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\na").unwrap();
            rx.recv_timeout(WAIT).unwrap();
        });
        let req = Request { stall, total, ..Default::default() };
        let reply = client(Rules::Open).send_reader(&url, "text/plain", &mut &b"body"[..], 4, req).unwrap();
        let e = reply.into_bytes(2).unwrap_err();
        assert!(e.to_string().contains("timeout"), "{e}");
        tx.send(()).unwrap();
        assert_eq!(server.join().unwrap().1, b"body");
    }
}

#[test]
fn an_early_413_keeps_its_body() {
    let (l, url) = listener();
    let server = thread::spawn(move || {
        let mut r = BufReader::new(l.accept().unwrap().0);
        let mut head = String::new();
        while r.read_line(&mut head).unwrap() > 2 {}
        assert!(head.to_lowercase().contains("expect: 100-continue"));
        r.get_mut().write_all(b"HTTP/1.1 413 Too Large\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfull").unwrap();
    });
    let mut body = std::io::repeat(0).take(1 << 32);
    let reply = client(Rules::Open).send_reader(&url, "video/mp4", &mut body, 1 << 32, Request { total: WAIT, ..Default::default() }).unwrap();
    assert_eq!(reply.status(), 413);
    assert_eq!(reply.into_bytes(4).unwrap(), b"full");
    assert_eq!(body.limit(), 1 << 32);
    server.join().unwrap();
}

#[test]
fn error_answers_keep_their_headers_and_body_without_a_retry() {
    let c = client(Rules::LocalOnly);
    for (method, kind, expected) in [
        (Method::Get, "", &b""[..]),
        (Method::Json("{}"), "application/json", b"{}"),
        (Method::Form(&[("a", "x y")]), "application/x-www-form-urlencoded", b"a=x+y"),
        (Method::Bytes { content_type: "image/png", body: b"\0\xff" }, "image/png", b"\0\xff"),
    ] {
        let (l, url) = listener();
        let server = serve(&l, |mut s| s.write_all(b"HTTP/1.1 503 Busy\r\nX-Detail: a\r\nX-Detail: b\r\nContent-Length: 6\r\n\r\nfailed").unwrap());
        let reply = c.send_once(&url, Request { method, headers: &[("X-Extra", "yes")], total: WAIT, ..Request::default() }).unwrap();
        assert_eq!(reply.status(), 503);
        assert_eq!(reply.header("X-DETAIL"), Some("a"));
        assert_eq!(reply.headers().filter(|(k, _)| *k == "x-detail").count(), 2);
        assert_eq!(reply.into_bytes(6).unwrap(), b"failed");
        let (head, body) = server.join().unwrap();
        assert!(head.contains("x-extra: yes") && !head.contains("authorization"));
        if kind.is_empty() {
            assert!(head.starts_with("get "));
        } else {
            assert!(head.starts_with("post ") && head.contains(&format!("content-type: {kind}")));
        }
        assert_eq!(body, expected);
        assert_eq!(pending(&l), 0);
    }
}

#[test]
fn a_body_past_the_limit_is_an_error_even_without_a_length() {
    let (l, url) = listener();
    let server = serve(&l, |mut s| s.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n12345").unwrap());
    let reply = client(Rules::Open).send_once(&url, Request::default()).unwrap();
    assert!(reply.into_bytes(4).is_err());
    server.join().unwrap();
}

#[test]
fn the_limit_counts_decoded_bytes() {
    let (l, url) = listener();
    let server = serve(&l, |mut s| {
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(&[0; 8192]).unwrap();
        let bytes = gzip.finish().unwrap();
        assert!(bytes.len() < 1024);
        write!(s, "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n", bytes.len()).unwrap();
        s.write_all(&bytes).unwrap();
    });
    let reply = client(Rules::Open).send_once(&url, Request::default()).unwrap();
    assert!(reply.into_bytes(1024).is_err());
    server.join().unwrap();
}

#[test]
fn a_stream_can_be_read_before_the_server_finishes() {
    let (l, url) = listener();
    let (tx, rx) = mpsc::channel();
    let server = serve(&l, move |mut s| {
        s.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\none\r\n").unwrap();
        rx.recv_timeout(WAIT).unwrap();
        s.write_all(b"3\r\ntwo\r\n0\r\n\r\n").unwrap();
    });
    let mut body = client(Rules::Open).send_once(&url, Request { total: WAIT, ..Request::default() }).unwrap().into_reader();
    let mut first = [0; 3];
    body.read_exact(&mut first).unwrap();
    assert_eq!(&first, b"one");
    tx.send(()).unwrap();
    assert_eq!(std::io::read_to_string(body).unwrap(), "two");
    server.join().unwrap();
}

#[test]
fn both_stall_and_total_bound_body_reads() {
    for (stall, total) in [(SHORT, WAIT), (WAIT, SHORT)] {
        let (l, url) = listener();
        let (tx, rx) = mpsc::channel();
        let server = serve(&l, move |mut s| {
            s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\na").unwrap();
            rx.recv_timeout(WAIT).unwrap();
        });
        let mut body = client(Rules::Open).send_once(&url, Request { stall, total, ..Request::default() }).unwrap().into_reader();
        let mut buf = [0];
        body.read_exact(&mut buf).unwrap();
        assert_eq!(buf, [b'a']);
        let e = body.read(&mut buf).unwrap_err();
        assert!(e.to_string().contains("timeout"), "{e}");
        tx.send(()).unwrap();
        server.join().unwrap();
    }
}

#[test]
fn the_request_log_has_no_secrets() {
    struct Journal(Mutex<Vec<String>>);
    impl log::Log for Journal {
        fn enabled(&self, _: &log::Metadata) -> bool { true }
        fn log(&self, record: &log::Record) {
            if record.target().starts_with("gear_fetch") {
                self.0.lock().unwrap().push(format!("{} {}", record.level(), record.args()));
            }
        }
        fn flush(&self) {}
    }
    static LOG: Journal = Journal(Mutex::new(Vec::new()));
    log::set_logger(&LOG).unwrap();
    log::set_max_level(log::LevelFilter::Debug);
    let (l, url) = listener();
    let server = serve(&l, |mut s| s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n").unwrap());
    let target = url.replace("http://", "http://user:password@");
    let req = Request { method: Method::Json("private body"), headers: &[("X-Key", "hidden")], ..Request::default() };
    client(Rules::Open).send_once(&format!("{target}/v1/models?token=hf_secret@elsewhere#fragment"), req).unwrap();
    server.join().unwrap();
    let log = LOG.0.lock().unwrap();
    assert!(log.iter().all(|line| !["password", "hf_secret", "private body", "hidden", "fragment", "Bearer"].iter().any(|secret| line.contains(secret))));
    let port = format!(":{}/", l.local_addr().unwrap().port());
    let lines: Vec<_> = log.iter().filter(|s| s.contains(&port)).collect();
    assert_eq!(lines, [&format!("DEBUG POST {url}/v1/models")]);
}
