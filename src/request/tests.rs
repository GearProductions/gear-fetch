//! Even the names outside the rules lead to the test listener, without DNS.
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::net::TcpListener;
use std::thread;

use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::{Buffers, ConnectionDetails, Connector, ConnectProxyConnector, DefaultConnector, NextTimeout, TcpConnector, Transport};

use super::*;
use crate::{Config, Download, Retry, part_path};

const WAIT: Duration = Duration::from_secs(3);
const SHORT: Duration = Duration::from_millis(250);

#[derive(Debug)]
struct Local;

impl Resolver for Local {
    fn resolve(&self, uri: &Uri, _: &ureq::config::Config, _: NextTimeout) -> Result<ResolvedSocketAddrs, ureq::Error> {
        let mut addrs = self.empty();
        addrs.push(([127, 0, 0, 1], uri.port_u16().unwrap()).into());
        Ok(addrs)
    }
}

fn client(rules: Rules, proxy: Option<Proxy>) -> Client {
    let mut c = Client::with_proxy(Config { rules, connect: WAIT, hf_token: None, ..Config::default() }, proxy);
    c.outward = ureq::Agent::with_parts(c.outward.config().clone(), DefaultConnector::default(), Local);
    c
}

fn closed(allow: &[&str]) -> Rules {
    Rules::Closed { allow: allow.iter().map(|s| s.to_string()).collect() }
}

fn listener() -> (TcpListener, String) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    (l, url)
}

fn outside(l: &TcpListener) -> String {
    format!("http://outside.example:{}", l.local_addr().unwrap().port())
}

fn pending(l: &TcpListener) -> usize {
    l.set_nonblocking(true).unwrap();
    let mut count = 0;
    loop {
        match l.accept() {
            Ok(_) => count += 1,
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(e) => panic!("{e}"),
        }
    }
    l.set_nonblocking(false).unwrap();
    count
}

fn serve(l: &TcpListener, reply: String) -> thread::JoinHandle<String> {
    let l = l.try_clone().unwrap();
    thread::spawn(move || {
        let (s, _) = l.accept().unwrap();
        s.set_read_timeout(Some(WAIT)).unwrap();
        let mut r = BufReader::new(s);
        let mut head = String::new();
        while r.read_line(&mut head).unwrap() > 2 {}
        if head.starts_with("CONNECT ") {
            r.get_mut().write_all(b"HTTP/1.1 200 Connection established\r\n\r\n").unwrap();
            head.clear();
            while r.read_line(&mut head).unwrap() > 2 {}
        }
        r.get_mut().write_all(reply.as_bytes()).unwrap();
        head
    })
}

fn redirect_to(location: &str) -> String {
    format!("HTTP/1.1 302 Found\r\nLocation: {location}/private\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
}

fn refused<T: std::fmt::Debug>(r: Result<T>, name: &str) {
    let e = r.unwrap_err();
    assert!(matches!(&e, Error::Refused { host, proxy: false } if host == name), "{e}");
    assert!(e.to_string().contains(name));
}

#[test]
fn refusal_precedes_every_kind_of_request() {
    let (l, _) = listener();
    let url = outside(&l);
    let c = client(closed(&["allowed.example"]), None);
    let retry = Retry { tries: 3, first_wait: Duration::ZERO, stall: SHORT };
    let name = "outside.example";
    refused(c.get(&url, retry), name);
    refused(c.get_or_missing(&url, retry), name);
    refused(c.get_range(&url, 0, 10, retry), name);
    refused(c.length_or_missing(&url, retry), name);
    refused(c.post_form(&url, &[("k", "v")], retry), name);
    refused(c.post_json(&url, "{}", retry), name);
    let mut body = &b"private"[..];
    refused(c.send_reader(&url, "text/plain", &mut body, 7, Request::default()), name);
    assert_eq!(body, b"private");
    let trick = url.replace("http://", "http://allowed.example@");
    for method in [Method::Get, Method::Bytes { content_type: "image/png", body: b"private" }] {
        refused(c.send_once(&trick, Request { method, total: SHORT, ..Request::default() }), name);
    }
    let dest = std::env::temp_dir().join(format!("gear-fetch-refused-{}", std::process::id()));
    let part = part_path(&dest);
    std::fs::write(&part, b"part").unwrap();
    refused(c.download(&url, &dest, Download { retry, ..Download::default() }), name);
    refused(c.download(&url, &dest, Download { retry, size: Some(2), ..Download::default() }), name);
    let file = hf::File { repo: "org/m", revision: &"a".repeat(40), path: "f", sha256: &"b".repeat(64), size: 10 };
    refused(c.download_hf(&file, &dest, Download { retry, ..Download::default() }), hf::HOST);
    assert_eq!(std::fs::read(&part).unwrap(), b"part");
    std::fs::remove_file(part).unwrap();
    assert_eq!(pending(&l), 0);
    // Prove the refused address really would reach this socket.
    let open = client(Rules::Open, None);
    let server = serve(&l, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".into());
    open.send_once(&url, Request { total: WAIT, ..Request::default() }).unwrap();
    assert!(server.join().unwrap().starts_with("GET / "));
}

#[test]
fn neither_closed_nor_local_only_follows_a_redirect_off_the_machine() {
    let (target, _) = listener();
    for rules in [closed(&[]), Rules::LocalOnly] {
        let c = client(rules, None);
        let (from, url) = listener();
        let location = outside(&target);
        let server = serve(&from, redirect_to(&location));
        let r = c.get(&url, Retry { stall: SHORT, first_wait: Duration::ZERO, ..Retry::default() });
        assert!(matches!(r, Err(Error::Status { status: 302, tries: None, .. })), "{r:?}");
        assert!(server.join().unwrap().starts_with("GET / "));
        assert_eq!(pending(&from), 0);
        assert_eq!(pending(&target), 0);
        refused(c.send_once("http://other.example/", Request::default()), "other.example");
    }
}

#[test]
fn only_the_host_matters() {
    let rules = closed(&["HTTPS://User:pw@A.Example:8443/path", "b.EXAMPLE", "c.example:123", "", "http://"]);
    for url in ["http://a.example:8080/", "https://B.example/", "https://c.example/"] {
        rules.check(&url.parse().unwrap(), false).unwrap();
    }
    for url in ["http://a.example.elsewhere/", "http://a.example@elsewhere/", "http://elsewhere/a.example", "http://elsewhere/?a.example"] {
        assert!(rules.check(&url.parse().unwrap(), false).is_err(), "{url}");
    }
    for rules in [closed(&[]), Rules::LocalOnly] {
        let c = client(rules, None);
        for url in ["http://127.0.0.1:8080/", "http://LOCALHOST/", "http://[::1]:80/"] {
            assert!(std::ptr::eq(c.route(&url.parse().unwrap()).unwrap(), &c.direct));
        }
        for url in ["http://127.0.0.2/", "http://localhost.example/", "http://", "", "/path", "http://exa mple/"] {
            assert!(matches!(c.send_once(url, Request::default()), Err(Error::Refused { .. })), "{url}");
        }
    }
}

#[test]
fn neither_a_refused_destination_nor_a_refused_proxy_gets_a_connection() {
    let (p, url) = listener();
    let c = client(closed(&["allowed.example"]), Some(Proxy::new(&url).unwrap()));
    for name in ["other.example", "allowed.example.elsewhere"] {
        refused(c.send_once(&format!("http://{name}/"), Request::default()), name);
    }
    let proxy = Proxy::new(&outside(&p)).unwrap();
    let c = client(closed(&["allowed.example"]), Some(proxy));
    let err = c.send_once("http://allowed.example/", Request::default()).unwrap_err();
    assert!(matches!(&err, Error::Refused { host, proxy: true } if host == "outside.example"));
    assert!(err.to_string().contains("proxy"));
    assert_eq!(pending(&p), 0);
}

#[test]
fn the_windows_proxy_is_a_fallback_that_can_be_turned_off() {
    assert!(Config::default().system_proxy);
    let windows = || Some(Proxy::new("http://windows.example:3128").unwrap());
    for value in [None, Some(""), Some("not a proxy")] {
        let env = |_: &str| value.map(String::from);
        assert!(choose_proxy(false, env, windows).is_none());
        assert_eq!(choose_proxy(true, env, windows).unwrap().host(), "windows.example");
    }
    let env = |key: &str| (key == "HTTP_PROXY").then(|| "http://env.example:3128".into());
    assert_eq!(choose_proxy(false, env, windows).unwrap().host(), "env.example");
}

#[test]
fn a_proxy_is_checked_only_when_used() {
    let p = Proxy::builder(ureq::ProxyProtocol::Http).host("proxy.example").no_proxy("direct.example").build().unwrap();
    let c = client(closed(&["direct.example", "via.example"]), Some(p.clone()));
    assert!(c.route(&"https://direct.example/".parse().unwrap()).is_ok());
    let via = "https://via.example/".parse().unwrap();
    assert!(matches!(c.route(&via), Err(Error::Refused { proxy: true, .. })));
    assert!(client(closed(&["via.example", "proxy.example"]), Some(p)).route(&via).is_ok());
}

#[test]
fn an_allowed_origin_cannot_redirect_a_closed_download_elsewhere() {
    let (from, _) = listener();
    let (to, _) = listener();
    let c = client(closed(&["allowed.example"]), None);
    let server = serve(&from, redirect_to(&outside(&to)));
    let url = format!("http://allowed.example:{}/file", from.local_addr().unwrap().port());
    let r = c.get(&url, Retry { stall: SHORT, first_wait: Duration::ZERO, ..Retry::default() });
    assert!(matches!(r, Err(Error::Status { status: 302, tries: None, .. })), "{r:?}");
    assert!(server.join().unwrap().starts_with("GET /file "));
    assert_eq!(pending(&from), 0);
    assert_eq!(pending(&to), 0);
}

#[test]
fn a_redirect_through_a_proxy_cannot_bypass_the_rules() {
    let (p, url) = listener();
    let (target, _) = listener();
    let c = client(closed(&["allowed.example"]), Some(Proxy::new(&url).unwrap()));
    let server = serve(&p, redirect_to(&outside(&target)));
    let reply = c.send_once("http://allowed.example/", Request { total: WAIT, ..Request::default() }).unwrap();
    assert_eq!(reply.status(), 302);
    assert!(server.join().unwrap().starts_with("GET / "));
    assert_eq!(pending(&p), 0);
    assert_eq!(pending(&target), 0);
}

#[test]
fn a_redirect_back_to_this_machine_goes_direct() {
    let (p, proxy_url) = listener();
    let (target, url) = listener();
    let c = client(Rules::Open, Some(Proxy::new(&proxy_url).unwrap()));
    let proxy = serve(&p, redirect_to(&url));
    let server = serve(&target, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".into());
    assert_eq!(c.get("http://allowed.example/", Retry { tries: 1, stall: WAIT, ..Retry::default() }).unwrap(), b"ok");
    assert!(proxy.join().unwrap().starts_with("GET / "));
    assert!(server.join().unwrap().starts_with("GET /private "));
    assert_eq!(pending(&p), 0);
}

#[test]
fn cancel_while_the_proxy_is_connecting() {
    use std::sync::atomic::Ordering;
    use std::time::Instant;

    let (p, url) = listener();
    let c = client(Rules::Open, Some(Proxy::new(&url).unwrap()));
    let flag = AtomicBool::new(false);
    let path = std::env::temp_dir().join(format!("gear-fetch-connect-{}", std::process::id()));
    std::fs::write(part_path(&path), b"keep").unwrap();
    thread::scope(|scope| {
        let job = scope.spawn(|| {
            let retry = Retry { stall: WAIT, ..Retry::default() };
            c.download("https://outside.example/model", &path, Download { retry, cancel: Some(&flag), ..Default::default() })
        });
        let mut r = BufReader::new(p.accept().unwrap().0);
        r.get_mut().set_read_timeout(Some(WAIT)).unwrap();
        let mut head = String::new();
        while r.read_line(&mut head).unwrap() > 2 {}
        assert!(head.starts_with("CONNECT outside.example:443 "));
        let start = Instant::now();
        flag.store(true, Ordering::Relaxed);
        assert!(matches!(job.join().unwrap(), Err(Error::Cancelled)));
        assert!(start.elapsed() < Duration::from_millis(200), "{:?}", start.elapsed());
        assert_eq!(std::fs::read(part_path(&path)).unwrap(), b"keep");
        std::fs::remove_file(part_path(&path)).unwrap();
        // Keep the proxy open. The client must release the connection on its own.
        match r.read(&mut [0]) {
            Ok(0) => {}
            Err(e) if e.kind() == ErrorKind::ConnectionReset => {}
            other => panic!("proxy connection still open: {other:?}"),
        }
        assert!(start.elapsed() < WAIT);
    });
}

// Inspect the origin request immediately before encryption. Only the test's loopback
// proxy is reachable, and CONNECT still goes through ureq's real proxy connector.
#[derive(Debug)]
struct TestTls;

#[derive(Debug)]
struct Tunnel<T>(T);

impl<T: Transport> Connector<T> for TestTls {
    type Out = Tunnel<T>;
    fn connect(&self, _: &ConnectionDetails, transport: Option<T>) -> Result<Option<Self::Out>, ureq::Error> {
        Ok(transport.map(Tunnel))
    }
}

impl<T: Transport> Transport for Tunnel<T> {
    fn buffers(&mut self) -> &mut dyn Buffers { self.0.buffers() }
    fn transmit_output(&mut self, n: usize, timeout: NextTimeout) -> Result<(), ureq::Error> { self.0.transmit_output(n, timeout) }
    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> { self.0.await_input(timeout) }
    fn is_open(&mut self) -> bool { self.0.is_open() }
    fn is_tls(&self) -> bool { true }
}

#[test]
fn token_only_to_hugging_face_over_https_never_on_connect_or_to_a_redirects_other_host() {
    struct Journal(std::sync::Mutex<Vec<String>>);
    impl log::Log for Journal {
        fn enabled(&self, _: &log::Metadata) -> bool { true }
        fn log(&self, record: &log::Record) {
            self.0.lock().unwrap().push(record.args().to_string());
        }
        fn flush(&self) {}
    }
    static LOG: Journal = Journal(std::sync::Mutex::new(Vec::new()));
    log::set_logger(&LOG).unwrap();
    log::set_max_level(log::LevelFilter::Trace);

    let (p, url) = listener();
    let mut c = client(Rules::Open, Some(Proxy::new(&url).unwrap()));
    c.hf_token = Some("hf_test_only".into());
    let connector = ().chain(ConnectProxyConnector::default()).chain(TcpConnector::default()).chain(TestTls);
    c.outward = ureq::Agent::with_parts(c.outward.config().clone(), connector, Local);
    let req = Request { total: SHORT, ..Default::default() };
    let e = c.send_once("https://huggingface.co/model", req).unwrap_err();
    assert!(e.to_string().contains("ureq_proto"));
    let req = Request { total: SHORT, ..Default::default() };
    let e = c.send_reader("https://huggingface.co/upload", "text/plain", &mut io::empty(), 0, req).unwrap_err();
    assert!(e.to_string().contains("ureq_proto"));
    assert_eq!(pending(&p), 0);
    log::set_max_level(log::LevelFilter::Debug);
    let server = thread::spawn(move || {
        let mut requests = Vec::new();
        for location in [Some("/next"), Some("https://cdn.example"), None, None, None, None] {
            let mut r = BufReader::new(p.accept().unwrap().0);
            r.get_mut().set_read_timeout(Some(WAIT)).unwrap();
            let mut connect = String::new();
            while r.read_line(&mut connect).unwrap() > 2 {}
            assert!(connect.starts_with("CONNECT "));
            assert!(!connect.contains("hf_test_only") && !connect.to_lowercase().contains("authorization"));
            r.get_mut().write_all(b"HTTP/1.1 200 Connection established\r\n\r\n").unwrap();
            let mut origin = String::new();
            while r.read_line(&mut origin).unwrap() > 2 {}
            requests.push(origin.to_lowercase());
            let reply = location.map(redirect_to).unwrap_or_else(|| "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into());
            r.get_mut().write_all(reply.as_bytes()).unwrap();
        }
        requests
    });
    let retry = Retry { tries: 1, stall: WAIT, ..Retry::default() };
    c.get("https://huggingface.co/model", retry).unwrap();
    c.get("http://huggingface.co/model", retry).unwrap();
    c.get("https://huggingface.co.example/model", retry).unwrap();
    c.send_reader("https://huggingface.co/upload", "text/plain", &mut io::empty(), 0, Request { total: WAIT, ..Default::default() }).unwrap();
    let requests = server.join().unwrap();
    assert!(requests[0].starts_with("get /model ") && requests[0].contains("authorization: bearer hf_test_only"));
    assert!(requests[1].starts_with("get /next/private ") && requests[1].contains("host: huggingface.co") && requests[1].contains("authorization: bearer hf_test_only"));
    assert!(requests[2].contains("host: cdn.example"));
    for head in &requests[2..5] {
        assert!(!head.contains("authorization") && !head.contains("hf_test_only"));
    }
    assert!(requests[5].starts_with("post /upload ") && requests[5].contains("authorization: bearer hf_test_only"));
    let lines = LOG.0.lock().unwrap().clone();
    assert!(lines.iter().any(|s| s == "POST https://huggingface.co/upload"));
    for line in lines {
        assert!(!line.contains("hf_test_only"), "{line}");
    }
}

#[test]
fn the_journal_uses_the_parsed_host_and_path_only() {
    for (url, line) in [
        ("https://user:secret@ia.example:8443/a@b?key=x#f", "https://ia.example:8443/a@b"),
        ("https://elsewhere.example?x=a@inside.example", "https://elsewhere.example/"),
        ("https://a.example/p#frag?x", "https://a.example/p"),
        ("https://a.example/p?", "https://a.example/p"),
        ("http://[::1]:80/a", "http://[::1]:80/a"),
    ] {
        assert_eq!(journal(&url.parse().unwrap()).as_deref(), Some(line));
    }
    for bad in ["https://user:p#ss@ia.example/v1", "not a url?key=x", "/password"] {
        assert!(bad.parse::<Uri>().ok().and_then(|u| journal(&u)).is_none());
    }
}

#[test]
fn a_direct_client_takes_no_proxy_from_the_environment() {
    const PROXY: &str = "http://192.0.2.7:3128";
    // (the environment belongs to the whole process: a run of its own)
    if std::env::var("ALL_PROXY").as_deref() != Ok(PROXY) {
        let mut own = std::process::Command::new(std::env::current_exe().unwrap());
        own.args(["--exact", "request::tests::a_direct_client_takes_no_proxy_from_the_environment"]).env("ALL_PROXY", PROXY);
        let out = own.env_remove("NO_PROXY").env_remove("no_proxy").output().unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(out.status.success() && said.contains("1 passed"), "{said}");
        return;
    }
    let config = || Config { system_proxy: false, hf_token: None, ..Config::default() };
    assert!(Client::new(config()).outward.config().proxy().is_some());
    assert!(Client::direct(config()).outward.config().proxy().is_none());
}
