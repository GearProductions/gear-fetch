//! The client against a server in the test that fails the way the field does: busy answers, connections dropped
//! halfway, servers without ranges, a file that is not the one asked for. No network beyond this machine.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use gear_fetch::{Client, Config, Download, Error, Retry};

/// A request as the server saw it.
#[derive(Clone, Debug, Default)]
struct Seen {
    line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Seen {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|h| h.0.eq_ignore_ascii_case(name)).map(|h| h.1.as_str())
    }
    /// Where a `Range: bytes=a-` starts.
    fn from(&self) -> u64 {
        self.header("range").and_then(|r| r.strip_prefix("bytes=")).and_then(|r| r.split('-').next()).and_then(|a| a.parse().ok()).unwrap_or(0)
    }
}

/// A server on 127.0.0.1: `answer` says, for the k-th request, the bytes to send back (then the line is closed).
fn serve(answer: impl Fn(usize, &Seen) -> Vec<u8> + Send + 'static) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { break };
            let mut rd = BufReader::new(s.try_clone().unwrap());
            let mut req = Seen::default();
            let mut line = String::new();
            rd.read_line(&mut line).ok();
            req.line = line.trim().to_string();
            loop {
                line.clear();
                if !rd.read_line(&mut line).is_ok_and(|n| n > 2) {
                    break;
                }
                if let Some((k, v)) = line.split_once(':') {
                    req.headers.push((k.trim().to_string(), v.trim().to_string()));
                }
            }
            let n: usize = req.header("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
            req.body = vec![0; n];
            rd.read_exact(&mut req.body).ok();
            let k = {
                let mut l = log.lock().unwrap();
                l.push(req.clone());
                l.len() - 1
            };
            s.write_all(&answer(k, &req)).ok();
        }
    });
    (base, seen)
}

/// A response: its status line, headers and body.
fn reply(status: &str, headers: &[(&str, String)], body: &[u8]) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 {status}\r\n").into_bytes();
    for (k, v) in headers {
        out.extend(format!("{k}: {v}\r\n").bytes());
    }
    out.extend(b"Connection: close\r\n\r\n");
    out.extend_from_slice(body);
    out
}

/// The file served from where a Range asks (when `ranges`), whole or cut halfway (`cut`: its length announced,
/// half of it sent).
fn file(body: &[u8], seen: &Seen, ranges: bool, cut: bool) -> Vec<u8> {
    let from = if ranges { (seen.from() as usize).min(body.len()) } else { 0 };
    let rest = &body[from..];
    let sent = if cut { &rest[..rest.len() / 2] } else { rest };
    let len = ("Content-Length", rest.len().to_string());
    if ranges && from > 0 {
        reply("206 Partial Content", &[("Content-Range", format!("bytes {from}-{}/{}", body.len() - 1, body.len())), len], sent)
    } else {
        reply("200 OK", &[len], sent)
    }
}

/// What each request in turn gets: "503", "cut", "ok"; ranges honoured when `ranges`.
fn planned(body: Vec<u8>, plan: Vec<&'static str>, ranges: bool) -> (String, Arc<Mutex<Vec<Seen>>>) {
    serve(move |k, seen| match plan.get(k).copied().unwrap_or("ok") {
        "503" => reply("503 Busy", &[("Content-Length", "0".into())], b""),
        "empty" => reply("206 Partial Content", &[("Content-Length", (body.len() as u64 - seen.from()).to_string())], b""),
        what => file(&body, seen, ranges, what == "cut"),
    })
}

fn quick() -> Retry {
    Retry { tries: 5, first_wait: Duration::from_millis(5), stall: Duration::from_secs(5) }
}

fn body() -> Vec<u8> {
    (0..300_000u32).map(|i| (i * 7 + i / 251) as u8).collect()
}

fn sha(b: &[u8]) -> String {
    use sha2::Digest;
    gear_fetch::hex(&sha2::Sha256::digest(b))
}

/// A client without a token, as the tests' environment may hold one.
fn client() -> Client {
    Client::new(Config { hf_token: None, ..Default::default() })
}

/// A fresh path in the temporary folder.
fn temp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("gear_fetch_test_{}_{name}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    dir.join("file.bin")
}

#[test]
fn a_dropped_connection_goes_on_from_where_it_was() {
    let (url, seen) = planned(body(), vec!["503", "cut", "cut", "ok"], true);
    assert_eq!(client().get(&format!("{url}/f"), quick()).unwrap(), body());
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 4);
    // (the first two ask for all of it; after a cut, the rest)
    assert_eq!((seen[0].from(), seen[1].from()), (0, 0));
    assert_eq!(seen[2].from(), 150_000);
    assert_eq!(seen[3].from(), 225_000);
}

#[test]
fn a_server_without_ranges_starts_again() {
    let (url, _) = planned(body(), vec!["cut", "ok"], false);
    assert_eq!(client().get(&format!("{url}/f"), quick()).unwrap(), body());
}

#[test]
fn a_download_resumes_its_part_file_and_checks_it_from_its_start() {
    let (url, seen) = planned(body(), vec!["cut", "cut", "empty", "empty", "cut", "cut", "cut", "ok"], true);
    let url = format!("{url}/f");
    let path = temp("resume");
    let part = gear_fetch::part_path(&path);
    let want = sha(&body());
    // Two consecutive drops without new bytes leave the part for the second run.
    let r = client().download(&url, &path, Download { retry: Retry { tries: 2, ..quick() }, sha256: Some(&want), size: Some(300_000), ..Default::default() });
    assert!(matches!(r, Err(Error::Network { tries: Some(2), .. })), "{r:?}");
    assert!(!path.exists() && part.exists());
    assert_eq!(std::fs::read(&part).unwrap(), &body()[..225_000]);
    assert_eq!(seen.lock().unwrap().len(), 4);
    let mut calls = Vec::new();
    let mut progress = |done: u64, total: Option<u64>| calls.push((done, total));
    assert_eq!(client().download(&url, &path, Download { retry: quick(), sha256: Some(&want), size: Some(300_000), progress: Some(&mut progress), ..Default::default() }).unwrap(), 300_000);
    assert_eq!(std::fs::read(&path).unwrap(), body());
    assert!(!part.exists());
    assert!(seen.lock().unwrap().iter().skip(2).all(|s| s.from() > 0 && s.header("accept-encoding") == Some("identity")));
    assert_eq!(calls.last(), Some(&(300_000, Some(300_000))));
    assert!(calls.windows(2).all(|w| w[1].0 >= w[0].0 || w[1].0 == 0));
}

#[test]
fn new_bytes_restore_all_the_tries_and_reset_the_wait() {
    let (url, seen) = planned(body(), vec!["503", "cut", "503", "cut", "cut", "503", "ok"], true);
    let path = temp("restore");
    let mut notices = Vec::new();
    let retry = Retry { tries: 2, ..quick() };
    let mut notice = |why: &str, n, wait| notices.push((why.to_owned(), n, wait));
    let opts = Download { retry, sha256: Some(&sha(&body())), size: Some(300_000), progress: None, cancel: None };
    assert_eq!(client().download_with_notice(&url, &path, opts, &mut notice).unwrap(), 300_000);
    assert_eq!(std::fs::read(&path).unwrap(), body());
    assert_eq!(seen.lock().unwrap().iter().map(Seen::from).collect::<Vec<_>>(), [0, 0, 150_000, 150_000, 225_000, 262_500, 262_500]);
    assert_eq!(notices.len(), 6);
    for (i, (why, n, wait)) in notices.iter().enumerate() {
        assert_eq!(*n, i as u64 + 1);
        assert_eq!(*wait, retry.first_wait);
        assert!(!why.is_empty());
        assert_eq!(why.contains("503"), matches!(i, 0 | 2 | 5));
    }
}

#[test]
fn replaying_a_prefix_does_not_restore_tries() {
    let (url, seen) = planned(body(), vec!["cut"; 4], false);
    let mut waits = Vec::new();
    let retry = Retry { tries: 3, ..quick() };
    let r = client().download_with_notice(&url, &temp("prefix"), Download { retry, ..Download::default() }, &mut |_, _, wait| waits.push(wait));
    assert!(matches!(r, Err(Error::Network { tries: Some(3), .. })), "{r:?}");
    assert_eq!(seen.lock().unwrap().len(), 4);
    assert_eq!(waits, [retry.first_wait, retry.first_wait, retry.first_wait * 2]);
}

#[test]
fn a_file_with_another_hash_or_size_is_not_kept() {
    let (url, _) = planned(body(), vec![], true);
    let url = format!("{url}/f");
    let path = temp("hash");
    std::fs::write(&path, b"the file as it was").unwrap();
    let r = client().download(&url, &path, Download { retry: quick(), sha256: Some(&sha(b"another file")), ..Default::default() });
    assert!(matches!(&r, Err(Error::Hash { got, .. }) if *got == sha(&body())), "{r:?}");
    let r = client().download(&url, &path, Download { retry: quick(), size: Some(299_999), ..Default::default() });
    assert!(matches!(r, Err(Error::Size { expected: 299_999, got: 300_000, .. })), "{r:?}");
    // (what was there stays; no part is left to resume a wrong file from)
    assert_eq!(std::fs::read(&path).unwrap(), b"the file as it was");
    assert!(!gear_fetch::part_path(&path).exists());
    // (the right hash, in capitals: the file replaced)
    assert_eq!(client().download(&url, &path, Download { retry: quick(), sha256: Some(&sha(&body()).to_uppercase()), size: Some(300_000), ..Default::default() }).unwrap(), 300_000);
    assert_eq!(gear_fetch::sha256_file(&path).unwrap(), sha(&body()));
}

#[test]
fn a_whole_part_is_not_asked_for_again() {
    let (url, seen) = planned(body(), vec![], true);
    let path = temp("whole");
    std::fs::write(gear_fetch::part_path(&path), body()).unwrap();
    assert_eq!(client().download(&format!("{url}/f"), &path, Download { sha256: Some(&sha(&body())), size: Some(300_000), ..Default::default() }).unwrap(), 300_000);
    assert!(seen.lock().unwrap().is_empty());
    assert_eq!(std::fs::read(&path).unwrap(), body());
}

#[test]
fn a_part_past_its_end_is_whole() {
    // (a 416: the range starts at the file's end)
    let (url, _) = serve(|_, _| reply("416 Range Not Satisfiable", &[("Content-Length", "0".into())], b""));
    let path = temp("416");
    std::fs::write(gear_fetch::part_path(&path), body()).unwrap();
    assert_eq!(client().download(&format!("{url}/f"), &path, Download { retry: quick(), sha256: Some(&sha(&body())), ..Default::default() }).unwrap(), 300_000);
}

#[test]
fn a_missing_file_fails_at_once() {
    let (url, seen) = serve(|_, _| reply("404 Not Found", &[("Content-Length", "0".into())], b""));
    let c = client();
    let r = c.get(&format!("{url}/none"), quick());
    assert!(matches!(&r, Err(e) if e.is_missing()), "{r:?}");
    assert_eq!(r.unwrap_err().to_string(), format!("{url}/none: http status: 404"));
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(c.get_or_missing(&format!("{url}/none"), quick()).unwrap(), None);
    assert_eq!(c.length_or_missing(&format!("{url}/none"), quick()).unwrap(), None);
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[test]
fn a_busy_server_is_waited_for_as_it_asks() {
    let (url, seen) = serve(|k, s| if k == 0 { reply("429 Too Many Requests", &[("Retry-After", "1".into()), ("Content-Length", "0".into())], b"") } else { file(b"done", s, true, false) });
    let t = Instant::now();
    assert_eq!(client().get(&format!("{url}/f"), quick()).unwrap(), b"done");
    assert!(t.elapsed() >= Duration::from_millis(950), "{:?}", t.elapsed());
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[test]
fn a_server_that_asks_for_too_long_a_wait_fails_at_once() {
    let (url, seen) = serve(|_, _| reply("503 Busy", &[("Retry-After", "3600".into()), ("Content-Length", "0".into())], b""));
    let r = client().get(&format!("{url}/f"), quick());
    assert!(matches!(r, Err(Error::Status { status: 503, wait: Some(3600), .. })), "{r:?}");
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn a_busy_server_every_try_says_so() {
    let (url, seen) = planned(body(), vec!["503"; 9], true);
    let r = client().get(&format!("{url}/f"), Retry { tries: 3, ..quick() });
    assert_eq!(r.unwrap_err().to_string(), format!("{url}/f: http status: 503 (3 tries)"));
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[test]
fn a_download_stops_when_told_and_keeps_its_part() {
    let big: Vec<u8> = (0..2_000_000u32).map(|i| i as u8).collect();
    let (url, _) = planned(big.clone(), vec![], true);
    let path = temp("cancel");
    let stop = AtomicBool::new(false);
    let mut progress = |done: u64, _: Option<u64>| {
        if done > 100_000 {
            stop.store(true, Ordering::Relaxed);
        }
    };
    let r = client().download(&format!("{url}/f"), &path, Download { retry: quick(), progress: Some(&mut progress), cancel: Some(&stop), ..Default::default() });
    assert!(matches!(r, Err(Error::Cancelled)), "{r:?}");
    let kept = std::fs::metadata(gear_fetch::part_path(&path)).unwrap().len();
    assert!(kept > 100_000 && kept < 2_000_000, "{kept}");
    assert!(!path.exists());
    // (and goes on from there)
    assert_eq!(client().download(&format!("{url}/f"), &path, Download { retry: quick(), sha256: Some(&sha(&big)), ..Default::default() }).unwrap(), 2_000_000);
}

#[test]
#[ignore = "short release throughput comparison"]
fn fast_download() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    const SIZE: u64 = 16 << 20;
    const PAIRS: usize = 16;
    let server = std::thread::spawn(move || {
        let block = vec![42; 128 << 10];
        for s in l.incoming().take(2 * PAIRS) {
            let mut reader = BufReader::new(s.unwrap());
            let mut head = String::new();
            while reader.read_line(&mut head).unwrap() > 2 {}
            let mut s = reader.into_inner();
            write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {SIZE}\r\nConnection: close\r\n\r\n").unwrap();
            for _ in 0..SIZE / block.len() as u64 {
                s.write_all(&block).unwrap();
            }
        }
    });
    let c = client();
    let path = temp("fast");
    let flag = AtomicBool::new(false);
    let mut times = [Vec::new(), Vec::new()];
    for pair in 0..PAIRS {
        for index in [pair % 2, 1 - pair % 2] {
            let opts = Download { cancel: (index == 1).then_some(&flag), ..Default::default() };
            let start = Instant::now();
            assert_eq!(c.download(&url, &path, opts).unwrap(), SIZE);
            if pair > 0 {
                times[index].push(start.elapsed());
            }
            std::fs::remove_file(&path).unwrap();
        }
    }
    server.join().unwrap();
    for (name, mut samples) in ["plain", "cancellable"].into_iter().zip(times) {
        samples.sort();
        let median = samples[samples.len() / 2];
        eprintln!("{name} median {:.0} MiB/s, {samples:?}", (SIZE >> 20) as f64 / median.as_secs_f64());
    }
}

#[test]
fn polling_for_cancel_does_not_shorten_the_stall_limit() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let mut r = BufReader::new(l.accept().unwrap().0);
        let mut head = String::new();
        while r.read_line(&mut head).unwrap() > 2 {}
        std::thread::sleep(Duration::from_millis(220));
        r.get_mut().write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\na").unwrap();
        std::thread::sleep(Duration::from_millis(220));
        r.get_mut().write_all(b"b").unwrap();
    });
    let flag = AtomicBool::new(false);
    let path = temp("slow");
    let opts = Download { retry: Retry { tries: 1, ..quick() }, cancel: Some(&flag), ..Default::default() };
    client().download(&url, &path, opts).unwrap();
    assert_eq!(std::fs::read(path).unwrap(), b"ab");
    server.join().unwrap();
}

#[test]
fn cancel_during_headers_or_blocked_read_keeps_a_resumable_part() {
    use std::sync::mpsc;
    use std::thread;
    for phase in ["headers", "body"] {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        let path = temp(phase);
        let part = gear_fetch::part_path(&path);
        std::fs::write(&part, b"abc").unwrap();
        let stop = AtomicBool::new(false);
        let c = client();
        let (tx, rx) = mpsc::channel();
        thread::scope(|scope| {
            let job = scope.spawn(|| {
                let mut progress = |n, _| if n == 4 { tx.send(()).unwrap() };
                let opts = Download { retry: quick(), cancel: Some(&stop), progress: Some(&mut progress), ..Default::default() };
                c.download(&url, &path, opts)
            });
            let (stream, _) = l.accept().unwrap();
            stream.set_read_timeout(Some(quick().stall)).unwrap();
            let mut socket = BufReader::new(stream);
            let mut request = String::new();
            while socket.read_line(&mut request).unwrap() > 2 {}
            assert!(request.to_lowercase().contains("range: bytes=3-"));
            if phase == "body" {
                socket.get_mut().write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\n\r\nd").unwrap();
                rx.recv_timeout(quick().stall).unwrap();
            }
            thread::sleep(Duration::from_millis(75));
            let start = Instant::now();
            stop.store(true, Ordering::Relaxed);
            let r = job.join().unwrap();
            assert!(matches!(r, Err(Error::Cancelled)), "{phase}: {r:?}");
            assert!(start.elapsed() < Duration::from_millis(200), "{phase}: {:?}", start.elapsed());
            assert!(!path.exists());
        });
        let kept = if phase == "body" { &b"abcd"[..] } else { b"abc" };
        assert_eq!(std::fs::read(part).unwrap(), kept);
        let (url, seen) = planned(b"abcdef".to_vec(), vec![], true);
        c.download(&url, &path, Download { retry: quick(), sha256: Some(&sha(b"abcdef")), ..Default::default() }).unwrap();
        assert_eq!(seen.lock().unwrap()[0].from(), kept.len() as u64);
        assert_eq!(std::fs::read(path).unwrap(), b"abcdef");
    }
}

#[test]
fn retry_notice_includes_retry_after_and_the_wait_can_be_cancelled() {
    let (url, seen) = serve(|_, _| reply("429 Busy", &[("Retry-After", "3".into()), ("Content-Length", "0".into())], b""));
    let stop = AtomicBool::new(false);
    let mut heard = false;
    let mut notice = |why: &str, n, wait| {
        assert!(why.contains("429"));
        assert_eq!((n, wait), (1, Duration::from_secs(3)));
        heard = true;
        stop.store(true, Ordering::Relaxed);
    };
    let opts = Download { retry: quick(), cancel: Some(&stop), ..Default::default() };
    let r = client().download_with_notice(&url, &temp("cancel-wait"), opts, &mut notice);
    assert!(matches!(r, Err(Error::Cancelled)) && heard);
    assert_eq!(seen.lock().unwrap().len(), 1);
}

#[test]
fn the_token_is_not_sent_elsewhere() {
    let (url, seen) = planned(b"x".to_vec(), vec![], true);
    let c = Client::new(Config { hf_token: Some("hf_secret".into()), ..Default::default() });
    c.get(&format!("{url}/f"), quick()).unwrap();
    let s = seen.lock().unwrap();
    assert!(s[0].header("authorization").is_none());
    assert!(s[0].header("user-agent").is_some_and(|u| u.starts_with("gear-fetch/")));
}

#[test]
fn ranges_heads_and_posts() {
    let (url, seen) = serve(|_, s| {
        if s.line.starts_with("HEAD") {
            reply("200 OK", &[("Content-Length", "300000".into())], b"")
        } else if s.line.starts_with("POST") {
            let what = format!("{} {}", s.header("content-type").unwrap_or_default(), String::from_utf8_lossy(&s.body));
            reply("200 OK", &[("Content-Length", what.len().to_string())], what.as_bytes())
        } else {
            let r = s.header("range").unwrap().strip_prefix("bytes=").unwrap();
            let (a, b) = r.split_once('-').unwrap();
            let (a, b): (usize, usize) = (a.parse().unwrap(), b.parse().unwrap());
            reply("206 Partial Content", &[("Content-Length", (b - a + 1).to_string())], &body()[a..=b])
        }
    });
    let c = client();
    assert_eq!(c.length_or_missing(&format!("{url}/f"), quick()).unwrap(), Some(300_000));
    assert_eq!(c.get_range(&format!("{url}/f"), 1000, 1999, quick()).unwrap(), body()[1000..2000]);
    assert_eq!(c.post_json(&format!("{url}/s"), "{\"a\":1}", quick()).unwrap(), b"application/json {\"a\":1}");
    let form = String::from_utf8(c.post_form(&format!("{url}/q"), &[("data", "[out:json];a b")], quick()).unwrap()).unwrap();
    assert!(form.starts_with("application/x-www-form-urlencoded data=") && form.contains("%5Bout%3Ajson%5D"), "{form}");
    assert_eq!(seen.lock().unwrap().len(), 4);
}

#[test]
fn an_unpublished_hugging_face_file_is_refused() {
    let f = gear_fetch::hf::File { repo: "org/m", revision: "", path: "m.bin", sha256: "", size: 0 };
    let r = client().download_hf(&f, &temp("hf"), Download::default());
    assert_eq!(r.unwrap_err().to_string(), "m.bin in org/m: not published yet");
}

#[test]
fn a_gzipped_body_cut_short_starts_again() {
    use flate2::{Compression, write::GzEncoder};
    let mut z = GzEncoder::new(Vec::new(), Compression::fast());
    z.write_all(&body()).unwrap();
    let packed = z.finish().unwrap();
    let (url, seen) = serve(move |k, _| {
        let sent = if k == 0 { &packed[..packed.len() / 2] } else { &packed[..] };
        reply("200 OK", &[("Content-Encoding", "gzip".into()), ("Content-Length", packed.len().to_string())], sent)
    });
    assert_eq!(client().get(&format!("{url}/f"), quick()).unwrap(), body());
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 2);
    // (decompressed on the way: no byte range of the packed body to ask for the rest by)
    assert!(seen[1].header("range").is_none());
    assert!(seen[0].header("accept-encoding").is_some_and(|a| a.contains("gzip")));
}
