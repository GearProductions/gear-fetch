//! One blocking HTTP client for every Gear app, using the system's trust store.
//! [`Config`] sets the host rules and proxy choice. [`Client::send_once`] and [`Client::send_reader`] return the status, headers
//! and streaming body for the app to handle. The other calls retry transient failures.
//!
//! A reset, a timeout, a 408, 429 or 5xx is tried again after 2, 4, 8, 16 s (a 429's or 503's Retry-After when it
//! asks for longer); any other answer (a 404, a bad request) is an error at once. A body cut short is not thrown away:
//! the next try asks for the rest (a Range request). A file is written to `<dest>.part`, gone on with by the next run
//! when one dies, checked (its size, its sha256 hashed while it is written, from the part's start when it resumes) and
//! only then renamed into place. A progress callback hears of every block. Cancellation interrupts network waits
//! and leaves the part for the next run.
//!
//! `hf`: Hugging Face's addresses, pinned to a commit, and its token (sent to huggingface.co alone).

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

use sha2::{Digest, Sha256};

mod cancel;
pub mod hf;
#[cfg(target_os = "linux")]
mod linux;
mod request;
pub use request::{Reply, Request, Rules};

/// The user agent when the app names none: the crate, no app, user or project.
pub const USER_AGENT: &str = concat!("gear-fetch/", env!("CARGO_PKG_VERSION"));

/// The app's own user agent, set once by `set_user_agent`.
static APP_AGENT: OnceLock<String> = OnceLock::new();

/// Names the app in every request's user agent (e.g. "GearPhoto/1.0 (photo editor)"): map
/// tile and geocoding services ask an app to say who it is (OpenStreetMap's tile and Nominatim policies refuse a
/// library's stock agent). Call it at the start of `main`, before the first request; false when it comes too late
/// (an agent already set, or the shared client already made with the default).
pub fn set_user_agent(agent: &str) -> bool {
    APP_AGENT.set(agent.to_string()).is_ok() && CLIENT.get().is_none()
}

/// The longest wait a server's Retry-After is granted; one that asks for more fails at once.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(300);

/// How a request is retried.
#[derive(Clone, Copy, Debug)]
pub struct Retry {
    /// Tries in all. For downloads, consecutive tries without advancing the file.
    pub tries: u32,
    /// The wait before the second try; it doubles each time.
    pub first_wait: Duration,
    /// No byte for this long: the connection is taken for dead.
    pub stall: Duration,
}

impl Default for Retry {
    fn default() -> Self {
        Self { tries: 5, first_wait: Duration::from_secs(2), stall: Duration::from_secs(60) }
    }
}

/// A GET, a HEAD or a POST with a form, JSON or raw bytes.
#[derive(Clone, Copy, Debug, Default)]
pub enum Method<'a> {
    #[default]
    Get,
    Head,
    Form(&'a [(&'a str, &'a str)]),
    Json(&'a str),
    Bytes { content_type: &'a str, body: &'a [u8] },
}

/// Called before a download retries, with the reason, the try number (from one) and the wait.
pub type RetryNotice<'a> = &'a mut dyn FnMut(&str, u64, Duration);

/// How a file is downloaded. Use [`Client::download_with_notice`] to hear about retries too.
#[derive(Default)]
pub struct Download<'a> {
    pub retry: Retry,
    /// The file's sha256 (hex): a file that does not have it is not kept.
    pub sha256: Option<&'a str>,
    /// The file's size in bytes: likewise.
    pub size: Option<u64>,
    /// Told the bytes so far and the whole (when the server says it), after every block.
    pub progress: Option<&'a mut dyn FnMut(u64, Option<u64>)>,
    /// Set (by the callback, another thread) to stop: the part stays for the next run to go on from.
    pub cancel: Option<&'a AtomicBool>,
}

/// Why a request failed.
#[derive(Debug)]
pub enum Error {
    /// The rules refused the destination or its proxy before any connection.
    Refused { host: String, proxy: bool },
    /// An answer another try would not change (404, a bad request: `tries` None), or a busy server every try.
    /// `wait`: the server's Retry-After when it asked for more than `MAX_RETRY_AFTER`.
    Status { url: String, status: u16, tries: Option<u32>, wait: Option<u64> },
    /// The connection: failed, dropped or stalled every try (`tries`), or in a way no try mends (`tries` None: a
    /// certificate refused, an address that is not one).
    Network { url: String, why: String, tries: Option<u32> },
    /// The file came whole, with another sha256: not kept.
    Hash { url: String, expected: String, got: String },
    /// The file came whole, with another size: not kept.
    Size { url: String, expected: u64, got: u64 },
    /// Stopped by the caller's flag; a download's part stays.
    Cancelled,
    /// Reading or writing a file here.
    Io { path: PathBuf, error: std::io::Error },
    /// A Hugging Face file whose revision or hash is not set yet (`what`: the repository and the file).
    NotPublished { what: String },
    /// A Hugging Face revision that is not a commit hash.
    Unpinned { revision: String },
}

impl Error {
    /// The server says there is nothing there (404).
    pub fn is_missing(&self) -> bool {
        matches!(self, Error::Status { status: 404, .. })
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let tried = |tries: &Option<u32>| tries.map_or(String::new(), |n| format!(" ({n} tries)"));
        match self {
            Error::Refused { host, proxy } => write!(f, "the network rules refuse {} {host}", if *proxy { "the proxy" } else { "the host" }),
            Error::Status { url, status, tries, wait } => {
                write!(f, "{url}: http status: {status}")?;
                if hf::takes_token(url) && matches!(status, 401 | 403) {
                    write!(f, " (Hugging Face wants a token that may read this repository: HF_TOKEN, or the hf command line's login)")?;
                }
                if let Some(w) = wait {
                    write!(f, " (the server asks to wait {w} s)")?;
                }
                write!(f, "{}", tried(tries))
            }
            Error::Network { url, why, tries } => write!(f, "{url}: {why}{}", tried(tries)),
            Error::Hash { url, expected, got } => write!(f, "{url}: the file's sha256 is {got}, not {expected}: it was not kept"),
            Error::Size { url, expected, got } => write!(f, "{url}: {got} bytes came, not {expected}: the file was not kept"),
            Error::Cancelled => write!(f, "cancelled"),
            Error::Io { path, error } => write!(f, "{}: {error}", path.display()),
            Error::NotPublished { what } => write!(f, "{what}: not published yet"),
            Error::Unpinned { revision } => write!(f, "a Hugging Face revision is a commit hash (40 hex digits), not `{revision}`"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io { error, .. } => Some(error),
            _ => None,
        }
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

fn io_error(path: &Path) -> impl FnOnce(std::io::Error) -> Error + '_ {
    move |error| Error::Io { path: path.to_path_buf(), error }
}

/// How the client is made.
pub struct Config {
    pub rules: Rules,
    /// Also use the Windows user's proxy settings (on by default). Environment variables take precedence.
    pub system_proxy: bool,
    pub user_agent: String,
    /// The longest a connection may take to open.
    pub connect: Duration,
    /// Sent to huggingface.co alone (`hf::token()`: `HF_TOKEN`, else the hf command line's stored token).
    pub hf_token: Option<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self { rules: Rules::default(), system_proxy: true, user_agent: APP_AGENT.get().map_or(USER_AGENT, String::as_str).into(), connect: Duration::from_secs(20), hf_token: hf::token() }
    }
}

/// How many handshakes were dropped so far: the turn of a name's addresses a new connection starts from.
static TURN: AtomicUsize = AtomicUsize::new(0);

/// The system's resolver, a name's addresses turned by `TURN`: after a dropped handshake the next connection
/// starts from the next address (the system hands them out in one order for as long as it remembers them).
#[derive(Debug, Default)]
struct Turning(ureq::unversioned::resolver::DefaultResolver);

impl ureq::unversioned::resolver::Resolver for Turning {
    fn resolve(&self, uri: &ureq::http::Uri, config: &ureq::config::Config, timeout: ureq::unversioned::transport::NextTimeout) -> Result<ureq::unversioned::resolver::ResolvedSocketAddrs, ureq::Error> {
        let mut a = self.0.resolve(uri, config, timeout)?;
        // Even a misconfigured hosts file must not send a local request off the machine.
        if uri.host().is_some_and(|h| h.eq_ignore_ascii_case("localhost")) && a.iter().any(|addr| !addr.ip().is_loopback()) {
            return Err(ureq::Error::BadUri("localhost resolved outside this computer".into()));
        }
        let n = a.len();
        if n > 1 {
            a.rotate_left(TURN.load(Ordering::Relaxed) % n);
        }
        Ok(a)
    }
}

fn agent(config: ureq::config::Config, connector: impl ureq::unversioned::transport::Connector) -> ureq::Agent {
    #[cfg(target_os = "linux")]
    let connector = linux::Handshake(connector);
    ureq::Agent::with_parts(config, connector, Turning::default())
}

/// The HTTP client. `client()` is the one made from `Config::default()`; the free functions use it.
pub struct Client {
    rules: Rules,
    /// Through the configured proxy, if any.
    outward: ureq::Agent,
    /// This machine itself (a local server): never through a proxy.
    direct: ureq::Agent,
    hf_token: Option<String>,
}

/// The shared client.
pub fn client() -> &'static Client {
    CLIENT.get_or_init(|| Client::new(Config::default()))
}

static CLIENT: OnceLock<Client> = OnceLock::new();

/// How a body is read.
#[derive(Default)]
struct Mode<'a, 'n> {
    /// Ask for the file unencoded so the next range starts at the part's length.
    file: bool,
    /// A 404 is an answer (Got::Missing), not an error.
    missing_ok: bool,
    /// The most bytes taken.
    limit: u64,
    progress: Option<&'a mut dyn FnMut(u64, Option<u64>)>,
    notice: Option<RetryNotice<'n>>,
    cancel: Option<&'a AtomicBool>,
}

enum Got {
    Whole(u64),
    Missing,
}

/// Where a body goes: memory, or a file and its hash.
trait Sink {
    fn put(&mut self, bytes: &[u8]) -> Result<()>;
    /// The server sends the whole body again: what was kept goes.
    fn restart(&mut self) -> Result<()>;
}

impl Sink for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        self.extend_from_slice(bytes);
        Ok(())
    }
    fn restart(&mut self) -> Result<()> {
        self.clear();
        Ok(())
    }
}

struct FileSink {
    file: File,
    path: PathBuf,
    hash: Option<Sha256>,
}

impl Sink for FileSink {
    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        self.file.write_all(bytes).map_err(io_error(&self.path))?;
        if let Some(h) = self.hash.as_mut() {
            h.update(bytes);
        }
        Ok(())
    }
    fn restart(&mut self) -> Result<()> {
        self.file.set_len(0).and_then(|_| self.file.seek(SeekFrom::Start(0))).map_err(io_error(&self.path))?;
        if self.hash.is_some() {
            self.hash = Some(Sha256::new());
        }
        Ok(())
    }
}

/// The host of a URL, lower case, without its port.
pub fn host_of(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    let rest = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let rest = rest.rsplit('@').next().unwrap_or_default();
    let host = if let Some(v6) = rest.strip_prefix('[') { v6.split(']').next().unwrap_or_default() } else { rest.split(':').next().unwrap_or_default() };
    host.to_ascii_lowercase()
}

/// This machine itself.
fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost") || host.parse::<std::net::IpAddr>().is_ok_and(|a| a.to_canonical().is_loopback())
}

/// Worth another try: the connection, not the request.
fn transient(e: &ureq::Error) -> bool {
    match e {
        ureq::Error::Io(_) | ureq::Error::Timeout(_) | ureq::Error::HostNotFound | ureq::Error::ConnectionFailed | ureq::Error::Protocol(_) => true,
        e => handshake(e),
    }
}

/// A server too busy or broken for now: 408, 429 and the 5xx but 501 and 505 (which another try does not change).
fn busy(status: u16) -> bool {
    matches!(status, 408 | 429) || ((500..600).contains(&status) && !matches!(status, 501 | 505))
}

#[cfg(target_os = "linux")]
use linux::handshake;

#[cfg(not(target_os = "linux"))]
fn handshake(e: &ureq::Error) -> bool {
    matches!(e, ureq::Error::NativeTls(_)) && !e.to_string().to_lowercase().contains("certificate")
}

/// A request sent; a handshake dropped is asked again at once from the name's next address, up to twelve times
/// (it fails within a second), before it counts as a failed try. Seen on a CDN: two of a name's four addresses
/// dropped every handshake for hours (2026-12-10).
fn send<T>(mut call: impl FnMut() -> Result<T, ureq::Error>) -> Result<T, ureq::Error> {
    let mut r = call();
    for _ in 0..12 {
        match &r {
            Err(e) if handshake(e) => {
                TURN.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(50));
                r = call();
            }
            _ => break,
        }
    }
    r
}

type Response = ureq::http::Response<ureq::Body>;

fn header<'r>(r: &'r Response, name: &str) -> Option<&'r str> {
    r.headers().get(name).and_then(|v| v.to_str().ok()).map(str::trim)
}

fn content_length(r: &Response) -> Option<u64> {
    header(r, "content-length").and_then(|v| v.parse().ok())
}

/// A Retry-After in seconds: a number, or an HTTP date (`Sun, 06 Nov 1994 08:49:37 GMT`) from now.
fn retry_after(r: &Response) -> Option<u64> {
    let v = header(r, "retry-after")?;
    if let Ok(s) = v.parse::<u64>() {
        return Some(s);
    }
    let at = http_date(v)?;
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).ok()?.as_secs();
    Some(at.saturating_sub(now))
}

/// An IMF-fixdate as seconds since 1970.
fn http_date(v: &str) -> Option<u64> {
    let f: Vec<&str> = v.split_whitespace().collect();
    let [_, day, month, year, time, "GMT"] = f[..] else { return None };
    let month = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"].iter().position(|m| *m == month)? as i64 + 1;
    let (day, year): (i64, i64) = (day.parse().ok()?, year.parse().ok()?);
    let hms: Vec<i64> = time.split(':').map(|t| t.parse().ok()).collect::<Option<_>>()?;
    let [h, m, s] = hms[..] else { return None };
    // (days since 1970 of a civil date: Howard Hinnant's algorithm)
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    u64::try_from(days * 86400 + h * 3600 + m * 60 + s).ok()
}

/// Stopped by the caller?
fn stopped(cancel: Option<&AtomicBool>) -> Result<()> {
    if cancel.is_some_and(|c| c.load(Ordering::Relaxed)) { Err(Error::Cancelled) } else { Ok(()) }
}

/// A wait between tries, cut short by the cancel flag.
fn pause(d: Duration, cancel: Option<&AtomicBool>) -> Result<()> {
    let until = Instant::now() + d;
    loop {
        stopped(cancel)?;
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(());
        }
        std::thread::sleep(left.min(Duration::from_millis(100)));
    }
}

/// Lower-case hex.
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A file's sha256 (hex).
pub fn sha256_file(path: &Path) -> Result<String> {
    let mut f = File::open(path).map_err(io_error(path))?;
    let mut h = Sha256::new();
    hash_reader(&mut f, &mut h, path, None)?;
    Ok(hex(&h.finalize()))
}

fn hash_reader(r: &mut dyn Read, h: &mut Sha256, path: &Path, cancel: Option<&AtomicBool>) -> Result<()> {
    let mut buf = vec![0u8; 1 << 20];
    loop {
        stopped(cancel)?;
        let n = r.read(&mut buf).map_err(io_error(path))?;
        if n == 0 {
            return Ok(());
        }
        h.update(&buf[..n]);
    }
}

/// Where a download is written until it is whole: `<dest>.part`.
pub fn part_path(dest: &Path) -> PathBuf {
    let mut s = dest.as_os_str().to_os_string();
    s.push(".part");
    PathBuf::from(s)
}

impl Client {
    pub fn new(config: Config) -> Self {
        let proxy = request::proxy(config.system_proxy);
        Self::with_proxy(config, proxy)
    }

    /// A client that never uses a proxy, whatever the environment or the system says: for a server of the studio's own.
    pub fn direct(config: Config) -> Self {
        Self::with_proxy(config, None)
    }

    fn with_proxy(config: Config, proxy: Option<ureq::Proxy>) -> Self {
        use ureq::tls::{RootCerts, TlsConfig, TlsProvider};
        // (the system's own roots: ureq's default is its bundled Mozilla list with the system's roots turned off, and
        // a chain that Windows builds to another root then fails every time)
        let tls = TlsConfig::builder().root_certs(RootCerts::PlatformVerifier);
        #[cfg(target_os = "linux")]
        let tls = tls.provider(TlsProvider::Rustls).unversioned_rustls_crypto_provider(rustls::crypto::aws_lc_rs::default_provider().into());
        #[cfg(not(target_os = "linux"))]
        let tls = tls.provider(TlsProvider::NativeTls);
        let tls = tls.build();
        let make = |proxy: Option<ureq::Proxy>| {
            let c = ureq::Agent::config_builder()
                .tls_config(tls.clone())
                .user_agent(config.user_agent.as_str())
                .timeout_connect(Some(config.connect))
                .http_status_as_error(false)
                // A redirect can change both the proxy and the credentials.
                .max_redirects(0)
                .proxy(proxy)
                .build();
            agent(c, ureq::unversioned::transport::DefaultConnector::default())
        };
        Self { rules: config.rules, outward: make(proxy), direct: make(None), hf_token: config.hf_token.filter(|t| !t.trim().is_empty()) }
    }

    /// The body of `url` into `sink`, which already holds `have` bytes of it (a download going on). Each try asks
    /// for what is missing; a server that does not do ranges sends it all again and the sink starts over. Returns
    /// the body's whole length.
    fn fetch_into(&self, url: &str, method: Method, mut have: u64, retry: Retry, sink: &mut dyn Sink, mut mode: Mode) -> Result<Got> {
        let cancel = mode.cancel;
        let tries = retry.tries.max(1);
        let mut furthest = have;
        let mut failures = 0;
        let mut attempt = 0;
        let mut wait = retry.first_wait;
        let mut asked: Option<Duration> = None;
        let (mut last, mut last_status) = (String::new(), None);
        loop {
            stopped(cancel)?;
            if attempt > 0 {
                // Replaying the same prefix on a server without ranges buys no more tries.
                if mode.file && have > furthest {
                    furthest = have;
                    failures = 0;
                    wait = retry.first_wait;
                } else {
                    failures += 1;
                    if failures == tries {
                        break;
                    }
                }
                let delay = asked.take().map_or(wait, |a| a.max(wait));
                if let Some(notice) = &mut mode.notice {
                    notice(&last, attempt, delay);
                }
                pause(delay, cancel)?;
                if failures > 0 {
                    wait = wait.saturating_mul(2);
                }
            }
            attempt += 1;
            let range = (have > 0 && matches!(method, Method::Get)).then(|| format!("bytes={have}-"));
            let mut headers = Vec::new();
            if let Some(value) = &range {
                headers.push(("Range", value.as_str()));
            }
            if mode.file {
                headers.push(("Accept-Encoding", "identity"));
            }
            let resp = match self.call(url, method, &headers, retry.stall, None, cancel) {
                Ok(r) => r,
                Err(Error::Network { why, tries: Some(_), .. }) => {
                    (last, last_status) = (why, None);
                    continue;
                }
                Err(e) => return Err(e),
            };
            stopped(cancel)?;
            let status = resp.status().as_u16();
            // (the range starts at the body's end: it was whole already)
            if status == 416 && have > 0 {
                return Ok(Got::Whole(have));
            }
            if status == 404 && mode.missing_ok {
                return Ok(Got::Missing);
            }
            if !(200..300).contains(&status) {
                if !busy(status) {
                    return Err(Error::Status { url: url.into(), status, tries: None, wait: None });
                }
                let after = retry_after(&resp);
                if let Some(s) = after.filter(|&s| Duration::from_secs(s) > MAX_RETRY_AFTER) {
                    return Err(Error::Status { url: url.into(), status, tries: Some(failures + 1), wait: Some(s) });
                }
                asked = after.map(Duration::from_secs);
                (last, last_status) = (format!("http status: {status}"), Some(status));
                continue;
            }
            if have > 0 && status != 206 {
                // (no ranges here: from the start again)
                sink.restart()?;
                have = 0;
            }
            let length = if matches!(method, Method::Head) { Some(0) } else { content_length(&resp) };
            let whole = length.map(|n| n + have);
            if let Some(progress) = &mut mode.progress {
                progress(have, whole);
            }
            stopped(cancel)?;
            let mut body = resp.into_body().into_reader();
            let mut buf = vec![0u8; 1 << 16];
            let cut = loop {
                match body.read(&mut buf) {
                    Ok(0) => break None,
                    Ok(n) => {
                        sink.put(&buf[..n])?;
                        have += n as u64;
                        if have > mode.limit {
                            return Err(Error::Network { url: url.into(), why: format!("the body passed {} bytes", mode.limit), tries: None });
                        }
                        if let Some(progress) = &mut mode.progress {
                            progress(have, whole);
                        }
                        stopped(cancel)?;
                    }
                    Err(e) => break Some(e.to_string()),
                }
            };
            stopped(cancel)?;
            match (cut, whole) {
                // (ended early without an error: a server that closed on us)
                (None, Some(w)) if have < w => last = format!("the connection closed at {have} of {w} bytes"),
                (None, _) => return Ok(Got::Whole(have)),
                (Some(e), _) => last = e,
            }
            last_status = None;
            // (a body of no stated length, decompressed on the way: no byte range to ask for the rest by)
            if !mode.file && length.is_none() {
                sink.restart()?;
                have = 0;
            }
        }
        Err(match last_status {
            Some(status) => Error::Status { url: url.into(), status, tries: Some(tries), wait: None },
            None => Error::Network { url: url.into(), why: last, tries: Some(tries) },
        })
    }

    /// The answer to `method` at `url`, whole.
    pub fn body(&self, url: &str, method: Method, retry: Retry) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.fetch_into(url, method, 0, retry, &mut out, Mode { limit: 1 << 32, ..Mode::default() })?;
        Ok(out)
    }

    /// The body of a GET, whole.
    pub fn get(&self, url: &str, retry: Retry) -> Result<Vec<u8>> {
        self.body(url, Method::Get, retry)
    }

    /// The body of a GET, or None where the server says there is nothing (404): a web map tile outside a source's
    /// coverage.
    pub fn get_or_missing(&self, url: &str, retry: Retry) -> Result<Option<Vec<u8>>> {
        let mut out = Vec::new();
        match self.fetch_into(url, Method::Get, 0, retry, &mut out, Mode { missing_ok: true, limit: 1 << 30, ..Mode::default() })? {
            Got::Whole(_) => Ok(Some(out)),
            Got::Missing => Ok(None),
        }
    }

    /// The answer to a form posted (Overpass's queries).
    pub fn post_form(&self, url: &str, fields: &[(&str, &str)], retry: Retry) -> Result<Vec<u8>> {
        self.body(url, Method::Form(fields), retry)
    }

    /// The answer to a JSON document posted (a STAC search).
    pub fn post_json(&self, url: &str, body: &str, retry: Retry) -> Result<Vec<u8>> {
        self.body(url, Method::Json(body), retry)
    }

    /// The length of what `url` holds (a HEAD's Content-Length), or None where the server says there is nothing
    /// (404): a tile of a worldwide grid that is all sea.
    pub fn length_or_missing(&self, url: &str, retry: Retry) -> Result<Option<u64>> {
        let mut wait = retry.first_wait;
        let mut asked = None;
        let mut last = String::new();
        let tries = retry.tries.max(1);
        for k in 0..tries {
            if k > 0 {
                pause(asked.take().map_or(wait, |a: Duration| a.max(wait)), None)?;
                wait *= 2;
            }
            match self.call(url, Method::Head, &[("Accept-Encoding", "identity")], retry.stall, None, None) {
                Ok(r) => match r.status().as_u16() {
                    200..=299 => return content_length(&r).map(Some).ok_or_else(|| Error::Network { url: url.into(), why: "no Content-Length".into(), tries: None }),
                    404 => return Ok(None),
                    s if busy(s) => {
                        asked = retry_after(&r).map(|s| Duration::from_secs(s).min(MAX_RETRY_AFTER));
                        last = format!("http status: {s}");
                    }
                    s => return Err(Error::Status { url: url.into(), status: s, tries: None, wait: None }),
                },
                Err(Error::Network { why, tries: Some(_), .. }) => last = why,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Network { url: url.into(), why: last, tries: Some(tries) })
    }

    /// Bytes a..=b of `url` (a block of a cloud-optimised GeoTIFF).
    pub fn get_range(&self, url: &str, a: u64, b: u64, retry: Retry) -> Result<Vec<u8>> {
        let want = b.saturating_sub(a) + 1;
        let mut wait = retry.first_wait;
        let mut asked = None;
        let mut last = String::new();
        let tries = retry.tries.max(1);
        for k in 0..tries {
            if k > 0 {
                pause(asked.take().map_or(wait, |a: Duration| a.max(wait)), None)?;
                wait *= 2;
            }
            match self.call(url, Method::Get, &[("Range", &format!("bytes={a}-{b}")), ("Accept-Encoding", "identity")], retry.stall, None, None) {
                Ok(mut r) => match r.status().as_u16() {
                    200..=299 => match r.body_mut().with_config().limit(want + 1).read_to_vec() {
                        Ok(v) if v.len() as u64 == want => return Ok(v),
                        Ok(v) => last = format!("{} bytes of {want}", v.len()),
                        Err(e) => last = e.to_string(),
                    },
                    s if busy(s) => {
                        asked = retry_after(&r).map(|s| Duration::from_secs(s).min(MAX_RETRY_AFTER));
                        last = format!("http status: {s}");
                    }
                    s => return Err(Error::Status { url: url.into(), status: s, tries: None, wait: None }),
                },
                Err(Error::Network { why, tries: Some(_), .. }) => last = why,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Network { url: url.into(), why: last, tries: Some(tries) })
    }

    /// `url` into the file `dest`: written beside it as `<dest>.part` (a part left by a run that died is gone on
    /// with), checked against the size and sha256 given, and moved in place when whole. A part that fails the check
    /// is removed (the next run starts over); `dest` is only ever replaced by a file that passed. Returns the size.
    pub fn download(&self, url: &str, dest: &Path, opts: Download) -> Result<u64> {
        self.download_with_notice(url, dest, opts, &mut |_, _, _| {})
    }

    /// Like [`Self::download`], telling the caller why a try ended, its number (from one) and the wait
    /// before the next. A final failure is returned directly.
    pub fn download_with_notice(&self, url: &str, dest: &Path, opts: Download, notice: RetryNotice) -> Result<u64> {
        // A refusal must leave even an oversized part untouched.
        if !matches!(self.rules, Rules::Open) {
            self.start(url, "GET")?;
        }
        let Download { retry, sha256, size, progress, cancel } = opts;
        stopped(cancel)?;
        let part = part_path(dest);
        if let Some(dir) = dest.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir).map_err(io_error(dir))?;
        }
        let mut file = std::fs::OpenOptions::new().create(true).read(true).write(true).truncate(false).open(&part).map_err(io_error(&part))?;
        let mut have = file.metadata().map_err(io_error(&part))?.len();
        if size.is_some_and(|s| have > s) {
            file.set_len(0).map_err(io_error(&part))?;
            have = 0;
        }
        // (a part gone on with is hashed from its start)
        let mut hash = sha256.map(|_| Sha256::new());
        if let Some(h) = hash.as_mut().filter(|_| have > 0) {
            file.seek(SeekFrom::Start(0)).map_err(io_error(&part))?;
            hash_reader(&mut (&file).take(have), h, &part, cancel)?;
        }
        file.seek(SeekFrom::End(0)).map_err(io_error(&part))?;
        let mut sink = FileSink { file, path: part.clone(), hash };
        let n = if have > 0 && size == Some(have) {
            // (whole already: a run that died between the last byte and the rename)
            if let Some(progress) = progress {
                progress(have, size);
            }
            have
        } else {
            let mode = Mode { file: true, missing_ok: false, limit: u64::MAX, progress, cancel, notice: Some(notice) };
            match self.watch(cancel, |c| c.fetch_into(url, Method::Get, have, retry, &mut sink, mode))? {
                Got::Whole(n) => n,
                Got::Missing => unreachable!("a download takes a 404 for an error"),
            }
        };
        stopped(cancel)?;
        let FileSink { file, hash, .. } = sink;
        file.sync_all().map_err(io_error(&part))?;
        drop(file);
        stopped(cancel)?;
        if let Some(expected) = size.filter(|&s| s != n) {
            std::fs::remove_file(&part).ok();
            return Err(Error::Size { url: url.into(), expected, got: n });
        }
        if let (Some(expected), Some(h)) = (sha256, hash) {
            let got = hex(&h.finalize());
            if !got.eq_ignore_ascii_case(expected.trim()) {
                std::fs::remove_file(&part).ok();
                return Err(Error::Hash { url: url.into(), expected: expected.trim().to_ascii_lowercase(), got });
            }
        }
        std::fs::rename(&part, dest).map_err(io_error(dest))?;
        Ok(n)
    }
}

/// `client().get`: the body of a GET, whole.
pub fn get(url: &str, retry: Retry) -> Result<Vec<u8>> {
    client().get(url, retry)
}

/// `client().get_or_missing`: the body of a GET, or None on a 404.
pub fn get_or_missing(url: &str, retry: Retry) -> Result<Option<Vec<u8>>> {
    client().get_or_missing(url, retry)
}

/// `client().post_form`.
pub fn post_form(url: &str, fields: &[(&str, &str)], retry: Retry) -> Result<Vec<u8>> {
    client().post_form(url, fields, retry)
}

/// `client().post_json`.
pub fn post_json(url: &str, body: &str, retry: Retry) -> Result<Vec<u8>> {
    client().post_json(url, body, retry)
}

/// `client().length_or_missing`: a HEAD's Content-Length, or None on a 404.
pub fn length_or_missing(url: &str, retry: Retry) -> Result<Option<u64>> {
    client().length_or_missing(url, retry)
}

/// `client().get_range`: bytes a..=b.
pub fn get_range(url: &str, a: u64, b: u64, retry: Retry) -> Result<Vec<u8>> {
    client().get_range(url, a, b, retry)
}

/// `client().download`: a file, resumed, checked, renamed into place.
pub fn download(url: &str, dest: &Path, opts: Download) -> Result<u64> {
    client().download(url, dest, opts)
}

/// `url` with `pairs` as its query, percent-encoded (a place search).
pub fn with_query(url: &str, pairs: &[(&str, &str)]) -> String {
    let mut out = url.to_string();
    for (i, (k, v)) in pairs.iter().enumerate() {
        out.push(if i == 0 && !url.contains('?') { '?' } else { '&' });
        out.push_str(&encode(k, false));
        out.push('=');
        out.push_str(&encode(v, false));
    }
    out
}

/// Percent-encoding of all but the unreserved characters (and `/` when `path`).
pub(crate) fn encode(s: &str, path: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') || (path && b == b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosts() {
        assert_eq!(host_of("https://HuggingFace.co/a/b"), "huggingface.co");
        assert_eq!(host_of("http://user@127.0.0.1:8080/x?y"), "127.0.0.1");
        assert_eq!(host_of("http://[::1]:80/"), "::1");
        assert!(is_loopback("127.0.0.1") && is_loopback("localhost") && is_loopback("::1") && !is_loopback("10.0.0.1"));
    }

    #[test]
    fn statuses() {
        assert!(busy(429) && busy(503) && busy(500) && busy(408) && busy(599));
        assert!(!busy(404) && !busy(400) && !busy(501) && !busy(505) && !busy(403));
    }

    #[test]
    fn dates() {
        assert_eq!(http_date("Sun, 06 Nov 1994 08:49:37 GMT"), Some(784111777));
        assert_eq!(http_date("Thu, 01 Jan 1970 00:00:00 GMT"), Some(0));
        assert_eq!(http_date("soon"), None);
    }

    #[test]
    fn queries() {
        assert_eq!(with_query("https://x.org/search", &[("q", "a b & c"), ("format", "json")]), "https://x.org/search?q=a%20b%20%26%20c&format=json");
        assert_eq!(with_query("https://x.org/s?a=1", &[("b", "é")]), "https://x.org/s?a=1&b=%C3%A9");
    }

    #[test]
    fn messages() {
        let e = Error::Status { url: "https://a.org/x".into(), status: 503, tries: Some(5), wait: None };
        assert_eq!(e.to_string(), "https://a.org/x: http status: 503 (5 tries)");
        let e = Error::Network { url: "https://a.org/x".into(), why: "timeout".into(), tries: None };
        assert_eq!(e.to_string(), "https://a.org/x: timeout");
        assert!(Error::Status { url: String::new(), status: 404, tries: None, wait: None }.is_missing());
    }
}
