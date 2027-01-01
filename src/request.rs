//! The checks, routing and headers shared by every request.

use std::io::{self, Read};
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use ureq::http::Uri;
use ureq::{Proxy, RequestBuilder};

use crate::{Client, Error, Method, Response, Result, header, hf, is_loopback, send, transient};

#[cfg(test)]
mod tests;

/// Closed clients may still reach this computer. Only open clients follow redirects.
#[derive(Clone, Debug, Default)]
pub enum Rules {
    #[default]
    Open,
    /// Host names or URLs. Only the host matters, without case or port.
    Closed { allow: Vec<String> },
    /// Exactly localhost, 127.0.0.1 and ::1.
    LocalOnly,
}

fn host(uri: &Uri) -> &str {
    uri.host().unwrap_or_default().trim_start_matches('[').trim_end_matches(']')
}

impl Rules {
    fn check(&self, uri: &Uri, proxy: bool) -> Result<()> {
        let name = host(uri).to_ascii_lowercase();
        if matches!(self, Self::Open) || matches!(name.as_str(), "localhost" | "127.0.0.1" | "::1") {
            return Ok(());
        }
        if let Self::Closed { allow } = self
            && !name.is_empty() && allow.iter().any(|entry| entry.parse::<Uri>().is_ok_and(|u| host(&u).eq_ignore_ascii_case(&name))) {
            return Ok(());
        }
        Err(Error::Refused { host: if name.is_empty() { "<unreadable>".into() } else { name }, proxy })
    }
}

pub(super) fn proxy(system: bool) -> Option<Proxy> {
    choose_proxy(system, |k| std::env::var(k).ok(), Proxy::try_from_env)
}

fn choose_proxy(system: bool, env: impl Fn(&str) -> Option<String>, discover: impl FnOnce() -> Option<Proxy>) -> Option<Proxy> {
    if system {
        return discover();
    }
    // try_from_env falls through to the registry for both the proxy and its exclusions.
    let vars = ["ALL_PROXY", "all_proxy", "HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"];
    let proxy = vars.iter().find_map(|var| Proxy::new(&env(var)?).ok())?;
    // Let ureq parse NO_PROXY and handle unsupported protocols as environment settings.
    if env("NO_PROXY").or_else(|| env("no_proxy")).is_some()
        || !matches!(proxy.protocol(), ureq::ProxyProtocol::Http | ureq::ProxyProtocol::Https) {
        return discover();
    }
    Some(proxy)
}

/// One exchange, including the time spent reading its body.
pub struct Request<'a> {
    pub method: Method<'a>,
    pub headers: &'a [(&'a str, &'a str)],
    /// Whole request, by default 30 minutes.
    pub total: Duration,
    /// Longest wait for a read, by default 60 seconds.
    pub stall: Duration,
}

impl Default for Request<'_> {
    fn default() -> Self {
        Self { method: Method::Get, headers: &[], total: Duration::from_secs(1800), stall: Duration::from_secs(60) }
    }
}

/// An HTTP answer, including a redirect or an error status.
#[derive(Debug)]
pub struct Reply(Response);

impl Reply {
    pub fn status(&self) -> u16 {
        self.0.status().as_u16()
    }

    /// The first text value of a header, by name without case.
    pub fn header(&self, name: &str) -> Option<&str> {
        header(&self.0, name)
    }

    /// All header values, including repeated and non-text ones.
    pub fn headers(&self) -> impl Iterator<Item = (&str, &[u8])> {
        self.0.headers().iter().map(|(k, v)| (k.as_str(), v.as_bytes()))
    }

    pub fn into_reader(self) -> impl Read {
        self.0.into_body().into_reader()
    }

    /// Fail if the decoded body exceeds `limit` bytes.
    pub fn into_bytes(self, limit: u64) -> io::Result<Vec<u8>> {
        self.0.into_body().into_with_config().limit(limit).read_to_vec().map_err(ureq::Error::into_io)
    }
}

impl Method<'_> {
    fn name(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            _ => "POST",
        }
    }
}

/// A malformed port can be part of a password. Never echo an unreadable address.
fn journal(uri: &Uri) -> Option<String> {
    let authority = uri.authority()?.as_str().rsplit('@').next()?;
    if uri.port_u16().is_none() && authority.rsplit(']').next()?.contains(':') {
        return None;
    }
    let port = uri.port_u16().map_or(String::new(), |n| format!(":{n}"));
    Some(format!("{}://{}{port}{}", uri.scheme_str()?, uri.host()?, uri.path()))
}

// ureq stops reading at Content-Length, and needs an error if EOF comes before it.
struct Upload<'a> {
    body: &'a mut dyn Read,
    left: u64,
}

impl Upload<'_> {
    fn check_end(&mut self) -> io::Result<()> {
        if self.body.read(&mut [0])? != 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "upload longer than Content-Length"));
        }
        Ok(())
    }
}

impl Read for Upload<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.left == 0 || buf.is_empty() {
            return Ok(0);
        }
        let limit = self.left.min(buf.len() as u64) as usize;
        let n = self.body.read(&mut buf[..limit])?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "upload shorter than Content-Length"));
        }
        self.left -= n as u64;
        if self.left == 0 {
            self.check_end()?;
        }
        Ok(n)
    }
}

fn prepare<B>(rq: RequestBuilder<B>, headers: &[(&str, &str)], auth: Option<&str>, stall: Duration, wait: Duration, total: Option<Duration>) -> RequestBuilder<B> {
    let mut rq = rq.config().timeout_global(total).timeout_per_read(Some(stall)).timeout_recv_response(Some(wait)).build();
    for &(k, v) in headers {
        rq = rq.header(k, v);
    }
    if let Some(value) = auth {
        rq = rq.header("Authorization", value);
    }
    rq
}

impl Client {
    /// Send once, without retrying or following a redirect. Every HTTP status is an answer.
    pub fn send_once(&self, url: &str, request: Request) -> Result<Reply> {
        self.call(url, request.method, request.headers, request.stall, Some(request.total), None).map(Reply)
    }

    /// POST exactly `size` bytes, once. Uses the headers and time limits of `request`, ignoring its method.
    /// The reader must reach EOF after the last byte. An early refusal can leave it unread.
    pub fn send_reader(&self, url: &str, content_type: &str, body: &mut dyn Read, size: u64, request: Request) -> Result<Reply> {
        let (uri, agent) = self.start(url, "POST")?;
        let Request { headers, total, stall, .. } = request;
        let error = |why: String| Error::Network { url: url.into(), why, tries: None };
        for (name, _) in headers {
            if ["content-length", "transfer-encoding", "content-type", "expect"].iter().any(|k| name.eq_ignore_ascii_case(k)) {
                return Err(error(format!("send_reader sets {name}")));
            }
        }
        let auth = self.authorization(url, headers)?;
        let mut upload = Upload { body, left: size };
        if size == 0 {
            upload.check_end().map_err(|e| error(e.to_string()))?;
        }
        self.log_request("POST", &uri);
        let mut rq = prepare(agent.post(uri), headers, auth.as_deref(), stall, total, Some(total))
            .header("Content-Type", content_type).header("Content-Length", size)
            .config().timeout_per_write(Some(stall)).build();
        if size > 0 {
            // Give the server a chance to refuse before writing into a closed socket.
            let wait = Duration::from_millis(200).min(stall / 2).min(total / 4);
            rq = rq.header("Expect", "100-continue").config().timeout_await_100(Some(wait)).build();
        }
        rq.send(ureq::SendBody::from_reader(&mut upload)).map(Reply).map_err(|e| error(e.to_string()))
    }

    fn authorization(&self, url: &str, headers: &[(&str, &str)]) -> Result<Option<String>> {
        let Some(token) = &self.hf_token else { return Ok(None) };
        if !hf::takes_token(url) || headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("authorization")) {
            return Ok(None);
        }
        // ureq-proto dumps the entire request before TLS, even sensitive headers.
        if log::log_enabled!(target: "ureq_proto::util", log::Level::Trace) {
            return Err(Error::Network { url: url.into(), why: "turn off ureq_proto trace logging before sending the Hugging Face token".into(), tries: None });
        }
        Ok(Some(format!("Bearer {}", token.trim())))
    }

    fn log_request(&self, method: &str, uri: &Uri) {
        let level = if is_loopback(host(uri)) { log::Level::Debug } else { log::Level::Info };
        if log::log_enabled!(level) {
            let address = journal(uri).filter(|s| !self.hf_token.as_ref().is_some_and(|t| s.contains(t.trim())));
            log::log!(level, "{method} {}", address.as_deref().unwrap_or("<redacted>"));
        }
    }

    fn route(&self, uri: &Uri) -> Result<&ureq::Agent> {
        self.rules.check(uri, false)?;
        if is_loopback(host(uri)) {
            return Ok(&self.direct);
        }
        if let Some(proxy) = self.outward.config().proxy().filter(|p| !p.is_no_proxy(uri)) {
            self.rules.check(proxy.uri(), true)?;
        }
        Ok(&self.outward)
    }

    pub(super) fn start(&self, url: &str, method: &str) -> Result<(Uri, &ureq::Agent)> {
        let uri = url.parse::<Uri>().map_err(|_| {
            if matches!(self.rules, Rules::Open) {
                log::info!("{method} <unreadable>");
                Error::Network { url: url.into(), why: "unreadable address".into(), tries: None }
            } else {
                Error::Refused { host: "<unreadable>".into(), proxy: false }
            }
        })?;
        let agent = self.route(&uri)?;
        Ok((uri, agent))
    }

    /// A total budget is for a single exchange. Downloads and queries have a stall limit and can retry.
    pub(super) fn call(&self, url: &str, mut method: Method, headers: &[(&str, &str)], stall: Duration, total: Option<Duration>, cancel: Option<&AtomicBool>) -> Result<Response> {
        let network = |e: ureq::Error| Error::Network { url: url.into(), why: e.to_string(), tries: transient(&e).then_some(1) };
        let (mut uri, mut agent) = self.start(url, method.name())?;
        let mut auth = self.authorization(url, headers)?;
        let mut redirects = 0;
        loop {
            // Overpass and STAC searches can take minutes to start.
            let wait = total.unwrap_or_else(|| match method {
                Method::Form(_) => stall.max(Duration::from_secs(240)),
                Method::Json(_) => stall.max(Duration::from_secs(120)),
                _ => stall,
            });
            let once = || {
                if crate::stopped(cancel).is_err() {
                    return Err(ureq::Error::Io(io::ErrorKind::Interrupted.into()));
                }
                self.log_request(method.name(), &uri);
                let auth = auth.as_deref();
                let post = || prepare(agent.post(uri.clone()), headers, auth, stall, wait, total);
                match method {
                    Method::Get => {
                        let rq = prepare(agent.get(uri.clone()), headers, auth, stall, wait, total);
                        if let Some(flag) = cancel {
                            let connect = agent.config().timeouts().connect.unwrap_or(stall).min(stall);
                            let rq = rq.config().timeout_resolve(Some(stall)).timeout_connect(Some(connect)).timeout_send_request(Some(stall)).build();
                            crate::cancel::connect(flag, move || rq.call())
                        } else {
                            rq.call()
                        }
                    }
                    Method::Head => prepare(agent.head(uri.clone()), headers, auth, stall, wait, total).call(),
                    Method::Form(fields) => post().send_form(fields.iter().copied()),
                    Method::Json(body) => post().header("Content-Type", "application/json").send(body),
                    Method::Bytes { content_type, body } => post().header("Content-Type", content_type).send(body),
                }
            };
            let response = if total.is_some() { once() } else { send(once) }.map_err(network)?;
            let status = response.status().as_u16();
            if total.is_some() || !matches!(self.rules, Rules::Open) || !matches!(status, 301..=303 | 307 | 308) {
                return Ok(response);
            }
            if redirects == 10 {
                return Err(network(ureq::Error::TooManyRedirects));
            }
            redirects += 1;
            if !matches!(method, Method::Get | Method::Head) {
                if matches!(status, 307 | 308) {
                    return Err(network(ureq::Error::RedirectFailed));
                }
                method = Method::Get;
            }
            uri = header(&response, "location").and_then(|location| redirect(&uri, location)).ok_or_else(|| network(ureq::Error::RedirectFailed))?;
            agent = self.route(&uri)?;
            // (Hugging Face sends some files of a gated repository on to another address of its own)
            if auth.is_some() && !hf::takes_token(&uri.to_string()) {
                auth = None;
            }
        }
    }
}

/// A Location may replace the whole address, its authority, or just part of its path.
fn redirect(base: &Uri, location: &str) -> Option<Uri> {
    if location.starts_with("//") {
        return format!("{}:{location}", base.scheme_str()?).parse().ok();
    }
    if let Ok(uri) = location.parse::<Uri>() && uri.scheme().is_some() {
        return Some(uri);
    }
    let (path, suffix) = location.split_at(location.find(['?', '#']).unwrap_or(location.len()));
    let path = if path.is_empty() {
        base.path().to_string()
    } else if path.starts_with('/') {
        path.to_string()
    } else {
        let mut parts: Vec<_> = base.path().split('/').collect();
        parts.pop();
        for part in path.split('/') {
            match part {
                "." => {}
                ".." if parts.len() > 1 => { parts.pop(); }
                ".." => return None,
                _ => parts.push(part),
            }
        }
        parts.join("/")
    };
    let mut parts = base.clone().into_parts();
    parts.path_and_query = Some(format!("{path}{suffix}").parse().ok()?);
    Uri::from_parts(parts).ok()
}
