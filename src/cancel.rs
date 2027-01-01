//! A socket shutdown on Windows can leave a read blocked until its timeout.
//! Check for cancellation below TLS so a slow read keeps its handshake and partial records.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use ureq::unversioned::transport::{Buffers, ConnectionDetails, Connector, ConnectProxyConnector, NextTimeout, TcpConnector, Transport};
#[cfg(target_os = "linux")]
use ureq::unversioned::transport::RustlsConnector as TlsConnector;
#[cfg(not(target_os = "linux"))]
use ureq::unversioned::transport::NativeTlsConnector as TlsConnector;

use crate::{Client, Error, Response, Result, agent, stopped};

const POLL: Duration = Duration::from_millis(50);

// DNS and TCP connect cannot be interrupted by shutting down a socket. Both have a stall limit.
pub(super) fn connect(flag: &AtomicBool, call: impl FnOnce() -> Result<Response, ureq::Error> + Send + 'static) -> Result<Response, ureq::Error> {
    let (tx, rx) = mpsc::channel();
    thread::Builder::new().spawn(move || { let _ = tx.send(call()); })?;
    while !flag.load(Ordering::Relaxed) {
        match rx.recv_timeout(POLL) {
            Ok(r) => return r,
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Err(ureq::Error::ConnectionFailed),
        }
    }
    Err(ureq::Error::Io(std::io::ErrorKind::Interrupted.into()))
}

#[derive(Debug)]
struct Interrupt(Arc<AtomicBool>);

#[derive(Debug)]
struct Socket<T>(T, Arc<AtomicBool>);

impl<T: Transport> Connector<T> for Interrupt {
    type Out = Socket<T>;
    fn connect(&self, _: &ConnectionDetails, transport: Option<T>) -> Result<Option<Self::Out>, ureq::Error> {
        Ok(transport.map(|t| Socket(t, self.0.clone())))
    }
}

impl<T: Transport> Transport for Socket<T> {
    fn buffers(&mut self) -> &mut dyn Buffers { self.0.buffers() }
    fn transmit_output(&mut self, n: usize, timeout: NextTimeout) -> Result<(), ureq::Error> { self.0.transmit_output(n, timeout) }
    fn is_open(&mut self) -> bool { self.0.is_open() }
    fn is_tls(&self) -> bool { self.0.is_tls() }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> {
        let start = Instant::now();
        let mut timeout = timeout.for_read();
        let limit = *timeout.after;
        let mut left = limit;
        while !self.1.load(Ordering::Relaxed) {
            if left.is_zero() {
                return Err(ureq::Error::Timeout(timeout.reason));
            }
            timeout.after = left.min(POLL).into();
            match self.0.await_input(timeout) {
                Err(ureq::Error::Timeout(_)) => left = limit.saturating_sub(start.elapsed()),
                result => return result,
            }
        }
        Err(ureq::Error::Io(std::io::ErrorKind::ConnectionAborted.into()))
    }
}

impl Client {
    pub(super) fn watch<T>(&self, cancel: Option<&AtomicBool>, run: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        let Some(flag) = cancel else { return run(self) };
        stopped(cancel)?;
        // Shutdown affects every connection in a pool. Give this download its own two pools.
        let stop = Arc::new(AtomicBool::new(false));
        let private = |a: &ureq::Agent| {
            let connector = ().chain(ConnectProxyConnector::default()).chain(TcpConnector::default())
                .chain(Interrupt(stop.clone())).chain(TlsConnector::default());
            agent(a.config().clone(), connector)
        };
        let client = Self { rules: self.rules.clone(), direct: private(&self.direct), outward: private(&self.outward), hf_token: self.hf_token.clone() };
        thread::scope(|scope| {
            let (done, rx) = mpsc::channel::<()>();
            let signal = stop.clone();
            scope.spawn(move || {
                while let Err(RecvTimeoutError::Timeout) = rx.recv_timeout(POLL) {
                    if flag.load(Ordering::Relaxed) {
                        signal.store(true, Ordering::Relaxed);
                        break;
                    }
                }
            });
            let result = run(&client);
            drop(done);
            if flag.load(Ordering::Relaxed) {
                stop.store(true, Ordering::Relaxed);
                client.direct.shutdown();
                client.outward.shutdown();
                return Err(Error::Cancelled);
            }
            result
        })
    }
}
