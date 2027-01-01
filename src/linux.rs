use std::io::ErrorKind;

use rustls::{AlertDescription, Error as TlsError};
use ureq::Error;
use ureq::unversioned::transport::{ConnectionDetails, Connector};

#[derive(Debug)]
pub(super) struct Handshake<C>(pub(super) C);

impl<C: Connector> Connector for Handshake<C> {
    type Out = C::Out;

    fn connect(&self, details: &ConnectionDetails, chained: Option<()>) -> Result<Option<Self::Out>, Error> {
        let result = self.0.connect(details, chained);
        if details.needs_tls() { result.map_err(handshake_error) } else { result }
    }
}

// rustls wraps certificate errors in io::Error. Only a drop before the request is safe to retry at once.
fn handshake_error(e: Error) -> Error {
    let Error::Io(io) = &e else { return e };
    if let Some(tls) = io.get_ref().and_then(|e| e.downcast_ref::<TlsError>()) {
        return Error::Rustls(tls.clone());
    }
    match io.kind() {
        ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset | ErrorKind::BrokenPipe => Error::Rustls(TlsError::HandshakeNotComplete),
        _ => e,
    }
}

pub(super) fn handshake(e: &Error) -> bool {
    matches!(e, Error::Rustls(TlsError::HandshakeNotComplete | TlsError::AlertReceived(AlertDescription::HandshakeFailure)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transient;

    #[test]
    fn refused_certificate_is_final() {
        let cert = TlsError::InvalidCertificate(rustls::CertificateError::UnknownIssuer);
        let wrapped = std::io::Error::new(ErrorKind::InvalidData, cert.clone());
        for e in [Error::Rustls(cert), handshake_error(wrapped.into())] {
            assert!(!handshake(&e) && !transient(&e));
            assert!(e.to_string().contains("certificate"));
        }
    }

    #[test]
    fn dropped_handshake_is_retried() {
        let alert = TlsError::AlertReceived(AlertDescription::HandshakeFailure);
        let wrapped = std::io::Error::new(ErrorKind::InvalidData, alert);
        assert!(handshake(&handshake_error(wrapped.into())));
        for kind in [ErrorKind::UnexpectedEof, ErrorKind::ConnectionReset, ErrorKind::BrokenPipe] {
            let e = handshake_error(Error::Io(kind.into()));
            assert!(handshake(&e) && transient(&e));
            assert!(!handshake(&Error::Io(kind.into())));
        }
    }
}
