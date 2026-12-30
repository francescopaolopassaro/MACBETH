//! TLS for the MQTT listener, built on rustls with the ring provider.
//! rustls is a state machine over bytes, so reads and writes share one `ServerConnection` behind a lock.
//! The reading thread never holds that lock while it waits for bytes from the socket.

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection};
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::{Arc, Mutex};

fn other(message: impl ToString) -> io::Error {
    io::Error::other(message.to_string())
}

/// Builds a server configuration from PEM certificate chain and PEM private key (TLS 1.2 and 1.3).
/// Client certificates are optional: pass a client CA bundle to require them (see `load_config_with_client_ca`).
// rustls marks the default ring provider constructor as deprecated because it lacks post-quantum key exchange.
// It is pinned here on purpose, so the build does not depend on a process-wide provider being installed.
/// With a client CA bundle, clients must present a certificate signed by one of its
/// authorities (mutual TLS); a client without one fails the handshake.
#[allow(deprecated)]
pub fn load_config_with_client_ca(cert_pem: &[u8], key_pem: &[u8], client_ca_pem: Option<&[u8]>) -> io::Result<Arc<ServerConfig>> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<_, _>>()
        .map_err(other)?;
    if certs.is_empty() {
        return Err(other("certificate file contains no certificate"));
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(other)?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(other)?;
    let config = match client_ca_pem {
        None => builder.with_no_client_auth().with_single_cert(certs, key).map_err(other)?,
        Some(ca_pem) => {
            let mut roots = rustls::RootCertStore::empty();
            for ca in CertificateDer::pem_slice_iter(ca_pem) {
                roots.add(ca.map_err(other)?).map_err(other)?;
            }
            if roots.is_empty() {
                return Err(other("client CA file contains no certificate"));
            }
            let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(other)?;
            builder.with_client_cert_verifier(verifier).with_single_cert(certs, key).map_err(other)?
        }
    };
    Ok(Arc::new(config))
}

/// A client that trusts only the authorities of `ca_pem`, for the connection to a database.
#[allow(deprecated)]
pub fn client_config(ca_pem: &[u8]) -> io::Result<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    for ca in CertificateDer::pem_slice_iter(ca_pem) {
        roots.add(ca.map_err(other)?).map_err(other)?;
    }
    if roots.is_empty() {
        return Err(other("the authority file contains no certificate"));
    }
    Ok(rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(other)?
        .with_root_certificates(roots)
        .with_no_client_auth())
}

/// One TLS connection: the rustls state and the socket used to write its output.
pub struct Link {
    conn: Mutex<ServerConnection>,
    write_socket: Mutex<TcpStream>,
}

impl Link {
    pub fn new(config: Arc<ServerConfig>, write_socket: TcpStream) -> io::Result<Self> {
        let conn = ServerConnection::new(config).map_err(other)?;
        Ok(Self { conn: Mutex::new(conn), write_socket: Mutex::new(write_socket) })
    }

    /// Sends whatever rustls has ready (handshake messages, encrypted application data).
    fn flush(&self, conn: &mut ServerConnection) -> io::Result<()> {
        let mut socket = self.write_socket.lock().unwrap();
        while conn.wants_write() {
            conn.write_tls(&mut *socket)?;
        }
        socket.flush()
    }

    /// Encrypts and sends application bytes.
    pub fn write_plain(&self, bytes: &[u8]) -> io::Result<()> {
        let mut conn = self.conn.lock().unwrap();
        // A piece at a time: rustls holds only a limited amount of unsent data.
        for piece in bytes.chunks(16 * 1024) {
            conn.writer().write_all(piece)?;
            self.flush(&mut conn)?;
        }
        Ok(())
    }
}

/// Reader over a TLS link: yields decrypted bytes, reading the socket only when rustls needs more input.
pub struct LinkReader {
    link: Arc<Link>,
    read_socket: TcpStream,
    /// Bytes from the socket that rustls has not taken yet: it accepts a limited amount at a time.
    pending: Vec<u8>,
}

impl LinkReader {
    pub fn new(link: Arc<Link>, read_socket: TcpStream) -> Self {
        Self { link, read_socket, pending: Vec::new() }
    }

    /// Limits how long a read waits for bytes from the client (the handshake included).
    pub fn set_read_timeout(&self, limit: Option<std::time::Duration>) -> io::Result<()> {
        self.read_socket.set_read_timeout(limit)
    }
}

impl Read for LinkReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            {
                let mut conn = self.link.conn.lock().unwrap();
                match conn.reader().read(out) {
                    Ok(n) => return Ok(n),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => return Err(e),
                }
            }
            if self.pending.is_empty() {
                let mut buf = [0u8; 16 * 1024];
                let n = self.read_socket.read(&mut buf)?;
                if n == 0 {
                    return Ok(0);
                }
                self.pending.extend_from_slice(&buf[..n]);
            }
            let mut conn = self.link.conn.lock().unwrap();
            let mut rest = &self.pending[..];
            let taken = conn.read_tls(&mut rest)?;
            self.pending.drain(..taken);
            conn.process_new_packets().map_err(other)?;
            self.link.flush(&mut conn)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mqtt::{read_packet, serve};
    use crate::State;
    use macbeth_log::{groups::Groups, Log, DEFAULT_SEGMENT_BYTES};
    use rustls::pki_types::ServerName;
    use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};
    use std::time::Duration;

    // Fixed test PKI (tests/fixtures/tls, valid until 2050): one CA, a localhost server certificate and a client certificate.
    const CA: &[u8] = include_bytes!("../../../../tests/fixtures/tls/ca.pem");
    const SERVER_CERT: &[u8] = include_bytes!("../../../../tests/fixtures/tls/server.pem");
    const SERVER_KEY: &[u8] = include_bytes!("../../../../tests/fixtures/tls/server-key.pem");
    const CLIENT_CERT: &[u8] = include_bytes!("../../../../tests/fixtures/tls/client.pem");
    const CLIENT_KEY: &[u8] = include_bytes!("../../../../tests/fixtures/tls/client-key.pem");

    fn connect_bytes(client_id: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend(4u16.to_be_bytes());
        body.extend(b"MQTT");
        body.extend([4, 0x02, 0x00, 0x3C]);
        body.extend((client_id.len() as u16).to_be_bytes());
        body.extend(client_id.as_bytes());
        let mut c = vec![0x10, body.len() as u8];
        c.extend(body);
        c
    }

    fn roots() -> RootCertStore {
        let mut roots = RootCertStore::empty();
        for ca in CertificateDer::pem_slice_iter(CA) {
            roots.add(ca.unwrap()).unwrap();
        }
        roots
    }

    fn test_state(name: &str) -> (std::path::PathBuf, Arc<State>) {
        let dir = std::env::temp_dir().join(format!("macbeth-mqtt-tls-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let state = Arc::new(State::new(Log::open(dir.join("data"), DEFAULT_SEGMENT_BYTES).unwrap(), Groups::open(dir.join("g")).unwrap()));
        (dir, state)
    }

    #[test]
    #[allow(deprecated)]
    fn a_reply_larger_than_the_tls_buffer_arrives_whole() {
        let server_config = load_config_with_client_ca(SERVER_CERT, SERVER_KEY, None).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let sent: Vec<u8> = (0..700_000u32).map(|i| (i % 251) as u8).collect();
        let reply = sent.clone();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let link = Arc::new(Link::new(server_config, stream.try_clone().unwrap()).unwrap());
            let mut reader = LinkReader::new(Arc::clone(&link), stream);
            let mut ask = [0u8; 1];
            reader.read_exact(&mut ask).unwrap();
            link.write_plain(&reply).unwrap();
        });
        let client_config = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots())
            .with_no_client_auth();
        let tcp = TcpStream::connect(addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let conn = ClientConnection::new(Arc::new(client_config), ServerName::try_from("localhost").unwrap()).unwrap();
        let mut tls = StreamOwned::new(conn, tcp);
        tls.write_all(b"?").unwrap();
        let mut got = vec![0; sent.len()];
        tls.read_exact(&mut got).unwrap();
        assert!(got == sent);
        server.join().unwrap();
    }

    #[test]
    #[allow(deprecated)]
    fn a_request_larger_than_the_tls_buffers_arrives_whole() {
        let server_config = load_config_with_client_ca(SERVER_CERT, SERVER_KEY, None).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let sent: Vec<u8> = (0..700_000u32).map(|i| (i % 251) as u8).collect();
        let expected = sent.clone();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let link = Arc::new(Link::new(server_config, stream.try_clone().unwrap()).unwrap());
            let mut reader = LinkReader::new(Arc::clone(&link), stream);
            let mut got = vec![0; expected.len()];
            reader.read_exact(&mut got).unwrap();
            assert!(got == expected);
            link.write_plain(b"!").unwrap();
        });
        let client_config = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots())
            .with_no_client_auth();
        let tcp = TcpStream::connect(addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let conn = ClientConnection::new(Arc::new(client_config), ServerName::try_from("localhost").unwrap()).unwrap();
        let mut tls = StreamOwned::new(conn, tcp);
        tls.write_all(&sent).unwrap();
        tls.flush().unwrap();
        let mut done = [0u8; 1];
        tls.read_exact(&mut done).unwrap();
        server.join().unwrap();
    }

    #[test]
    #[allow(deprecated)]
    fn mqtt_connect_over_tls_gets_connack() {
        let server_config = load_config_with_client_ca(SERVER_CERT, SERVER_KEY, None).unwrap();
        let (dir, state) = test_state("plain");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || serve(listener, state, None, Some(server_config), None));

        let client_config = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots())
            .with_no_client_auth();
        let tcp = TcpStream::connect(addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let conn = ClientConnection::new(Arc::new(client_config), ServerName::try_from("localhost").unwrap()).unwrap();
        let mut tls = StreamOwned::new(conn, tcp);
        tls.write_all(&connect_bytes("tls")).unwrap();
        let ack = read_packet(&mut tls).unwrap();
        assert_eq!(ack.kind, 2);
        assert_eq!(ack.body, vec![0, 0], "CONNACK over TLS");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Mutual TLS: a client with a certificate from the configured CA gets CONNACK; one without is refused at the handshake.
    #[test]
    #[allow(deprecated)]
    fn client_certificate_is_required_when_a_client_ca_is_configured() {
        let server_config = load_config_with_client_ca(SERVER_CERT, SERVER_KEY, Some(CA)).unwrap();
        let (dir, state) = test_state("mtls");
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || serve(listener, state, None, Some(server_config), None));

        // With a certificate from the CA: CONNACK.
        let client_key = rustls::pki_types::PrivateKeyDer::from_pem_slice(CLIENT_KEY).unwrap();
        let client_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(CLIENT_CERT).collect::<Result<_, _>>().unwrap();
        let with_cert = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots())
            .with_client_auth_cert(client_certs, client_key)
            .unwrap();
        let tcp = TcpStream::connect(addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let conn = ClientConnection::new(Arc::new(with_cert), ServerName::try_from("localhost").unwrap()).unwrap();
        let mut tls = StreamOwned::new(conn, tcp);
        tls.write_all(&connect_bytes("mtl")).unwrap();
        let ack = read_packet(&mut tls).unwrap();
        assert_eq!((ack.kind, ack.body.clone()), (2, vec![0, 0]), "CONNACK with a valid client certificate");

        // Without a certificate: the handshake is refused, so no MQTT packet comes back.
        let without = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots())
            .with_no_client_auth();
        let tcp = TcpStream::connect(addr).unwrap();
        tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let conn = ClientConnection::new(Arc::new(without), ServerName::try_from("localhost").unwrap()).unwrap();
        let mut tls = StreamOwned::new(conn, tcp);
        let refused = tls.write_all(&connect_bytes("no-cert")).and_then(|_| tls.flush()).is_err() || read_packet(&mut tls).is_err();
        assert!(refused, "no CONNACK without a client certificate");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
