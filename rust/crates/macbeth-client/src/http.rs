//! Just enough HTTP to administer a server (users, secrets): one request per connection.

use super::{ClientError, Result};
use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::time::Duration;

const MAX_REPLY: u64 = 4 * 1024 * 1024;

fn invalid(why: &str) -> ClientError {
    ClientError::Io(io::Error::new(io::ErrorKind::InvalidInput, why.to_string()))
}

/// Sends one request with the API key and returns the status and the body. `url` is `http://host:port`, or
/// `https://host:port` with the feature `tls` and the authority to trust in `ca_pem`.
pub fn http_request(url: &str, api_key: &str, method: &str, path: &str, body: Option<&str>, ca_pem: Option<&[u8]>) -> Result<(u16, String)> {
    let (secure, rest) = match url.split_once("://") {
        Some(("http", rest)) => (false, rest),
        Some(("https", rest)) => (true, rest),
        _ => return Err(invalid("the address starts with http:// or https://")),
    };
    let authority = rest.trim_end_matches('/');
    if authority.contains('/') || [authority, api_key, method, path].iter().any(|t| t.contains(['\r', '\n'])) {
        return Err(invalid("not an address of a server"));
    }
    let stream = TcpStream::connect(authority)?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;
    let body = body.unwrap_or("");
    // HTTP/1.0: the reply then ends with the connection and is never sent in pieces.
    let request = format!(
        "{method} {path} HTTP/1.0\r\nHost: {authority}\r\nX-Api-Key: {api_key}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let reply = if !secure {
        exchange(stream, &request)?
    } else {
        encrypted(stream, authority, &request, ca_pem)?
    };
    let text = String::from_utf8_lossy(&reply);
    let status = text.split(' ').nth(1).and_then(|s| s.parse().ok()).ok_or_else(|| invalid("that is not an HTTP server"))?;
    Ok((status, text.split_once("\r\n\r\n").map_or_else(String::new, |(_, body)| body.to_string())))
}

fn exchange(mut stream: impl Read + Write, request: &str) -> Result<Vec<u8>> {
    stream.write_all(request.as_bytes())?;
    stream.flush()?;
    let mut reply = Vec::new();
    match stream.take(MAX_REPLY).read_to_end(&mut reply) {
        Ok(_) => Ok(reply),
        // A TLS server that closes without saying so, after the whole reply.
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && !reply.is_empty() => Ok(reply),
        Err(e) => Err(e.into()),
    }
}

#[cfg(feature = "tls")]
fn encrypted(stream: TcpStream, authority: &str, request: &str, ca_pem: Option<&[u8]>) -> Result<Vec<u8>> {
    let ca = ca_pem.ok_or_else(|| invalid("https needs the authority to trust"))?;
    let host = authority.rsplit_once(':').map_or(authority, |(host, _)| host).trim_matches(['[', ']']);
    let name = rustls::pki_types::ServerName::try_from(host.to_string()).map_err(|_| invalid("not a server name"))?;
    let session = rustls::ClientConnection::new(super::tls_config(ca, None)?, name).map_err(|e| invalid(&e.to_string()))?;
    exchange(rustls::StreamOwned::new(session, stream), request)
}

#[cfg(not(feature = "tls"))]
fn encrypted(_: TcpStream, _: &str, _: &str, _: Option<&[u8]>) -> Result<Vec<u8>> {
    Err(invalid("https needs the feature tls"))
}

/// Quotes a text for JSON.
pub fn json_quote(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The text of every `"field":"…"` of a reply, in order.
pub fn json_strings(json: &str, field: &str) -> Vec<String> {
    let marker = format!("\"{field}\":\"");
    json.split(&marker)
        .skip(1)
        .map(|rest| {
            let mut out = String::new();
            let mut chars = rest.chars();
            while let Some(c) = chars.next() {
                match c {
                    '"' => break,
                    '\\' => match chars.next() {
                        Some('n') => out.push('\n'),
                        Some('t') => out.push('\t'),
                        Some('u') => {
                            let code: String = chars.by_ref().take(4).collect();
                            out.extend(u32::from_str_radix(&code, 16).ok().and_then(char::from_u32));
                        }
                        other => out.extend(other),
                    },
                    c => out.push(c),
                }
            }
            out
        })
        .collect()
}
