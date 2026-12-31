//! Password verification compatible with the .NET `PasswordHasher`: `pbkdf2-sha256$iterations$salt$hash`
//! (salt and hash in Base64). Standard library only: SHA-256, HMAC and PBKDF2 are implemented here and tested
//! against published vectors. Salts and nonces come from the caller, which has the random numbers.
//!
//! A user that may also authenticate with SCRAM-SHA-256 has a `scram-sha-256$iterations$salt$storedKey$serverKey`
//! verifier instead.

const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

/// SHA-256 digest of `data`.
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for block in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for (i, word) in w.iter_mut().take(16).enumerate() {
            *word = u32::from_be_bytes([block[4 * i], block[4 * i + 1], block[4 * i + 2], block[4 * i + 3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = hh.wrapping_add(s1).wrapping_add(ch).wrapping_add(K[i]).wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (slot, v) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(v);
        }
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// HMAC-SHA256.
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&sha256(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner: Vec<u8> = block.iter().map(|b| b ^ 0x36).collect();
    inner.extend_from_slice(message);
    let inner_hash = sha256(&inner);
    let mut outer: Vec<u8> = block.iter().map(|b| b ^ 0x5c).collect();
    outer.extend_from_slice(&inner_hash);
    sha256(&outer)
}

/// PBKDF2-HMAC-SHA256 producing `out_len` bytes.
pub fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32, out_len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(out_len);
    let mut block_index: u32 = 1;
    while out.len() < out_len {
        let mut seed = salt.to_vec();
        seed.extend_from_slice(&block_index.to_be_bytes());
        let mut u = hmac_sha256(password, &seed);
        let mut t = u;
        for _ in 1..iterations {
            u = hmac_sha256(password, &u);
            for (acc, b) in t.iter_mut().zip(u.iter()) {
                *acc ^= b;
            }
        }
        out.extend_from_slice(&t);
        block_index += 1;
    }
    out.truncate(out_len);
    out
}

pub fn base64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            out.push(if i <= chunk.len() { ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char } else { '=' });
        }
    }
    out
}

fn base64_decode(text: &str) -> Option<Vec<u8>> {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let trimmed = text.trim_end_matches('=');
    if trimmed.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity(trimmed.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0;
    for ch in trimmed.bytes() {
        let v = ALPHABET.iter().position(|&a| a == ch)? as u32;
        buf = (buf << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Some(out)
}

/// Constant-time equality for equal-length slices.
pub fn equal_ct(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

struct Scram {
    iterations: u32,
    salt: Vec<u8>,
    stored_key: Vec<u8>,
    server_key: Vec<u8>,
}

fn parse_scram(stored: &str) -> Option<Scram> {
    let parts: Vec<&str> = stored.split('$').collect();
    let ["scram-sha-256", iterations, salt, stored_key, server_key] = parts[..] else { return None };
    let scram = Scram {
        iterations: iterations.parse().ok().filter(|i| *i >= 10_000)?,
        salt: base64_decode(salt)?,
        stored_key: base64_decode(stored_key)?,
        server_key: base64_decode(server_key)?,
    };
    (scram.stored_key.len() == 32 && scram.server_key.len() == 32).then_some(scram)
}

/// True when `stored` is a hash this module can check.
pub fn is_hash(stored: &str) -> bool {
    stored.starts_with("pbkdf2-sha256$") || parse_scram(stored).is_some()
}

pub const ITERATIONS: u32 = 210_000;

/// The line of a users file for `password`: PBKDF2, or with `scram` a verifier that also serves SCRAM-SHA-256.
pub fn hash(password: &str, salt: &[u8], scram: bool) -> String {
    let salted = pbkdf2_sha256(password.as_bytes(), salt, ITERATIONS, 32);
    let salt = base64_encode(salt);
    if !scram {
        return format!("pbkdf2-sha256${ITERATIONS}${salt}${}", base64_encode(&salted));
    }
    let stored_key = sha256(&hmac_sha256(&salted, b"Client Key"));
    let server_key = hmac_sha256(&salted, b"Server Key");
    format!("scram-sha-256${ITERATIONS}${salt}${}${}", base64_encode(&stored_key), base64_encode(&server_key))
}

/// The server side of one SCRAM-SHA-256 exchange (RFC 5802 and 7677).
pub struct ScramExchange {
    /// The name the client gave: proven only once `finish` has answered.
    pub user: String,
    /// The server's first message, to be sent to the client.
    pub challenge: String,
    bare: String,
    binding: String,
    nonce: String,
    keys: Option<(Vec<u8>, Vec<u8>)>,
}

impl ScramExchange {
    /// Reads the client's first message; None when it is not one. `secret` (random, the same for one run) makes the
    /// challenge of an unknown user look like any other; `nonce` is the server's part, random for each exchange.
    pub fn start<'a>(client_first: &[u8], stored: impl Fn(&str) -> Option<&'a str>, secret: &[u8], nonce: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(client_first).ok()?;
        let header = ["n,,", "y,,"].into_iter().find(|h| text.starts_with(h))?;
        let bare = &text[header.len()..];
        let mut fields = bare.split(',');
        let user = fields.next()?.strip_prefix("n=")?.replace("=2C", ",").replace("=3D", "=");
        let client_nonce = fields.next()?.strip_prefix("r=").filter(|n| !n.is_empty())?;
        let nonce = format!("{client_nonce}{}", base64_encode(nonce));
        let found = stored(&user).and_then(parse_scram);
        let (salt, iterations) = match &found {
            Some(s) => (s.salt.clone(), s.iterations),
            None => (hmac_sha256(secret, user.as_bytes())[..16].to_vec(), ITERATIONS),
        };
        Some(Self {
            challenge: format!("r={nonce},s={},i={iterations}", base64_encode(&salt)),
            user,
            bare: bare.to_string(),
            binding: base64_encode(header.as_bytes()),
            nonce,
            keys: found.map(|s| (s.stored_key, s.server_key)),
        })
    }

    /// The server's signature when the client's proof is right.
    pub fn finish(&self, client_final: &[u8]) -> Option<String> {
        let text = std::str::from_utf8(client_final).ok()?;
        let (without_proof, proof) = text.rsplit_once(",p=")?;
        let mut fields = without_proof.split(',');
        if fields.next()?.strip_prefix("c=")? != self.binding || fields.next()?.strip_prefix("r=")? != self.nonce {
            return None;
        }
        let proof = base64_decode(proof).filter(|p| p.len() == 32)?;
        let (stored_key, server_key) = self.keys.as_ref()?;
        let message = format!("{},{},{without_proof}", self.bare, self.challenge);
        let signature = hmac_sha256(stored_key, message.as_bytes());
        let client_key: Vec<u8> = proof.iter().zip(signature).map(|(p, s)| p ^ s).collect();
        equal_ct(&sha256(&client_key), stored_key).then(|| format!("v={}", base64_encode(&hmac_sha256(server_key, message.as_bytes()))))
    }
}

/// Checks a password against a stored `pbkdf2-sha256$iterations$salt$hash` string. Malformed hashes never verify.
pub fn verify(password: &str, stored: &str) -> bool {
    if password.is_empty() {
        return false;
    }
    if let Some(scram) = parse_scram(stored) {
        let salted = pbkdf2_sha256(password.as_bytes(), &scram.salt, scram.iterations, 32);
        return equal_ct(&sha256(&hmac_sha256(&salted, b"Client Key")), &scram.stored_key);
    }
    let parts: Vec<&str> = stored.split('$').collect();
    if parts.len() != 4 || parts[0] != "pbkdf2-sha256" {
        return false;
    }
    let Ok(iterations) = parts[1].parse::<u32>() else { return false };
    if iterations < 10_000 {
        return false;
    }
    let (Some(salt), Some(expected)) = (base64_decode(parts[2]), base64_decode(parts[3])) else { return false };
    if expected.is_empty() || expected.len() > 64 {
        return false;
    }
    let actual = pbkdf2_sha256(password.as_bytes(), &salt, iterations, expected.len());
    equal_ct(&actual, &expected)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn sha256_matches_published_vectors() {
        assert_eq!(hex(&sha256(b"abc")), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        assert_eq!(hex(&sha256(b"")), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    }

    #[test]
    fn hmac_sha256_matches_rfc4231_style_vector() {
        assert_eq!(
            hex(&hmac_sha256(b"key", b"The quick brown fox jumps over the lazy dog")),
            "f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"
        );
    }

    #[test]
    fn pbkdf2_matches_published_vector() {
        assert_eq!(
            hex(&pbkdf2_sha256(b"password", b"salt", 1, 32)),
            "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
        );
    }

    #[test]
    fn verify_accepts_the_right_password_and_rejects_others() {
        let salt = base64_encode_for_test(b"0123456789abcdef");
        let key = pbkdf2_sha256(b"s3cret", b"0123456789abcdef", 10_000, 32);
        let stored = format!("pbkdf2-sha256$10000${salt}${}", base64_encode_for_test(&key));
        assert!(verify("s3cret", &stored));
        assert!(!verify("wrong", &stored));
        assert!(!verify("", &stored));
        assert!(!verify("s3cret", "pbkdf2-sha256$5$xx$yy"));
        assert!(!verify("s3cret", "garbage"));
    }

    fn base64_encode_for_test(data: &[u8]) -> String {
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in data.chunks(3) {
            let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
            let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
            for i in 0..4 {
                if i <= chunk.len() {
                    out.push(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    #[test]
    fn verifies_a_hash_made_by_an_independent_pbkdf2_implementation() {
        // Generated with Python hashlib.pbkdf2_hmac('sha256', ..., 10000, 32), the same algorithm as .NET Rfc2898DeriveBytes.Pbkdf2.
        let stored = "pbkdf2-sha256$10000$MDEyMzQ1Njc4OWFiY2RlZg==$TI2grtvV1HW5nz2rBY4tctlrmOj5bZs0dw9j8NHpRRc=";
        assert!(verify("correct horse", stored));
        assert!(!verify("correct hors", stored));
    }
}
