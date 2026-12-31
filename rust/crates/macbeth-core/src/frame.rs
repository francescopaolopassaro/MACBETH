//! Storage record frame, identical to the .NET `PartitionLog` format (little-endian):
//!
//! ```text
//! i32 bodyLength | u32 crc32c(body) | body
//! body = i64 offset | i64 timestampMs | i32 keyLength (-1 = none) | key | u16 topicLength | topic | payload
//! ```

use crate::crc::crc32c;
use crate::topic::is_valid_topic_name;

const HEADER_LEN: usize = 8;
const MIN_BODY_LEN: usize = 8 + 8 + 4 + 2;

/// A message as the engines see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub topic: String,
    pub payload: Vec<u8>,
    pub timestamp_ms: i64,
    pub key: Option<String>,
    /// What travels with an MQTT 5 message, as the MQTT server encodes it; empty for everything else.
    pub properties: Vec<u8>,
}

impl Envelope {
    pub fn new(topic: impl Into<String>, payload: impl Into<Vec<u8>>, timestamp_ms: i64) -> Self {
        Self { topic: topic.into(), payload: payload.into(), timestamp_ms, key: None, properties: Vec::new() }
    }

    pub fn with_key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }
}

/// A record read from a log: the envelope and the offset assigned by the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub offset: i64,
    pub envelope: Envelope,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    InvalidTopic,
    TopicTooLong,
    TooLarge,
    Truncated,
    BadChecksum,
    Malformed(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::InvalidTopic => write!(f, "topic must be a concrete topic name"),
            Error::TopicTooLong => write!(f, "topic exceeds 65535 bytes"),
            Error::TooLarge => write!(f, "record body exceeds the 16 MiB limit"),
            Error::Truncated => write!(f, "frame is truncated"),
            Error::BadChecksum => write!(f, "checksum mismatch"),
            Error::Malformed(what) => write!(f, "malformed frame: {what}"),
        }
    }
}

impl std::error::Error for Error {}

const MAX_BODY_LEN: usize = 16 * 1024 * 1024;

/// In place of the key length: the MQTT 5 properties come first, then the key. Records without them are as before.
const HAS_PROPERTIES: i32 = -2;

/// Encodes one record into a complete frame.
pub fn encode_frame(offset: i64, envelope: &Envelope) -> Result<Vec<u8>, Error> {
    if !is_valid_topic_name(&envelope.topic) {
        return Err(Error::InvalidTopic);
    }
    let topic = envelope.topic.as_bytes();
    if topic.len() > u16::MAX as usize {
        return Err(Error::TopicTooLong);
    }
    let key = envelope.key.as_ref().map(|k| k.as_bytes());
    let key_len = key.map_or(0, |k| k.len());
    let properties = &envelope.properties;
    let extra = if properties.is_empty() { 0 } else { 8 + properties.len() };
    let body_len = MIN_BODY_LEN + extra + key_len + topic.len() + envelope.payload.len();
    if body_len > MAX_BODY_LEN {
        return Err(Error::TooLarge);
    }

    let mut body = Vec::with_capacity(body_len);
    body.extend_from_slice(&offset.to_le_bytes());
    body.extend_from_slice(&envelope.timestamp_ms.to_le_bytes());
    if !properties.is_empty() {
        body.extend_from_slice(&HAS_PROPERTIES.to_le_bytes());
        body.extend_from_slice(&(properties.len() as i32).to_le_bytes());
        body.extend_from_slice(properties);
    }
    match key {
        Some(k) => {
            body.extend_from_slice(&(k.len() as i32).to_le_bytes());
            body.extend_from_slice(k);
        }
        None => body.extend_from_slice(&(-1i32).to_le_bytes()),
    }
    body.extend_from_slice(&(topic.len() as u16).to_le_bytes());
    body.extend_from_slice(topic);
    body.extend_from_slice(&envelope.payload);

    let mut frame = Vec::with_capacity(HEADER_LEN + body.len());
    frame.extend_from_slice(&(body.len() as i32).to_le_bytes());
    frame.extend_from_slice(&crc32c(&body).to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Decodes the first frame of `buf`. Returns the record and the number of bytes consumed.
pub fn decode_frame(buf: &[u8]) -> Result<(Record, usize), Error> {
    if buf.len() < HEADER_LEN {
        return Err(Error::Truncated);
    }
    let body_len = i32::from_le_bytes(buf[0..4].try_into().unwrap());
    if body_len < MIN_BODY_LEN as i32 || body_len as usize > MAX_BODY_LEN {
        return Err(Error::Malformed("body length"));
    }
    let body_len = body_len as usize;
    if buf.len() < HEADER_LEN + body_len {
        return Err(Error::Truncated);
    }
    let expected_crc = u32::from_le_bytes(buf[4..8].try_into().unwrap());
    let body = &buf[HEADER_LEN..HEADER_LEN + body_len];
    if crc32c(body) != expected_crc {
        return Err(Error::BadChecksum);
    }

    let offset = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let timestamp_ms = i64::from_le_bytes(body[8..16].try_into().unwrap());
    let mut key_len = i32::from_le_bytes(body[16..20].try_into().unwrap());
    let mut p = 20;
    let mut properties = Vec::new();
    if key_len == HAS_PROPERTIES {
        let int = |at: usize| body.get(at..at + 4).map(|b| i32::from_le_bytes(b.try_into().unwrap())).ok_or(Error::Malformed("properties"));
        let length = usize::try_from(int(p)?).map_err(|_| Error::Malformed("properties"))?;
        p += 4;
        properties = body.get(p..p.saturating_add(length)).ok_or(Error::Malformed("properties"))?.to_vec();
        p += length;
        key_len = int(p)?;
        p += 4;
    }
    let key = if key_len >= 0 {
        let len = key_len as usize;
        let slice = body.get(p..p + len).ok_or(Error::Malformed("key"))?;
        p += len;
        Some(String::from_utf8(slice.to_vec()).map_err(|_| Error::Malformed("key utf-8"))?)
    } else {
        None
    };
    let topic_len = u16::from_le_bytes(body.get(p..p + 2).ok_or(Error::Malformed("topic"))?.try_into().unwrap()) as usize;
    p += 2;
    let topic_bytes = body.get(p..p + topic_len).ok_or(Error::Malformed("topic"))?;
    p += topic_len;
    let topic = String::from_utf8(topic_bytes.to_vec()).map_err(|_| Error::Malformed("topic utf-8"))?;
    let payload = body[p..].to_vec();

    Ok((
        Record { offset, envelope: Envelope { topic, payload, timestamp_ms, key, properties } },
        HEADER_LEN + body_len,
    ))
}

/// Canonical test vector shared with the .NET test suite (offset 7, topic "a/b", payload "hi", key "k").
#[cfg(test)]
pub(crate) const VECTOR_HEX: &str = "1c000000196ee6e607000000000000000100000000000000010000006b0300612f626869";

#[cfg(test)]
mod tests {
    use super::*;

    fn vector_envelope() -> Envelope {
        Envelope::new("a/b", b"hi".to_vec(), 1).with_key("k")
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn round_trip_keeps_every_field() {
        let env = vector_envelope();
        let frame = encode_frame(42, &env).unwrap();
        let (record, used) = decode_frame(&frame).unwrap();
        assert_eq!(used, frame.len());
        assert_eq!(record, Record { offset: 42, envelope: env });
    }

    #[test]
    fn mqtt_properties_are_kept_and_the_vector_is_that_of_dotnet() {
        let env = Envelope { properties: vec![1, 2, 3], ..vector_envelope() };
        let frame = encode_frame(7, &env).unwrap();
        assert_eq!(hex(&frame), "27000000e6b8a64207000000000000000100000000000000feffffff03000000010203010000006b0300612f626869");
        assert_eq!(decode_frame(&frame).unwrap().0, Record { offset: 7, envelope: env });
    }

    #[test]
    fn null_key_round_trips() {
        let env = Envelope::new("x/y", Vec::new(), 5);
        let frame = encode_frame(0, &env).unwrap();
        let (record, _) = decode_frame(&frame).unwrap();
        assert_eq!(record.envelope.key, None);
        assert!(record.envelope.payload.is_empty());
    }

    #[test]
    fn corruption_is_detected() {
        let mut frame = encode_frame(1, &vector_envelope()).unwrap();
        let last = frame.len() - 1;
        frame[last] ^= 0xFF;
        assert_eq!(decode_frame(&frame), Err(Error::BadChecksum));
    }

    #[test]
    fn truncation_is_detected() {
        let frame = encode_frame(1, &vector_envelope()).unwrap();
        assert_eq!(decode_frame(&frame[..frame.len() - 1]), Err(Error::Truncated));
    }

    #[test]
    fn wildcard_topics_are_rejected_on_encode() {
        assert_eq!(encode_frame(0, &Envelope::new("a/+", vec![], 0)), Err(Error::InvalidTopic));
    }

    #[test]
    fn interop_vector_matches_dotnet_layout() {
        let frame = encode_frame(7, &vector_envelope()).unwrap();
        assert_eq!(hex(&frame), VECTOR_HEX);
    }
}
