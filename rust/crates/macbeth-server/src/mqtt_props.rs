//! MQTT 5 properties. Those that belong to a message travel with it as they are on the wire, plus two marks of this
//! broker that are never sent. The same bytes as the .NET server writes, so that a cluster can mix them.

pub const PAYLOAD_FORMAT: u8 = 0x01;
pub const MESSAGE_EXPIRY: u8 = 0x02;
pub const CONTENT_TYPE: u8 = 0x03;
pub const RESPONSE_TOPIC: u8 = 0x08;
pub const CORRELATION_DATA: u8 = 0x09;
pub const SUBSCRIPTION_IDENTIFIER: u8 = 0x0B;
pub const SESSION_EXPIRY: u8 = 0x11;
pub const ASSIGNED_CLIENT_ID: u8 = 0x12;
pub const AUTHENTICATION_METHOD: u8 = 0x15;
pub const AUTHENTICATION_DATA: u8 = 0x16;
pub const WILL_DELAY: u8 = 0x18;
pub const RECEIVE_MAXIMUM: u8 = 0x21;
pub const TOPIC_ALIAS_MAXIMUM: u8 = 0x22;
pub const TOPIC_ALIAS: u8 = 0x23;
pub const USER_PROPERTY: u8 = 0x26;
pub const MAXIMUM_PACKET_SIZE: u8 = 0x27;
pub const SUBSCRIPTION_IDENTIFIER_AVAILABLE: u8 = 0x29;
pub const SHARED_SUBSCRIPTION_AVAILABLE: u8 = 0x2A;
pub const REQUEST_RESPONSE_INFORMATION: u8 = 0x19;
pub const RESPONSE_INFORMATION: u8 = 0x1A;
/// Mark of this broker: the publisher set the retain flag.
pub const RETAINED: u8 = 0xF0;
/// Mark of this broker: client id of the publisher, kept when it may subscribe with "no local".
pub const ORIGIN: u8 = 0xF1;
/// Mark of this broker: QoS of a retained publish, when below 2.
pub const QOS: u8 = 0xF2;

/// One property: its id and the bytes of its value, as on the wire.
pub type Property<'a> = (u8, &'a [u8]);

/// Length of the value of property `id` at the start of `data`.
fn length_of(id: u8, data: &[u8]) -> Option<usize> {
    let prefixed = |d: &[u8]| -> Option<usize> {
        let n = 2 + usize::from(u16::from_be_bytes([*d.first()?, *d.get(1)?]));
        (d.len() >= n).then_some(n)
    };
    match id {
        0x01 | 0x17 | 0x19 | 0x24 | 0x25 | 0x28 | 0x29 | 0x2A | QOS => Some(1),
        0x13 | 0x21 | 0x22 | 0x23 => Some(2),
        0x02 | 0x11 | 0x18 | 0x27 => Some(4),
        0x03 | 0x08 | 0x09 | 0x12 | 0x15 | 0x16 | 0x1A | 0x1C | 0x1F | ORIGIN => prefixed(data),
        USER_PROPERTY => {
            let name = prefixed(data)?;
            Some(name + prefixed(&data[name..])?)
        }
        SUBSCRIPTION_IDENTIFIER => Some(data.iter().take(4).take_while(|b| *b & 0x80 != 0).count() + 1),
        RETAINED => Some(0),
        _ => None,
    }
}

/// The properties of a list already cut out of its packet (without the length in front). None when malformed.
pub fn read(data: &[u8]) -> Option<Vec<Property<'_>>> {
    let mut list: Vec<Property> = Vec::new();
    let mut at = 0;
    while at < data.len() {
        let id = data[at];
        at += 1;
        let length = length_of(id, &data[at..])?;
        let value = data.get(at..at + length)?;
        if id != USER_PROPERTY && id != SUBSCRIPTION_IDENTIFIER && list.iter().any(|p| p.0 == id) {
            return None;
        }
        list.push((id, value));
        at += length;
    }
    Some(list)
}

pub fn value<'a>(list: &[Property<'a>], id: u8) -> Option<&'a [u8]> {
    list.iter().find(|p| p.0 == id).map(|p| p.1)
}

pub fn number(list: &[Property], id: u8) -> Option<u32> {
    value(list, id).map(|v| v.iter().fold(0u32, |n, b| (n << 8) | u32::from(*b)))
}

pub fn put(out: &mut Vec<u8>, id: u8, value: &[u8]) {
    out.push(id);
    out.extend_from_slice(value);
}

pub fn put_string(out: &mut Vec<u8>, id: u8, text: &str) {
    out.push(id);
    out.extend((text.len() as u16).to_be_bytes());
    out.extend_from_slice(text.as_bytes());
}

/// What goes with a publish or a will to the subscribers, with the marks of this broker.
pub fn travelling(list: &[Property], retain: bool, origin: Option<&str>, qos: u8) -> Vec<u8> {
    let mut out = Vec::new();
    for (id, value) in list {
        if matches!(*id, PAYLOAD_FORMAT | MESSAGE_EXPIRY | CONTENT_TYPE | RESPONSE_TOPIC | CORRELATION_DATA | USER_PROPERTY) {
            put(&mut out, *id, value);
        }
    }
    if retain {
        out.push(RETAINED);
        if qos < 2 {
            put(&mut out, QOS, &[qos]);
        }
    }
    if let Some(origin) = origin {
        put_string(&mut out, ORIGIN, origin);
    }
    out
}

/// Whether the publisher set the retain flag, and who it was when that was recorded.
pub fn marks(travelling: &[u8]) -> (bool, Option<&str>) {
    let list = read(travelling).unwrap_or_default();
    let origin = value(&list, ORIGIN).and_then(|v| std::str::from_utf8(v.get(2..)?).ok());
    (value(&list, RETAINED).is_some(), origin)
}

/// The QoS a retained message was published with: 2 (no limit) when nothing says otherwise, as for HTTP.
pub fn retained_qos(travelling: &[u8]) -> u8 {
    number(&read(travelling).unwrap_or_default(), QOS).map_or(2, |q| q as u8)
}

/// Appends the subscription identifiers a delivery matched.
pub fn put_identifiers(out: &mut Vec<u8>, identifiers: &[u32]) {
    for &identifier in identifiers {
        out.push(SUBSCRIPTION_IDENTIFIER);
        out.extend(crate::mqtt::encode_remaining(identifier as usize));
    }
}

/// The value of a variable byte integer property.
pub fn variable(value: &[u8]) -> u32 {
    value.iter().enumerate().fold(0, |n, (i, b)| n | u32::from(b & 0x7F) << (7 * i))
}

/// The properties of a message as they go to one subscriber; None when the message has expired.
pub fn for_delivery(travelling: &[u8], published_ms: u64, now_ms: u64) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    for (id, value) in read(travelling).unwrap_or_default() {
        match id {
            RETAINED | ORIGIN | QOS => {}
            MESSAGE_EXPIRY => {
                let whole = u64::from(number(&[(id, value)], id).unwrap_or(0));
                let left = whole.saturating_sub(now_ms.saturating_sub(published_ms) / 1000);
                if left == 0 {
                    return None;
                }
                put(&mut out, id, &(left as u32).to_be_bytes());
            }
            _ => put(&mut out, id, value),
        }
    }
    Some(out)
}
