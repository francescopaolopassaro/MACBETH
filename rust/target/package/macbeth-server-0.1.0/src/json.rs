//! Just enough JSON for the HTTP API: reading a request body and writing strings.

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    /// Kept as written: whole numbers must not lose digits.
    Number(String),
    Text(String),
    List(Vec<Json>),
    Object(BTreeMap<String, Json>),
}

const MAX_DEPTH: u8 = 32;

impl Json {
    /// None when the text is not one JSON value.
    pub fn parse(text: &str) -> Option<Json> {
        let mut parser = Parser { rest: text };
        let value = parser.value(0)?;
        parser.spaces();
        parser.rest.is_empty().then_some(value)
    }

    /// The member of an object, also with another capitalisation.
    pub fn get(&self, name: &str) -> Option<&Json> {
        let Json::Object(members) = self else { return None };
        members.get(name).or_else(|| members.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, v)| v))
    }

    pub fn text(&self) -> Option<&str> {
        match self {
            Json::Text(s) => Some(s),
            _ => None,
        }
    }

    pub fn integer(&self) -> Option<i64> {
        match self {
            Json::Number(n) => n.parse().ok(),
            _ => None,
        }
    }
}

/// A JSON string.
pub fn quote(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

struct Parser<'a> {
    rest: &'a str,
}

impl Parser<'_> {
    fn spaces(&mut self) {
        self.rest = self.rest.trim_start_matches([' ', '\t', '\r', '\n']);
    }

    fn eat(&mut self, token: &str) -> bool {
        self.spaces();
        match self.rest.strip_prefix(token) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    fn value(&mut self, depth: u8) -> Option<Json> {
        if depth > MAX_DEPTH {
            return None;
        }
        self.spaces();
        match self.rest.chars().next()? {
            '"' => self.string().map(Json::Text),
            '{' => {
                self.eat("{");
                let mut members = BTreeMap::new();
                if !self.eat("}") {
                    loop {
                        self.spaces();
                        let name = self.string()?;
                        if !self.eat(":") {
                            return None;
                        }
                        members.insert(name, self.value(depth + 1)?);
                        if self.eat("}") {
                            break;
                        }
                        if !self.eat(",") {
                            return None;
                        }
                    }
                }
                Some(Json::Object(members))
            }
            '[' => {
                self.eat("[");
                let mut items = Vec::new();
                if !self.eat("]") {
                    loop {
                        items.push(self.value(depth + 1)?);
                        if self.eat("]") {
                            break;
                        }
                        if !self.eat(",") {
                            return None;
                        }
                    }
                }
                Some(Json::List(items))
            }
            _ if self.eat("null") => Some(Json::Null),
            _ if self.eat("true") => Some(Json::Bool(true)),
            _ if self.eat("false") => Some(Json::Bool(false)),
            _ => {
                let end = self.rest.find(|c: char| !matches!(c, '0'..='9' | '-' | '+' | '.' | 'e' | 'E')).unwrap_or(self.rest.len());
                let (number, rest) = self.rest.split_at(end);
                number.parse::<f64>().ok()?;
                self.rest = rest;
                Some(Json::Number(number.to_string()))
            }
        }
    }

    fn hex(&mut self) -> Option<u32> {
        let digits = self.rest.get(..4)?;
        self.rest = &self.rest[4..];
        u32::from_str_radix(digits, 16).ok()
    }

    fn string(&mut self) -> Option<String> {
        self.rest = self.rest.strip_prefix('"')?;
        let mut out = String::new();
        loop {
            let at = self.rest.find(['"', '\\'])?;
            out.push_str(&self.rest[..at]);
            let found = self.rest.as_bytes()[at];
            self.rest = &self.rest[at + 1..];
            if found == b'"' {
                return Some(out);
            }
            let escape = self.rest.chars().next()?;
            self.rest = &self.rest[escape.len_utf8()..];
            out.push(match escape {
                '"' => '"',
                '\\' => '\\',
                '/' => '/',
                'b' => '\u{8}',
                'f' => '\u{c}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'u' => {
                    let mut code = self.hex()?;
                    if (0xD800..0xDC00).contains(&code) {
                        self.rest = self.rest.strip_prefix("\\u")?;
                        let low = self.hex()?;
                        if !(0xDC00..0xE000).contains(&low) {
                            return None;
                        }
                        code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                    }
                    char::from_u32(code)?
                }
                _ => return None,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_what_clients_send_and_refuses_the_rest() {
        let value = Json::parse(r#" {"name":"a\u0041\ud83d\ude00\n","n":9007199254740993,"rules":[{"type":"Topic"}],"x":null} "#).unwrap();
        assert_eq!(value.get("Name").and_then(Json::text), Some("aA\u{1F600}\n"));
        assert_eq!(value.get("n").and_then(Json::integer), Some(9_007_199_254_740_993));
        assert!(matches!(value.get("rules"), Some(Json::List(r)) if r.len() == 1));
        for bad in ["", "{", "{\"a\"}", "[1,]", "\"\\ud800\"", "1 2", "nul", &"[".repeat(100_000)] {
            assert_eq!(Json::parse(bad), None, "{:.20}", bad);
        }
        assert_eq!(quote("a\"\\\n\u{1}"), r#""a\"\\\n\u0001""#);
    }
}
