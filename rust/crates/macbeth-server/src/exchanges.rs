//! Named exchanges and bindings of the line protocol, with the same rules as the .NET broker:
//!
//!   XDECLARE <exchange> direct|topic|fanout|headers -> OK
//!   XBIND <exchange> <queue|x:exchange> <pattern>  -> OK
//!   XUNBIND <exchange> <queue> <pattern>           -> OK 1 | OK 0
//!   XPUB <exchange> <routing key> <payload b64> [priority 0-9] -> OK <number of queues that got it>
//!
//! Patterns of a topic exchange are MQTT filters (`+`, `#`). A headers exchange takes the routing key as a list of
//! headers (`k=v,k2=v2`) and patterns `all,k=v,..` or `any,k=v,..`. A destination `x:name` routes what matches again
//! through that exchange. A binding affects what is published while it exists.
//! A message is copied into each matching queue; a crash in the middle can leave it in some of them only.

use crate::{b64_decode, enqueue, State};
use macbeth_core::topic::{is_valid_filter, is_valid_topic_name, matches};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::path::PathBuf;

const MAX_BINDINGS: usize = 10_000;

#[derive(Default)]
pub struct Exchanges {
    kinds: BTreeMap<String, String>,
    bindings: BTreeSet<(String, String, String)>,
    /// File that keeps them. Empty means in memory only.
    file: PathBuf,
}

impl Exchanges {
    /// The exchanges and their types, by name.
    pub(crate) fn kinds(&self) -> impl Iterator<Item = (&str, &str)> {
        self.kinds.iter().map(|(name, kind)| (name.as_str(), kind.as_str()))
    }

    pub fn open(file: PathBuf) -> io::Result<Self> {
        let mut exchanges = Self { file, ..Self::default() };
        let text = match std::fs::read_to_string(&exchanges.file) {
            Ok(text) => text,
            Err(e) if e.kind() == io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(e),
        };
        for line in text.lines() {
            match line.split(' ').collect::<Vec<_>>()[..] {
                ["X", name, kind] => {
                    exchanges.kinds.insert(name.into(), kind.into());
                }
                ["B", exchange, queue, ref pattern @ ..] if !pattern.is_empty() => {
                    exchanges.bindings.insert((exchange.into(), queue.into(), pattern.join(" ")));
                }
                _ => {}
            }
        }
        Ok(exchanges)
    }

    fn save(&self) -> io::Result<()> {
        if self.file.as_os_str().is_empty() {
            return Ok(());
        }
        let mut text = String::new();
        for (name, kind) in &self.kinds {
            text.push_str(&format!("X {name} {kind}\n"));
        }
        for (exchange, queue, pattern) in &self.bindings {
            text.push_str(&format!("B {exchange} {queue} {pattern}\n"));
        }
        let tmp = self.file.with_extension("tmp");
        {
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(text.as_bytes())?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.file)
    }

    /// Lines of a snapshot: `RX <name> <kind>` and `RB <exchange> <destination> <pattern>`.
    pub(crate) fn export(&self) -> Vec<String> {
        let kinds = self.kinds.iter().map(|(name, kind)| format!("RX {name} {kind}"));
        kinds.chain(self.bindings.iter().map(|(x, q, p)| format!("RB {x} {q} {p}"))).collect()
    }

    pub(crate) fn import(&mut self, line: &[&str]) -> io::Result<()> {
        match *line {
            ["RX", name, kind] => {
                self.kinds.insert(name.into(), kind.into());
            }
            ["RB", exchange, queue, ref pattern @ ..] if !pattern.is_empty() => {
                self.bindings.insert((exchange.into(), queue.into(), pattern.join(" ")));
            }
            _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "bad snapshot")),
        }
        self.save()
    }

    pub(crate) fn clear(&mut self) -> io::Result<()> {
        self.kinds.clear();
        self.bindings.clear();
        self.save()
    }

    pub(crate) fn kind(&self, name: &str) -> Option<&str> {
        self.kinds.get(name).map(String::as_str)
    }

    pub(crate) fn declare(&mut self, name: &str, kind: &str) -> io::Result<()> {
        if !self.kinds.contains_key(name) {
            self.kinds.insert(name.into(), kind.into());
            self.save()?;
        }
        Ok(())
    }

    /// The caller has checked that the exchange and the destination exist.
    pub(crate) fn bind(&mut self, exchange: &str, destination: &str, pattern: &str) -> io::Result<Result<(), &'static str>> {
        let valid = match self.kind(exchange) {
            None => return Ok(Err("no such exchange")),
            Some("direct") => pattern.is_empty() || is_valid_topic_name(pattern),
            Some("topic") => is_valid_filter(pattern),
            Some("headers") => is_headers_pattern(pattern),
            Some("words") => !pattern.chars().any(|c| c.is_whitespace() || c.is_control()),
            Some(_) => true,
        };
        // A line break would cut the line that keeps the binding.
        if !valid || pattern.contains(['\n', '\r']) {
            return Ok(Err("bad pattern"));
        }
        if self.bindings.len() >= MAX_BINDINGS {
            return Ok(Err("too many bindings"));
        }
        if self.bindings.insert((exchange.into(), destination.into(), pattern.into())) {
            self.save()?;
        }
        Ok(Ok(()))
    }

    pub(crate) fn unbind(&mut self, exchange: &str, destination: &str, pattern: &str) -> io::Result<bool> {
        let removed = self.bindings.remove(&(exchange.to_string(), destination.to_string(), pattern.to_string()));
        if removed {
            self.save()?;
        }
        Ok(removed)
    }

    /// Destination and pattern of each binding of an exchange.
    pub(crate) fn bindings_of<'a>(&'a self, exchange: &'a str) -> impl Iterator<Item = (&'a str, &'a str)> {
        self.bindings.iter().filter(move |(x, _, _)| x == exchange).map(|(_, d, p)| (d.as_str(), p.as_str()))
    }

    pub(crate) fn has_bindings(&self, exchange: &str) -> bool {
        self.bindings.iter().any(|(x, _, _)| x == exchange)
    }

    /// Forgets the bindings to a queue (or `x:exchange`).
    pub(crate) fn remove_destination(&mut self, destination: &str) -> io::Result<()> {
        let before = self.bindings.len();
        self.bindings.retain(|(_, d, _)| d != destination);
        if self.bindings.len() != before {
            self.save()?;
        }
        Ok(())
    }

    /// Removes an exchange and every binding from or to it.
    pub(crate) fn remove(&mut self, name: &str) -> io::Result<bool> {
        if self.kinds.remove(name).is_none() {
            return Ok(false);
        }
        let as_destination = format!("x:{name}");
        self.bindings.retain(|(x, d, _)| x != name && *d != as_destination);
        self.save()?;
        Ok(true)
    }

    /// Queues that take a message with this routing key, or None when the exchange does not exist.
    pub(crate) fn route(&self, exchange: &str, routing_key: &str) -> Option<BTreeSet<String>> {
        self.kinds.get(exchange)?;
        let mut queues = BTreeSet::new();
        let mut seen = BTreeSet::from([exchange]);
        let mut next = vec![exchange];
        while let Some(current) = next.pop() {
            let Some(kind) = self.kinds.get(current) else { continue };
            let takes = |pattern: &str| match kind.as_str() {
                "direct" => pattern == routing_key,
                "topic" => matches(pattern, routing_key),
                "headers" => headers_match(pattern, routing_key),
                "words" => words_match(pattern, routing_key),
                _ => true,
            };
            for (_, destination, _) in self.bindings.iter().filter(|(x, _, p)| x == current && takes(p)) {
                match destination.strip_prefix("x:") {
                    None => {
                        queues.insert(destination.clone());
                    }
                    Some(other) => {
                        if seen.insert(other) {
                            next.push(other);
                        }
                    }
                }
            }
        }
        Some(queues)
    }
}

fn is_headers_pattern(pattern: &str) -> bool {
    let mut parts = pattern.split(',');
    matches!(parts.next(), Some("all" | "any")) && {
        let pairs: Vec<&str> = parts.collect();
        !pairs.is_empty() && pairs.iter().all(|p| p.find('=').is_some_and(|at| at > 0))
    }
}

pub(crate) fn headers_match(pattern: &str, headers: &str) -> bool {
    let present: BTreeSet<&str> = headers.split(',').collect();
    let mut parts = pattern.split(',');
    match parts.next() {
        Some("all") => parts.all(|p| present.contains(p)),
        Some("any") => parts.any(|p| present.contains(p)),
        _ => false,
    }
}

/// The AMQP topic exchange: words separated by dots, `*` for one word, `#` for any number.
/// Linear in the two lengths: no pattern can make it slow.
pub(crate) fn words_match(pattern: &str, key: &str) -> bool {
    let words: Vec<&str> = key.split('.').collect();
    // reached[i]: the pattern so far matches the first i words.
    let mut reached = vec![false; words.len() + 1];
    reached[0] = true;
    for part in pattern.split('.') {
        if part == "#" {
            for i in 1..=words.len() {
                reached[i] |= reached[i - 1];
            }
            continue;
        }
        for i in (1..=words.len()).rev() {
            reached[i] = reached[i - 1] && (part == "*" || part == words[i - 1]);
        }
        reached[0] = false;
    }
    reached[words.len()]
}

/// Exchange names: 1 to 127 letters, digits, '-', '_' or '.'.
pub(crate) fn is_exchange_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 127 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

pub fn is_command(command: &str) -> bool {
    ["XDECLARE", "XBIND", "XUNBIND", "XPUB"].iter().any(|c| command.eq_ignore_ascii_case(c))
}

pub fn handle(line: &str, state: &State, out: &mut impl Write) -> io::Result<()> {
    let words: Vec<&str> = line.split_whitespace().collect();
    let command = words[0].to_ascii_uppercase();
    match (command.as_str(), &words[1..]) {
        ("XDECLARE", &[name, kind]) => {
            let kind = kind.to_ascii_lowercase();
            if !is_exchange_name(name) || !["direct", "topic", "fanout", "headers", "words"].contains(&kind.as_str()) {
                return writeln!(out, "ERR bad exchange name or type");
            }
            let mut exchanges = state.exchanges.lock().unwrap();
            match exchanges.kinds.get(name) {
                Some(existing) if *existing != kind => writeln!(out, "ERR the exchange exists with another type"),
                Some(_) => writeln!(out, "OK"),
                None => {
                    exchanges.kinds.insert(name.into(), kind);
                    exchanges.save()?;
                    writeln!(out, "OK")
                }
            }
        }
        ("XBIND", &[exchange, queue, pattern]) => {
            if !queue.starts_with("x:") && !state.queues.lock().unwrap().contains_key(queue) {
                return writeln!(out, "ERR no such queue");
            }
            let mut exchanges = state.exchanges.lock().unwrap();
            if queue.strip_prefix("x:").is_some_and(|other| !exchanges.kinds.contains_key(other)) {
                return writeln!(out, "ERR no such exchange");
            }
            match exchanges.bind(exchange, queue, pattern)? {
                Ok(()) => writeln!(out, "OK"),
                Err(why) => writeln!(out, "ERR {why}"),
            }
        }
        ("XUNBIND", &[exchange, queue, pattern]) => {
            let mut exchanges = state.exchanges.lock().unwrap();
            let removed = exchanges.unbind(exchange, queue, pattern)?;
            writeln!(out, "OK {}", u8::from(removed))
        }
        ("XPUB", &[exchange, routing_key, payload, ref rest @ ..]) if rest.len() <= 1 => {
            let priority = match rest.first().map(|p| p.parse::<u8>()) {
                None => 0,
                Some(Ok(p)) if p <= 9 => p,
                _ => return writeln!(out, "ERR bad priority"),
            };
            let Some(payload) = b64_decode(payload) else { return writeln!(out, "ERR bad payload") };
            if !is_valid_topic_name(routing_key) {
                return writeln!(out, "ERR bad routing key");
            }
            let Some(queues) = state.exchanges.lock().unwrap().route(exchange, routing_key) else { return writeln!(out, "ERR no such exchange") };
            let mut delivered = 0;
            for queue in queues {
                if enqueue(state, &queue, routing_key, &payload, priority, None)?.is_some() {
                    delivered += 1;
                }
            }
            writeln!(out, "OK {delivered}")
        }
        _ => writeln!(out, "ERR usage"),
    }
}
