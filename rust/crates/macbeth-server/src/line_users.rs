//! Users of the line protocol (`LOGIN name password`), held to the ACL. The token (`AUTH`) is not.

use crate::State;
use macbeth_core::acl::Action;
use std::collections::HashMap;
use std::io::{self, Write};
use std::net::IpAddr;
use std::sync::Mutex;

const FAILURES: u32 = 20;
const WINDOW_MS: u64 = 15 * 60_000;

#[derive(Default)]
pub struct LineUsers {
    pub hashes: HashMap<String, String>,
    failures: Mutex<HashMap<IpAddr, (u32, u64)>>,
}

impl LineUsers {
    pub fn new(hashes: HashMap<String, String>) -> Self {
        LineUsers { hashes, failures: Mutex::default() }
    }

    /// The user of a `LOGIN name password` line. After 20 wrong ones an address waits.
    pub fn login(&self, line: &str, address: IpAddr, now: u64) -> Option<String> {
        let failed = self.failures.lock().unwrap().get(&address).filter(|(_, until)| *until > now).map_or(0, |(n, _)| *n);
        let found = (failed < FAILURES)
            .then(|| line.trim_end_matches(['\r', '\n']).strip_prefix("LOGIN ")?.split_once(' '))
            .flatten()
            .filter(|(name, password)| self.hashes.get(*name).is_some_and(|hash| macbeth_core::password::verify(password, hash)));
        if found.is_none() {
            let mut failures = self.failures.lock().unwrap();
            if failures.len() >= 10_000 {
                failures.clear();
            }
            failures.insert(address, (failed + 1, now + WINDOW_MS));
        }
        found.map(|(name, _)| name.to_string())
    }
}

fn granted(state: &State, user: &str, action: Action, name: &str) -> bool {
    state.acl.read().unwrap().is_granted(user, action, name)
}

/// Whether the user may run this line: only what a rule allows. Queues are `$queue/name`, exchanges `$exchange/name`,
/// locks `$lock/tenant/name`. What manages the server is for the token.
fn permitted(state: &State, user: &str, words: &[&str]) -> bool {
    let at = |i: usize| words.get(i).copied().unwrap_or("");
    let publish = |name: &str| granted(state, user, Action::Publish, name);
    let subscribe = |name: &str| granted(state, user, Action::Subscribe, name);
    match at(0).to_ascii_uppercase().as_str() {
        "PING" | "RATE" | "READ" | "TBEGIN" | "TCOMMIT" | "TABORT" => true, // READ shows only what may be read
        "PUB" | "BULK" | "PPUB" | "TPUB" | "TPPUB" => publish(at(1)),
        "PJOIN" | "PBEAT" | "PLEAVE" | "PPOLL" | "PCOMMIT" | "PLAG" | "TOFFSET" => subscribe(at(1)),
        "QPUB" => publish(&format!("$queue/{}", at(1))),
        "QDEQ" | "QACK" | "QNACK" | "QSTATS" => subscribe(&format!("$queue/{}", at(1))),
        "XPUB" => publish(&format!("$exchange/{}", at(1))),
        "LOCK" | "UNLOCK" => publish(&format!("$lock/{}/{}", at(1), at(2))),
        _ => false,
    }
}

/// `READ` for a user: the records the rules let them see, up to the number asked.
fn read(state: &State, user: &str, words: &[&str], out: &mut impl Write) -> io::Result<()> {
    let timed = words.get(1).is_some_and(|w| w.eq_ignore_ascii_case("AT"));
    let number = |i: usize| words.get(i).and_then(|w| w.parse::<i64>().ok());
    let mut from = if timed {
        let Some(time) = number(2) else { return writeln!(out, "ERR usage: READ AT <timestamp ms> <max>") };
        match state.log.lock().unwrap().first_offset_at_or_after(time)? {
            Some(offset) => offset,
            None => return writeln!(out, "END"),
        }
    } else {
        number(1).unwrap_or(0)
    };
    let mut left = number(if timed { 3 } else { 2 }).map_or(100, |n| n.clamp(0, 10_000) as usize);
    while left > 0 {
        let records = state.log.lock().unwrap().read(from, 1000)?;
        let Some(last) = records.last() else { break };
        from = last.offset + 1;
        for r in records.iter().filter(|r| granted(state, user, Action::Subscribe, &r.envelope.topic)).take(left) {
            writeln!(out, "{} {} {} {}", r.offset, r.envelope.timestamp_ms, r.envelope.topic, crate::b64_encode(&r.envelope.payload))?;
            left -= 1;
        }
    }
    writeln!(out, "END")
}

/// Answers here the lines that do not go on to the server: what is refused, and `READ`. True when it did.
pub fn answer(state: &State, user: &str, line: &str, out: &mut impl Write) -> io::Result<bool> {
    let words: Vec<&str> = line.split_whitespace().collect();
    // One space between words: every command reader then sees the same words as the check.
    if words.join(" ") != line || !permitted(state, user, &words) {
        writeln!(out, "ERR not allowed")?;
        return Ok(true);
    }
    if words.first().is_some_and(|w| w.eq_ignore_ascii_case("READ")) {
        read(state, user, &words, out)?;
        return Ok(true);
    }
    Ok(false)
}
