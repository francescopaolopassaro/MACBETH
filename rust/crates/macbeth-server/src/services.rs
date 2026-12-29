//! Small state services for the text protocol: deduplication keys and presence with expiry.
//! Both live in memory: they are fast and simple, and they reset when the server restarts (see the manual).

use std::collections::HashMap;

/// Largest number of live keys (dedup) or entries (presence).
const MAX_ENTRIES: usize = 1_000_000;
/// Expired entries are swept when a map has grown to this size, then again at twice what remains.
const FIRST_SWEEP: usize = 1024;

#[derive(Default)]
pub struct Services {
    /// Dedup key -> expiry (ms since epoch). A key seen again before its expiry is a duplicate.
    dedup: HashMap<String, u64>,
    /// Presence id -> (expiry ms, payload). An entry past its expiry is absent.
    presence: HashMap<String, (u64, Vec<u8>)>,
    next_dedup_sweep: usize,
    next_presence_sweep: usize,
}

impl Services {
    /// Records `key` for `ttl_ms`. Returns true when the key is new (or its previous record expired), false for a duplicate.
    pub fn dedup(&mut self, key: &str, ttl_ms: u64, now_ms: u64) -> bool {
        if self.dedup.get(key).is_some_and(|expiry| *expiry > now_ms) {
            return false;
        }
        if self.dedup.len() >= self.next_dedup_sweep.max(FIRST_SWEEP) {
            self.dedup.retain(|_, expiry| *expiry > now_ms);
            self.next_dedup_sweep = (self.dedup.len() * 2).min(MAX_ENTRIES);
        }
        self.dedup.insert(key.to_string(), now_ms.saturating_add(ttl_ms));
        true
    }

    /// Sets presence for `id` for `ttl_ms`, with a payload (for example a status document).
    pub fn set_presence(&mut self, id: &str, ttl_ms: u64, payload: Vec<u8>, now_ms: u64) {
        if self.presence.len() >= self.next_presence_sweep.max(FIRST_SWEEP) {
            self.presence.retain(|_, (expiry, _)| *expiry > now_ms);
            self.next_presence_sweep = (self.presence.len() * 2).min(MAX_ENTRIES);
        }
        self.presence.insert(id.to_string(), (now_ms.saturating_add(ttl_ms), payload));
    }

    /// Payload of a live presence entry, or None when it is absent or expired.
    pub fn presence(&self, id: &str, now_ms: u64) -> Option<&[u8]> {
        self.presence.get(id).filter(|(expiry, _)| *expiry > now_ms).map(|(_, p)| p.as_slice())
    }

    /// Live presence entries, sorted by id.
    pub fn presence_list(&self, now_ms: u64) -> Vec<(String, Vec<u8>)> {
        let mut out: Vec<(String, Vec<u8>)> = self
            .presence
            .iter()
            .filter(|(_, (expiry, _))| *expiry > now_ms)
            .map(|(id, (_, payload))| (id.clone(), payload.clone()))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// Removes a presence entry at once. Returns true when it existed.
    pub fn clear_presence(&mut self, id: &str) -> bool {
        self.presence.remove(id).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dedup_accepts_once_within_ttl_and_again_after_expiry() {
        let mut s = Services::default();
        assert!(s.dedup("order-7", 1000, 0));
        assert!(!s.dedup("order-7", 1000, 500), "duplicate within ttl");
        assert!(s.dedup("order-7", 1000, 1000), "accepted again once the ttl has passed");
        assert!(s.dedup("order-8", 1000, 1000));
    }

    #[test]
    fn expired_entries_are_swept_so_memory_does_not_grow_without_limit() {
        let mut s = Services::default();
        for i in 0..5000u64 {
            s.dedup(&format!("k{i}"), 1, i * 10);
            s.set_presence(&format!("d{i}"), 1, Vec::new(), i * 10);
        }
        assert!(s.dedup.len() <= 2 * FIRST_SWEEP, "dedup kept {}", s.dedup.len());
        assert!(s.presence.len() <= 2 * FIRST_SWEEP, "presence kept {}", s.presence.len());
    }

    #[test]
    fn presence_expires_and_can_be_cleared() {
        let mut s = Services::default();
        s.set_presence("dev-1", 1000, b"online".to_vec(), 0);
        s.set_presence("dev-2", 100, b"online".to_vec(), 0);
        assert_eq!(s.presence("dev-1", 500), Some(&b"online"[..]));
        assert_eq!(s.presence("dev-2", 500), None, "expired");
        assert_eq!(s.presence_list(500).len(), 1);
        assert!(s.clear_presence("dev-1"));
        assert_eq!(s.presence("dev-1", 500), None);
        assert!(!s.clear_presence("dev-1"));
    }
}
