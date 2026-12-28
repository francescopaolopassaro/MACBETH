//! In-memory work queue with leases, the same rules as the .NET `QueueLeaseEngine`:
//! ack removes a message; nack requeues it after a delay; an expired lease is reclaimed;
//! after `max_deliveries` attempts a message moves to the dead-letter list.
//! Time is passed in by the caller (milliseconds), which keeps the engine deterministic to test.

use std::collections::{HashMap, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub offset: u64,
    pub topic: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub token: String,
    pub message: Message,
    pub attempt: u32,
    pub expires_at_ms: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum QueueError {
    InvalidOptions(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueOptions {
    pub max_deliveries: u32,
    pub lease_ms: u64,
}

impl Default for QueueOptions {
    fn default() -> Self {
        Self { max_deliveries: 5, lease_ms: 30_000 }
    }
}

#[derive(Debug, Default)]
pub struct WorkQueue {
    options: Option<QueueOptions>,
    next_offset: u64,
    ready: VecDeque<Message>,
    delayed: Vec<(u64, Message, u32)>, // (visible_at_ms, message, attempts)
    leased: HashMap<String, Lease>,
    attempts: HashMap<u64, u32>,
    dead: Vec<Message>,
    token_seq: u64,
    ttl_ms: Option<u64>,
    enqueued_at: HashMap<u64, u64>,
}

impl WorkQueue {
    pub fn new(options: QueueOptions) -> Result<Self, QueueError> {
        if options.max_deliveries == 0 {
            return Err(QueueError::InvalidOptions("max_deliveries must be at least 1"));
        }
        if options.lease_ms == 0 {
            return Err(QueueError::InvalidOptions("lease_ms must be at least 1"));
        }
        Ok(Self { options: Some(options), ..Default::default() })
    }

    fn opts(&self) -> QueueOptions {
        self.options.unwrap_or_default()
    }

    /// Messages that wait longer than the TTL in the ready list are moved to the dead-letter list. None disables expiry.
    pub fn set_ttl(&mut self, ttl_ms: Option<u64>) {
        self.ttl_ms = ttl_ms;
    }

    /// Enqueue with the current time, so that the TTL can be applied.
    pub fn enqueue_at(&mut self, now_ms: u64, topic: &str, payload: &[u8]) -> u64 {
        let offset = self.next_offset;
        self.next_offset += 1;
        self.enqueued_at.insert(offset, now_ms);
        self.ready.push_back(Message { offset, topic: topic.to_string(), payload: payload.to_vec() });
        offset
    }

    /// Enqueue without a clock: such messages never expire.
    pub fn enqueue(&mut self, topic: &str, payload: &[u8]) -> u64 {
        self.enqueue_at(0, topic, payload)
    }

    /// Moves ready messages older than the TTL to the dead-letter list.
    fn expire_ready(&mut self, now_ms: u64) {
        let Some(ttl) = self.ttl_ms else { return };
        let mut kept = VecDeque::with_capacity(self.ready.len());
        while let Some(message) = self.ready.pop_front() {
            let born = self.enqueued_at.get(&message.offset).copied().unwrap_or(now_ms);
            if now_ms.saturating_sub(born) > ttl {
                self.enqueued_at.remove(&message.offset);
                self.dead.push(message);
            } else {
                kept.push_back(message);
            }
        }
        self.ready = kept;
    }

    /// Reclaims expired leases and delayed messages that are due. Called by dequeue.
    fn promote(&mut self, now_ms: u64) {
        self.expire_ready(now_ms);
        let expired: Vec<String> = self
            .leased
            .iter()
            .filter(|(_, l)| l.expires_at_ms <= now_ms)
            .map(|(t, _)| t.clone())
            .collect();
        for token in expired {
            if let Some(lease) = self.leased.remove(&token) {
                self.requeue_or_dead(lease.message, lease.attempt);
            }
        }
        let mut i = 0;
        while i < self.delayed.len() {
            if self.delayed[i].0 <= now_ms {
                let (_, message, _) = self.delayed.remove(i);
                self.ready.push_back(message);
            } else {
                i += 1;
            }
        }
    }

    fn requeue_or_dead(&mut self, message: Message, attempts: u32) {
        if attempts >= self.opts().max_deliveries {
            self.dead.push(message);
        } else {
            self.ready.push_front(message);
        }
    }

    /// Leases up to `max` ready messages. Returns them with their attempt number.
    pub fn dequeue(&mut self, now_ms: u64, max: usize) -> Vec<Lease> {
        self.promote(now_ms);
        let max_deliveries = self.opts().max_deliveries;
        let lease_ms = self.opts().lease_ms;
        let mut out = Vec::new();
        while out.len() < max {
            let Some(message) = self.ready.pop_front() else { break };
            let attempt = self.attempts.get(&message.offset).copied().unwrap_or(0) + 1;
            if attempt > max_deliveries {
                self.dead.push(message);
                continue;
            }
            self.attempts.insert(message.offset, attempt);
            self.token_seq += 1;
            let token = format!("{:x}-{}", message.offset, self.token_seq);
            let lease = Lease { token: token.clone(), message, attempt, expires_at_ms: now_ms + lease_ms };
            self.leased.insert(token, lease.clone());
            out.push(lease);
        }
        out
    }

    /// Confirms processing. Returns false for an unknown or expired lease.
    pub fn ack(&mut self, token: &str) -> bool {
        match self.leased.remove(token) {
            Some(lease) => {
                self.attempts.remove(&lease.message.offset);
                true
            }
            None => false,
        }
    }

    /// Rejects processing: the message returns after `delay_ms`, or goes to the dead-letter list when out of attempts.
    pub fn nack(&mut self, now_ms: u64, token: &str, delay_ms: u64) -> bool {
        let Some(lease) = self.leased.remove(token) else { return false };
        let attempts = lease.attempt;
        if attempts >= self.opts().max_deliveries {
            self.attempts.remove(&lease.message.offset);
            self.dead.push(lease.message);
        } else if delay_ms == 0 {
            self.ready.push_front(lease.message);
        } else {
            self.delayed.push((now_ms + delay_ms, lease.message, attempts));
        }
        true
    }

    /// Dead-lettered messages, oldest first.
    pub fn dead_letters(&self) -> &[Message] {
        &self.dead
    }

    /// Moves up to `max` dead letters back to the ready list, with fresh attempt counts.
    pub fn replay_dead_letters(&mut self, max: usize) -> usize {
        let take = max.min(self.dead.len());
        let moved: Vec<Message> = self.dead.drain(..take).collect();
        for message in moved.iter() {
            self.attempts.remove(&message.offset);
        }
        let n = moved.len();
        for message in moved.into_iter().rev() {
            self.ready.push_front(message);
        }
        n
    }

    pub fn stats(&self) -> Stats {
        Stats { ready: self.ready.len(), delayed: self.delayed.len(), leased: self.leased.len(), dead: self.dead.len() }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Stats {
    pub ready: usize,
    pub delayed: usize,
    pub leased: usize,
    pub dead: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue(max: u32) -> WorkQueue {
        WorkQueue::new(QueueOptions { max_deliveries: max, lease_ms: 1000 }).unwrap()
    }

    #[test]
    fn ack_removes_the_message() {
        let mut q = queue(3);
        q.enqueue("orders/created", b"1");
        let lease = q.dequeue(0, 1).remove(0);
        assert!(q.ack(&lease.token));
        assert!(!q.ack(&lease.token));
        assert_eq!(q.stats(), Stats { ready: 0, delayed: 0, leased: 0, dead: 0 });
    }

    #[test]
    fn nack_with_delay_hides_then_returns_the_message() {
        let mut q = queue(3);
        q.enqueue("t", b"x");
        let lease = q.dequeue(0, 1).remove(0);
        assert!(q.nack(0, &lease.token, 500));
        assert!(q.dequeue(100, 1).is_empty());
        let again = q.dequeue(600, 1);
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].attempt, 2);
    }

    #[test]
    fn expired_lease_is_reclaimed() {
        let mut q = queue(3);
        q.enqueue("t", b"x");
        let _ = q.dequeue(0, 1);
        assert!(q.dequeue(999, 1).is_empty());
        let reclaimed = q.dequeue(1000, 1);
        assert_eq!(reclaimed[0].attempt, 2);
    }

    #[test]
    fn dead_letters_after_max_deliveries_and_replay_once() {
        let mut q = queue(2);
        q.enqueue("t", b"bad");
        let a = q.dequeue(0, 1).remove(0);
        assert!(q.nack(0, &a.token, 0));
        let b = q.dequeue(0, 1).remove(0);
        assert_eq!(b.attempt, 2);
        assert!(q.nack(0, &b.token, 0));
        assert!(q.dequeue(0, 1).is_empty());
        assert_eq!(q.dead_letters().len(), 1);

        assert_eq!(q.replay_dead_letters(10), 1);
        assert_eq!(q.replay_dead_letters(10), 0);
        let fresh = q.dequeue(0, 1).remove(0);
        assert_eq!(fresh.attempt, 1);
    }

    #[test]
    fn invalid_options_are_rejected() {
        assert!(WorkQueue::new(QueueOptions { max_deliveries: 0, lease_ms: 1 }).is_err());
        assert!(WorkQueue::new(QueueOptions { max_deliveries: 1, lease_ms: 0 }).is_err());
    }

    #[test]
    fn messages_past_the_ttl_go_to_dead_letters_instead_of_being_delivered() {
        let mut q = queue(5);
        q.set_ttl(Some(1000));
        q.enqueue_at(0, "t", b"old");
        q.enqueue_at(900, "t", b"fresh");
        let leases = q.dequeue(1500, 10);
        assert_eq!(leases.len(), 1);
        assert_eq!(leases[0].message.payload, b"fresh");
        assert_eq!(q.dead_letters().len(), 1);
        assert_eq!(q.dead_letters()[0].payload, b"old");
    }

    #[test]
    fn no_ttl_means_no_expiry() {
        let mut q = queue(5);
        q.enqueue_at(0, "t", b"x");
        assert_eq!(q.dequeue(10_000_000, 1).len(), 1);
        assert!(q.dead_letters().is_empty());
    }
}
