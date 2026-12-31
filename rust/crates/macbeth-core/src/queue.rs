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
    /// 0 to 9; a higher value is delivered first. Equal priorities keep their arrival order.
    pub priority: u8,
    /// The key it was published with.
    pub key: Option<String>,
    /// When it was enqueued, in milliseconds; 0 when not known.
    pub born_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub token: String,
    pub message: Message,
    pub attempt: u32,
    pub expires_at_ms: u64,
}

/// The start of a payload that carries more than the body (a message published over AMQP with properties):
/// the magic, two short strings, a long string, then the body.
pub const WRAPPED: &[u8] = b"\0MBQ1";

/// The body of a queued message, or the payload as it is when there is nothing in front of it.
pub fn body_of(payload: &[u8]) -> &[u8] {
    let unwrap = || -> Option<&[u8]> {
        let mut rest = payload.strip_prefix(WRAPPED)?;
        for _ in 0..2 {
            rest = rest.get(1 + usize::from(*rest.first()?)..)?;
        }
        let properties = u32::from_be_bytes(rest.get(..4)?.try_into().ok()?) as usize;
        rest.get(4usize.checked_add(properties)?..)
    };
    unwrap().unwrap_or(payload)
}

/// A state change that a durable owner must journal: a message became dead, or a dead message went back to ready.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueEvent {
    Dead(u64),
    Revived(u64),
    /// A nack set a delay: the message is hidden until `visible_at_ms`.
    Delayed(u64, u64),
    /// A delay ended: the message is ready again.
    Promoted(u64),
    /// A message was delivered; `attempt` is its delivery number.
    Attempt(u64, u32),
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

/// One piece of the whole state of a queue, for a replica's snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Saved {
    Counters { next_offset: u64, token_seq: u64, ttl_ms: Option<u64>, max_length: Option<usize>, reject: bool },
    Ready(Message),
    Delayed { visible_at_ms: u64, message: Message, attempts: u32 },
    Leased(Lease),
    Dead(Message),
    Attempts { offset: u64, attempts: u32 },
    EnqueuedAt { offset: u64, at_ms: u64 },
    ClientData(String),
}

#[derive(Debug, Default)]
pub struct WorkQueue {
    options: Option<QueueOptions>,
    /// Kept with the queue for whoever serves it (the AMQP server); the queue does not read it.
    client_data: Option<String>,
    reject: bool,
    next_offset: u64,
    ready: VecDeque<Message>,
    delayed: Vec<(u64, Message, u32)>, // (visible_at_ms, message, attempts)
    leased: HashMap<String, Lease>,
    attempts: HashMap<u64, u32>,
    dead: Vec<Message>,
    token_seq: u64,
    ttl_ms: Option<u64>,
    max_length: Option<usize>,
    enqueued_at: HashMap<u64, u64>,
    events: Vec<QueueEvent>,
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

    /// The most messages that may be ready: past it, the oldest of the lowest priority are dead-lettered. Leased and
    /// delayed messages do not count. None means no limit.
    pub fn set_max_length(&mut self, max_length: Option<usize>) {
        self.max_length = max_length;
    }

    /// With a maximum length: a full queue refuses what is put into it instead of dead-lettering its oldest.
    pub fn set_reject_when_full(&mut self, reject: bool) {
        self.reject = reject;
    }

    /// True when the queue refuses what is put straight into it now. The queue itself takes what it is given: whoever
    /// puts it there asks first.
    pub fn is_full(&self) -> bool {
        self.reject && self.max_length.is_some_and(|max| self.ready.len() >= max)
    }

    /// Replaces the options of the queue; its messages stay. Call `apply_length` after changing the limit.
    pub fn set_options(&mut self, options: QueueOptions) {
        self.options = Some(options);
    }

    /// Applies the length limit now.
    pub fn apply_length(&mut self) {
        self.trim();
    }

    fn trim(&mut self) {
        if self.reject {
            return;
        }
        let Some(max) = self.max_length else { return };
        while self.ready.len() > max {
            let Some(at) = self.ready.iter().enumerate().min_by_key(|(_, m)| (m.priority, m.offset)).map(|(at, _)| at) else { return };
            let Some(message) = self.ready.remove(at) else { return };
            self.push_dead(message);
        }
    }

    /// The time a message was enqueued at, restored from a journal: its TTL counts from then.
    pub fn restore_enqueued_at(&mut self, offset: u64, at_ms: u64) {
        self.enqueued_at.insert(offset, at_ms);
    }

    /// Enqueue with the current time, so that the TTL can be applied.
    pub fn enqueue_at(&mut self, now_ms: u64, topic: &str, payload: &[u8]) -> u64 {
        self.enqueue_with_priority(now_ms, topic, payload, 0)
    }

    /// Enqueue with a priority from 0 (lowest) to 9 (highest). Values above 9 are clamped.
    pub fn enqueue_with_priority(&mut self, now_ms: u64, topic: &str, payload: &[u8], priority: u8) -> u64 {
        self.enqueue_keyed(now_ms, topic, payload, priority, None)
    }

    /// Enqueue a message that keeps the key it was published with.
    pub fn enqueue_keyed(&mut self, now_ms: u64, topic: &str, payload: &[u8], priority: u8, key: Option<&str>) -> u64 {
        let offset = self.next_offset;
        self.next_offset += 1;
        self.enqueued_at.insert(offset, now_ms);
        let priority = priority.min(9);
        let key = key.map(str::to_string);
        self.ready.push_back(Message { offset, topic: topic.to_string(), payload: payload.to_vec(), priority, key, born_ms: now_ms });
        self.trim();
        offset
    }

    fn push_dead(&mut self, message: Message) {
        self.attempts.remove(&message.offset);
        self.enqueued_at.remove(&message.offset);
        self.events.push(QueueEvent::Dead(message.offset));
        self.dead.push(message);
    }

    /// Returns and clears the state changes since the last call, in order. Durable owners journal them.
    pub fn take_events(&mut self) -> Vec<QueueEvent> {
        std::mem::take(&mut self.events)
    }

    /// Restores the delivery count of a message that is ready or delayed (from a journal).
    pub fn restore_attempts(&mut self, offset: u64, attempt: u32) {
        self.attempts.insert(offset, attempt);
    }

    /// Restores a delayed message from a journal: it becomes ready at `visible_at_ms`.
    pub fn restore_delayed(&mut self, offset: u64, topic: &str, payload: &[u8], priority: u8, visible_at_ms: u64) {
        self.ensure_next_offset(offset + 1);
        let message = Message { offset, topic: topic.to_string(), payload: payload.to_vec(), priority: priority.min(9), key: None, born_ms: 0 };
        self.delayed.push((visible_at_ms, message, 0));
    }

    /// Restores a dead message from a journal (it stays dead, it is not delivered).
    pub fn restore_dead(&mut self, offset: u64, topic: &str, payload: &[u8], priority: u8) {
        self.ensure_next_offset(offset + 1);
        self.dead.push(Message { offset, topic: topic.to_string(), payload: payload.to_vec(), priority: priority.min(9), key: None, born_ms: 0 });
    }

    /// Restores a message with a known offset (used when replaying a durable journal). Ready at once.
    pub fn enqueue_restored(&mut self, offset: u64, topic: &str, payload: &[u8], priority: u8) {
        self.ensure_next_offset(offset + 1);
        self.ready.push_back(Message { offset, topic: topic.to_string(), payload: payload.to_vec(), priority: priority.min(9), key: None, born_ms: 0 });
    }

    /// Restores the key of a message that is ready, delayed or dead (from a journal).
    pub fn restore_key(&mut self, offset: u64, key: &str) {
        let delayed = self.delayed.iter_mut().map(|d| &mut d.1);
        if let Some(message) = self.ready.iter_mut().chain(delayed).chain(self.dead.iter_mut()).find(|m| m.offset == offset) {
            message.key = Some(key.to_string());
        }
    }

    /// The key of the message behind a lease token.
    pub fn lease_key(&self, token: &str) -> Option<&str> {
        self.leased.get(token).and_then(|l| l.message.key.as_deref())
    }

    /// Makes sure the next offset assigned is at least `next`, so that offsets are never reused after a restore.
    pub fn ensure_next_offset(&mut self, next: u64) {
        if next > self.next_offset {
            self.next_offset = next;
        }
    }

    /// Offset of the message behind a lease token, if the lease is active.
    pub fn lease_offset(&self, token: &str) -> Option<u64> {
        self.leased.get(token).map(|l| l.message.offset)
    }

    /// Removes the next message to deliver: the highest priority, and the earliest one among equals.
    fn take_next(&mut self) -> Option<Message> {
        let mut best: Option<usize> = None;
        for (i, m) in self.ready.iter().enumerate() {
            match best {
                None => best = Some(i),
                Some(b) if m.priority > self.ready[b].priority => best = Some(i),
                _ => {}
            }
        }
        best.and_then(|i| self.ready.remove(i))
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
                self.push_dead(message);
            } else {
                kept.push_back(message);
            }
        }
        self.ready = kept;
    }

    /// Reclaims expired leases and delayed messages that are due. Called by dequeue.
    fn promote(&mut self, now_ms: u64) {
        self.expire_ready(now_ms);
        // In offset order (latest first, as each goes to the front): replicas must requeue identically.
        let mut expired: Vec<(u64, String)> = self
            .leased
            .iter()
            .filter(|(_, l)| l.expires_at_ms <= now_ms)
            .map(|(t, l)| (l.message.offset, t.clone()))
            .collect();
        expired.sort_unstable_by(|a, b| b.cmp(a));
        for (_, token) in expired {
            if let Some(lease) = self.leased.remove(&token) {
                self.requeue_or_dead(lease.message, lease.attempt);
            }
        }
        let mut i = 0;
        while i < self.delayed.len() {
            if self.delayed[i].0 <= now_ms {
                let (_, message, _) = self.delayed.remove(i);
                self.events.push(QueueEvent::Promoted(message.offset));
                self.ready.push_back(message);
            } else {
                i += 1;
            }
        }
        self.trim();
    }

    fn requeue_or_dead(&mut self, message: Message, attempts: u32) {
        if attempts >= self.opts().max_deliveries {
            self.push_dead(message);
        } else {
            self.ready.push_front(message);
        }
    }

    /// Leases up to `max` ready messages. Returns them with their attempt number.
    pub fn dequeue(&mut self, now_ms: u64, max: usize) -> Vec<Lease> {
        let lease_ms = self.opts().lease_ms;
        self.dequeue_for(now_ms, max, lease_ms)
    }

    /// Like `dequeue`, with leases of their own length. With `max` 0 it only does what is due: expired leases,
    /// delayed messages, TTL and maximum length.
    pub fn dequeue_for(&mut self, now_ms: u64, max: usize, lease_ms: u64) -> Vec<Lease> {
        self.promote(now_ms);
        let max_deliveries = self.opts().max_deliveries;
        let mut out = Vec::new();
        while out.len() < max {
            let Some(message) = self.take_next() else { break };
            let attempt = self.attempts.get(&message.offset).copied().unwrap_or(0) + 1;
            if attempt > max_deliveries {
                self.push_dead(message);
                continue;
            }
            self.attempts.insert(message.offset, attempt);
            self.events.push(QueueEvent::Attempt(message.offset, attempt));
            self.token_seq += 1;
            let token = format!("{:x}-{}", message.offset, self.token_seq);
            let lease = Lease { token: token.clone(), message, attempt, expires_at_ms: now_ms.saturating_add(lease_ms) };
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
                self.enqueued_at.remove(&lease.message.offset);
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
            self.push_dead(lease.message);
        } else if delay_ms == 0 {
            self.ready.push_front(lease.message);
        } else {
            let visible_at = now_ms + delay_ms;
            self.events.push(QueueEvent::Delayed(lease.message.offset, visible_at));
            self.delayed.push((visible_at, lease.message, attempts));
        }
        true
    }

    /// Refuses a leased message for good: it moves to the dead-letter list at once.
    pub fn reject(&mut self, token: &str) -> bool {
        let Some(lease) = self.leased.remove(token) else { return false };
        self.push_dead(lease.message);
        true
    }

    /// Removes the messages that wait, ready or delayed, and returns their offsets. Leased ones stay.
    pub fn purge(&mut self) -> Vec<u64> {
        let delayed = self.delayed.drain(..).map(|(_, message, _)| message);
        let gone: Vec<u64> = self.ready.drain(..).chain(delayed).map(|m| m.offset).collect();
        for offset in &gone {
            self.attempts.remove(offset);
            self.enqueued_at.remove(offset);
        }
        gone
    }

    /// Takes out up to `max` dead letters, oldest first, for whoever forwards them.
    pub fn take_dead(&mut self, max: usize) -> Vec<Message> {
        let take = max.min(self.dead.len());
        self.dead.drain(..take).collect()
    }

    /// Dead-lettered messages, oldest first.
    /// Topic and payload of a dead message, to publish it on a dead-letter topic.
    pub fn dead_message(&self, offset: u64) -> Option<(String, Vec<u8>)> {
        self.dead.iter().find(|m| m.offset == offset).map(|m| (m.topic.clone(), m.payload.clone()))
    }

    pub fn dead_letters(&self) -> &[Message] {
        &self.dead
    }

    /// Moves up to `max` dead letters back to the ready list, with fresh attempt counts.
    pub fn replay_dead_letters(&mut self, max: usize) -> usize {
        let take = max.min(self.dead.len());
        let moved: Vec<Message> = self.dead.drain(..take).collect();
        for message in moved.iter() {
            self.attempts.remove(&message.offset);
            self.events.push(QueueEvent::Revived(message.offset));
        }
        let n = moved.len();
        for message in moved.into_iter().rev() {
            self.ready.push_front(message);
        }
        n
    }

    /// True when a dequeue at `now_ms` may give something.
    pub fn has_due(&self, now_ms: u64) -> bool {
        !self.ready.is_empty()
            || self.delayed.iter().any(|d| d.0 <= now_ms)
            || self.leased.values().any(|l| l.expires_at_ms <= now_ms)
    }

    pub fn options(&self) -> QueueOptions {
        self.opts()
    }

    /// The whole state, in an order that does not depend on hashing.
    pub fn client_data(&self) -> Option<&str> {
        self.client_data.as_deref()
    }

    pub fn set_client_data(&mut self, data: Option<String>) {
        self.client_data = data;
    }

    /// True when time or the length limit would change the queue, also if nobody asks for messages.
    pub fn expiry_due(&self, now_ms: u64) -> bool {
        self.delayed.iter().any(|(at, ..)| *at <= now_ms)
            || self.leased.values().any(|l| l.expires_at_ms <= now_ms)
            || self.max_length.is_some_and(|max| self.ready.len() > max)
            || self.ttl_ms.is_some_and(|ttl| self.ready.iter().any(|m| self.enqueued_at.get(&m.offset).is_some_and(|&at| now_ms.saturating_sub(at) > ttl)))
    }

    /// Gives back what is held on a lease longer than 30 days: leases kept by connections, when the node that had
    /// the connections is gone. Returns how many.
    pub fn release_held(&mut self, now_ms: u64) -> usize {
        let limit = now_ms.saturating_add(30 * 24 * 3600 * 1000);
        let mut held: Vec<(u64, String)> = self.leased.values().filter(|l| l.expires_at_ms > limit).map(|l| (l.message.offset, l.token.clone())).collect();
        // Latest first, as each goes to the front.
        held.sort_unstable_by(|a, b| b.cmp(a));
        for (_, token) in &held {
            self.nack(now_ms, token, 0);
        }
        held.len()
    }

    /// Removes dead letters that were sent elsewhere.
    pub fn drop_dead(&mut self, offsets: &[u64]) {
        self.dead.retain(|m| !offsets.contains(&m.offset));
    }

    pub fn export(&self) -> Vec<Saved> {
        let mut out = vec![Saved::Counters { next_offset: self.next_offset, token_seq: self.token_seq, ttl_ms: self.ttl_ms, max_length: self.max_length, reject: self.reject }];
        out.extend(self.client_data.clone().map(Saved::ClientData));
        out.extend(self.ready.iter().cloned().map(Saved::Ready));
        out.extend(self.delayed.iter().map(|(at, m, n)| Saved::Delayed { visible_at_ms: *at, message: m.clone(), attempts: *n }));
        let mut leased: Vec<&Lease> = self.leased.values().collect();
        leased.sort_unstable_by_key(|l| l.message.offset);
        out.extend(leased.into_iter().cloned().map(Saved::Leased));
        out.extend(self.dead.iter().cloned().map(Saved::Dead));
        let mut attempts: Vec<_> = self.attempts.iter().collect();
        attempts.sort_unstable();
        out.extend(attempts.into_iter().map(|(&offset, &attempts)| Saved::Attempts { offset, attempts }));
        let mut born: Vec<_> = self.enqueued_at.iter().collect();
        born.sort_unstable();
        out.extend(born.into_iter().map(|(&offset, &at_ms)| Saved::EnqueuedAt { offset, at_ms }));
        out
    }

    /// Puts back one piece of `export`, in the same order, into a new queue.
    pub fn import(&mut self, saved: Saved) {
        match saved {
            Saved::Counters { next_offset, token_seq, ttl_ms, max_length, reject } => {
                self.reject = reject;
                (self.next_offset, self.token_seq, self.ttl_ms, self.max_length) = (next_offset, token_seq, ttl_ms, max_length);
            }
            Saved::Ready(message) => self.ready.push_back(message),
            Saved::ClientData(data) => self.client_data = Some(data),
            Saved::Delayed { visible_at_ms, message, attempts } => self.delayed.push((visible_at_ms, message, attempts)),
            Saved::Leased(lease) => {
                self.leased.insert(lease.token.clone(), lease);
            }
            Saved::Dead(message) => self.dead.push(message),
            Saved::Attempts { offset, attempts } => {
                self.attempts.insert(offset, attempts);
            }
            Saved::EnqueuedAt { offset, at_ms } => {
                self.enqueued_at.insert(offset, at_ms);
            }
        }
    }

    /// Leases that ran out and were not given back yet.
    pub fn expired_leases(&self, now_ms: u64) -> usize {
        self.leased.values().filter(|l| l.expires_at_ms <= now_ms).count()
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
    fn nothing_is_kept_about_a_message_that_is_gone() {
        let mut q = queue(1);
        q.enqueue_at(5, "t/a", b"acked");
        q.enqueue_at(5, "t/a", b"dead");
        let leases = q.dequeue(10, 2);
        assert!(q.ack(&leases[0].token));
        assert!(q.nack(10, &leases[1].token, 0));
        assert_eq!(q.stats().dead, 1);
        let per_message = q.export().into_iter().filter(|s| matches!(s, Saved::Attempts { .. } | Saved::EnqueuedAt { .. })).count();
        assert_eq!(per_message, 0);
    }

    #[test]
    fn past_the_maximum_length_the_oldest_of_the_lowest_priority_are_dead_lettered() {
        let mut q = queue(3);
        q.set_max_length(Some(2));
        q.enqueue_with_priority(1, "t/a", b"urgent", 9);
        q.enqueue_at(2, "t/a", b"old");
        q.enqueue_at(3, "t/a", b"new");
        assert_eq!(q.dead_letters().iter().map(|m| m.payload.clone()).collect::<Vec<_>>(), [b"old".to_vec()]);
        let leases = q.dequeue(10, 5);
        assert_eq!(leases.iter().map(|l| l.message.payload.clone()).collect::<Vec<_>>(), [b"urgent".to_vec(), b"new".to_vec()]);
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
    fn the_key_and_the_time_stay_with_the_message_until_the_dead_letters() {
        let mut q = queue(1);
        q.enqueue_keyed(77, "t", b"x", 0, Some("k1"));
        let lease = q.dequeue(100, 1).remove(0);
        assert_eq!((lease.message.key.as_deref(), lease.message.born_ms), (Some("k1"), 77));
        assert_eq!(q.lease_key(&lease.token), Some("k1"));
        assert!(q.reject(&lease.token));
        assert_eq!(q.dead_letters()[0].key.as_deref(), Some("k1"));
    }

    #[test]
    fn no_ttl_means_no_expiry() {
        let mut q = queue(5);
        q.enqueue_at(0, "t", b"x");
        assert_eq!(q.dequeue(10_000_000, 1).len(), 1);
        assert!(q.dead_letters().is_empty());
    }

    #[test]
    fn higher_priority_is_dequeued_first_and_ties_keep_arrival_order() {
        let mut q = WorkQueue::new(QueueOptions::default()).unwrap();
        q.enqueue_with_priority(0, "jobs", b"low1", 0);
        q.enqueue_with_priority(0, "jobs", b"high", 9);
        q.enqueue_with_priority(0, "jobs", b"low2", 0);
        q.enqueue_with_priority(0, "jobs", b"mid", 5);
        let order: Vec<Vec<u8>> = q.dequeue(0, 4).into_iter().map(|l| l.message.payload).collect();
        assert_eq!(order, vec![b"high".to_vec(), b"mid".to_vec(), b"low1".to_vec(), b"low2".to_vec()]);
    }
}
