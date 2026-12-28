//! Bounded overflow publishing, the same rules as the .NET `SpillingPublisher`:
//! try to send with retries; if the target stays unavailable, spill the message to an overflow sink.
//! When the overflow is full, refuse loudly instead of growing without limit.

#[derive(Debug, PartialEq, Eq)]
pub enum SpillError<E> {
    /// The overflow already holds `max_spilled` messages. The caller must slow down.
    OverflowFull,
    /// The overflow sink itself failed.
    Sink(E),
}

pub struct SpillingPublisher {
    max_spilled: usize,
    spilled: usize,
}

impl SpillingPublisher {
    pub fn new(max_spilled: usize) -> Option<Self> {
        if max_spilled == 0 {
            return None;
        }
        Some(Self { max_spilled, spilled: 0 })
    }

    /// Messages spilled and not yet drained.
    pub fn spilled(&self) -> usize {
        self.spilled
    }

    /// `send` is tried first; on a transient failure `spill` takes the message.
    /// Returns Ok(true) when sent directly, Ok(false) when spilled.
    pub fn publish<E, S, P>(&mut self, mut send: S, mut spill: P, is_transient: impl Fn(&E) -> bool) -> Result<bool, SpillError<E>>
    where
        S: FnMut() -> Result<(), E>,
        P: FnMut() -> Result<(), E>,
    {
        match send() {
            Ok(()) => Ok(true),
            Err(e) if is_transient(&e) => {
                if self.spilled >= self.max_spilled {
                    return Err(SpillError::OverflowFull);
                }
                spill().map_err(SpillError::Sink)?;
                self.spilled += 1;
                Ok(false)
            }
            Err(e) => Err(SpillError::Sink(e)),
        }
    }

    /// Call after an overflow message was delivered to its real target.
    pub fn mark_drained(&mut self) {
        self.spilled = self.spilled.saturating_sub(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    enum E {
        Busy,
        Bad,
    }

    #[test]
    fn direct_send_does_not_spill() {
        let mut p = SpillingPublisher::new(2).unwrap();
        let mut spilled = 0;
        assert_eq!(p.publish(|| Ok::<(), E>(()), || { spilled += 1; Ok(()) }, |_| true), Ok(true));
        assert_eq!(spilled, 0);
        assert_eq!(p.spilled(), 0);
    }

    #[test]
    fn transient_failure_spills_and_full_overflow_refuses() {
        let mut p = SpillingPublisher::new(2).unwrap();
        assert_eq!(p.publish(|| Err(E::Busy), || Ok(()), |e| *e == E::Busy), Ok(false));
        assert_eq!(p.publish(|| Err(E::Busy), || Ok(()), |e| *e == E::Busy), Ok(false));
        assert_eq!(p.publish(|| Err(E::Busy), || Ok(()), |e| *e == E::Busy), Err(SpillError::OverflowFull));
        assert_eq!(p.spilled(), 2);
        p.mark_drained();
        assert_eq!(p.publish(|| Err(E::Busy), || Ok(()), |e| *e == E::Busy), Ok(false));
    }

    #[test]
    fn permanent_failure_is_not_spilled() {
        let mut p = SpillingPublisher::new(2).unwrap();
        assert_eq!(p.publish(|| Err(E::Bad), || panic!("must not spill"), |e| *e == E::Busy), Err(SpillError::Sink(E::Bad)));
        assert_eq!(p.spilled(), 0);
    }

    #[test]
    fn zero_capacity_is_rejected() {
        assert!(SpillingPublisher::new(0).is_none());
    }
}
