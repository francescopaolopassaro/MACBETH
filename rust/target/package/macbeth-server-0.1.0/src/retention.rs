//! Retention by age and size of the main log and of the partitions: it moves the logical start of each log, below which
//! no reader gets anything. In a cluster the leader decides where the logs start and replicates that (`LT <log> <start>
//! ...`, the same as .NET; a log is `-` for the main one or `<topic>/<partition>`), so every node holds the same records;
//! the files go when a snapshot has been saved. Work queues are stores of their own here and are not touched.

use crate::{now_ms, State};
use macbeth_log::Log;
use std::io;

/// How the message logs roll and how long they keep records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Retention {
    /// Records older than this go. None: no limit.
    pub max_age_ms: Option<i64>,
    /// Size of the main log and of each partition, by whole segments. None: no limit.
    pub max_bytes: Option<u64>,
    /// A segment is rolled at this size (None: the default).
    pub segment_bytes: Option<u64>,
    /// A segment is rolled once its first record is this old.
    pub segment_age_ms: Option<i64>,
}

fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "bad retention entry")
}

impl State {
    /// Every log by name: `-`, then `<topic>/<partition>`.
    pub(crate) fn log_names(&self) -> io::Result<Vec<String>> {
        let mut names = vec!["-".to_string()];
        let mut topics = Vec::new();
        self.each_partitioned_named(|name, topic| {
            topics.push((name.to_string(), topic.partition_count()));
            Ok(())
        })?;
        topics.sort_unstable();
        names.extend(topics.into_iter().flat_map(|(name, count)| (0..count).map(move |p| format!("{name}/{p}"))));
        Ok(names)
    }

    /// Runs `apply` on the log of that name.
    pub(crate) fn with_log<T>(&self, name: &str, apply: impl FnOnce(&mut Log) -> io::Result<T>) -> io::Result<T> {
        if name == "-" {
            return apply(&mut self.log.lock().unwrap());
        }
        let (topic, partition) = name.split_once('/').ok_or_else(bad)?;
        let topic = self.partitioned(topic)?.ok_or_else(bad)?;
        let mut topic = topic.lock().unwrap();
        apply(topic.log_mut(partition.parse().map_err(|_| bad())?).ok_or_else(bad)?)
    }

    /// Where each log would start now, for those whose start moves.
    pub(crate) fn retention_plan(&self, now: i64) -> io::Result<Vec<(String, i64)>> {
        let r = self.retention;
        let mut plan = Vec::new();
        for name in self.log_names()? {
            let (current, start) = self.with_log(&name, |log| Ok((log.start_offset(), log.retention_start(now, r.max_age_ms, r.max_bytes)?)))?;
            if start > current {
                plan.push((name, start));
            }
        }
        Ok(plan)
    }

    /// Moves the start of the logs forward, on this node.
    pub(crate) fn trim(&self, trims: &[(String, i64)]) -> io::Result<()> {
        for (name, start) in trims {
            self.with_log(name, |log| if *start > log.start_offset() { log.set_start(*start) } else { Ok(()) })?;
        }
        Ok(())
    }

    /// Deletes the segments before the start of each log. In a cluster: only once a snapshot holds those starts.
    pub(crate) fn reclaim(&self) -> io::Result<usize> {
        let mut removed = 0;
        for name in self.log_names()? {
            removed += self.with_log(&name, Log::reclaim)?;
        }
        Ok(removed)
    }

    /// Applies the retention now. In a cluster only the leader trims. Returns the number of logs trimmed.
    pub fn apply_retention(&self) -> io::Result<usize> {
        if self.retention.max_age_ms.is_none() && self.retention.max_bytes.is_none() {
            return Ok(0);
        }
        let cluster = self.cluster.get();
        let in_groups = cluster.map_or(Ok(0), |c| c.retain_groups())?;
        if cluster.is_some_and(|c| !c.is_leader()) {
            return Ok(in_groups);
        }
        let plan = self.retention_plan(now_ms() as i64)?;
        if plan.is_empty() {
            return Ok(in_groups);
        }
        match cluster {
            // Refused when the leadership was just lost: the new leader does it.
            Some(cluster) => {
                let pairs: Vec<String> = plan.iter().map(|(name, start)| format!("{name} {start}")).collect();
                let _ = cluster.execute(format!("LT {}", pairs.join(" ")));
            }
            None => {
                self.trim(&plan)?;
                self.reclaim()?;
            }
        }
        Ok(in_groups + plan.len())
    }
}

/// `LT <log> <start> ...` of the replicated log. Logs this node does not have are ignored.
pub(crate) fn apply(state: &State, f: &[&str]) -> io::Result<String> {
    let names = state.log_names()?;
    let mut trims = Vec::new();
    for pair in f[1..].chunks(2) {
        let [name, start] = pair else { return Err(bad()) };
        if names.iter().any(|n| n == name) {
            trims.push((name.to_string(), start.parse().map_err(|_| bad())?));
        }
    }
    state.trim(&trims)?;
    Ok(format!("OK {}", trims.len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handle;
    use macbeth_core::frame::Envelope;
    use macbeth_log::groups::Groups;

    #[test]
    fn records_older_than_the_limit_are_gone_from_the_log_and_the_partitions() {
        const DAY: i64 = 86_400_000;
        let dir = std::env::temp_dir().join(format!("macbeth-retention-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let retention = Retention { max_age_ms: Some(7 * DAY), segment_age_ms: Some(DAY), ..Retention::default() };
        let mut log = Log::open(dir.join("data"), macbeth_log::DEFAULT_SEGMENT_BYTES).unwrap();
        log.set_segment_max_age(retention.segment_age_ms);
        let mut state = State::new(log, Groups::open(dir.join("g")).unwrap());
        state.retention = retention;
        state.partitioned_dir = dir.join("partitioned");
        std::fs::create_dir_all(&state.partitioned_dir).unwrap();
        let run = |line: &str| {
            let mut out = Vec::new();
            handle(line, &state, &mut out).unwrap();
            String::from_utf8(out).unwrap()
        };
        run("PCREATE orders 1");
        let now = now_ms() as i64;
        for (days, text) in [(10, "a"), (9, "b"), (0, "c")] {
            state.log.lock().unwrap().append(&Envelope::new("t", text.as_bytes().to_vec(), now - days * DAY)).unwrap();
        }
        state.with_log("orders/0", |log| log.append(&Envelope::new("orders", b"old".to_vec(), now - 30 * DAY)).map(drop)).unwrap();

        assert_eq!(state.apply_retention().unwrap(), 2);
        assert!(run("READ 0 10").starts_with("2 "));
        assert_eq!(run("READ 0 10").lines().count(), 2); // the record and END
        assert_eq!(run("PLAG orders g"), "OK 0\n");
        assert_eq!(run("GLAG g"), "LAG 1\n");
        assert!(run("PPUB orders - aGk=").starts_with("OK 0 1")); // offsets go on
        assert_eq!(state.apply_retention().unwrap(), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
