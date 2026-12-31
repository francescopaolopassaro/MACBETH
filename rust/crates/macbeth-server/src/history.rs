//! The last hour of the broker, one sample every five seconds, in memory: what the charts of the administration pages
//! show. It starts again with the server, and each node of a cluster has its own. The same JSON as the .NET server.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::json::quote;
use crate::State;

pub const EVERY: Duration = Duration::from_secs(5);
const KEPT: usize = 720;

/// Processor time used by this process so far, and the memory it holds. Zero where the system does not say.
#[cfg(target_os = "linux")]
fn usage() -> (Duration, u64) {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // The fields after the name, which is in parentheses: utime and stime are the 12th and 13th of them,
    // in hundredths of a second.
    let fields: Vec<u64> = stat.rsplit_once(')').map_or("", |s| s.1).split_whitespace().skip(11).take(2).filter_map(|f| f.parse().ok()).collect();
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kib: u64 = status.lines().find_map(|l| l.strip_prefix("VmRSS:")).and_then(|v| v.trim().trim_end_matches(" kB").trim().parse().ok()).unwrap_or(0);
    (Duration::from_millis(fields.iter().sum::<u64>() * 10), kib * 1024)
}

#[cfg(windows)]
fn usage() -> (Duration, u64) {
    #[repr(C)]
    #[derive(Default)]
    struct FileTime {
        low: u32,
        high: u32,
    }
    #[repr(C)]
    #[derive(Default)]
    struct MemoryCounters {
        size: u32,
        page_faults: u32,
        peak_working_set: usize,
        working_set: usize,
        quota: [usize; 4],
        pagefile: usize,
        peak_pagefile: usize,
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GetCurrentProcess() -> isize;
        fn GetProcessTimes(process: isize, created: *mut FileTime, exited: *mut FileTime, kernel: *mut FileTime, user: *mut FileTime) -> i32;
        fn K32GetProcessMemoryInfo(process: isize, counters: *mut MemoryCounters, size: u32) -> i32;
    }
    let hundred_ns = |t: &FileTime| (u64::from(t.high) << 32) | u64::from(t.low);
    let (mut created, mut exited, mut kernel, mut user) = (FileTime::default(), FileTime::default(), FileTime::default(), FileTime::default());
    let mut memory = MemoryCounters { size: std::mem::size_of::<MemoryCounters>() as u32, ..MemoryCounters::default() };
    // SAFETY: the pseudo handle of this process is always valid, and each pointer is to a local of the layout and size
    // the function is told about.
    unsafe {
        let process = GetCurrentProcess();
        GetProcessTimes(process, &mut created, &mut exited, &mut kernel, &mut user);
        K32GetProcessMemoryInfo(process, &mut memory, memory.size);
    }
    (Duration::from_nanos((hundred_ns(&kernel) + hundred_ns(&user)) * 100), memory.working_set as u64)
}

#[cfg(target_os = "macos")]
fn usage() -> (Duration, u64) {
    #[repr(C)]
    #[derive(Default, Clone, Copy)]
    struct TimeValue {
        seconds: i64,
        micros: i32,
    }
    /// `struct rusage`: the two times, then fourteen counters that are not used here.
    #[repr(C)]
    #[derive(Default)]
    struct ResourceUsage {
        user: TimeValue,
        system: TimeValue,
        counters: [i64; 14],
    }
    /// `struct rusage_info_v0` of libproc.
    #[repr(C)]
    #[derive(Default)]
    struct ProcessInfo {
        uuid: [u8; 16],
        user_time: u64,
        system_time: u64,
        idle_wakeups: u64,
        interrupt_wakeups: u64,
        pageins: u64,
        wired_size: u64,
        resident_size: u64,
        phys_footprint: u64,
        start: u64,
        exit: u64,
    }
    extern "C" {
        fn getrusage(who: i32, usage: *mut ResourceUsage) -> i32;
        fn getpid() -> i32;
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut ProcessInfo) -> i32;
    }
    let mut times = ResourceUsage::default();
    let mut info = ProcessInfo::default();
    // SAFETY: each pointer is to a local with the layout the system writes: `rusage` for RUSAGE_SELF (0), and
    // `rusage_info_v0` for the flavor RUSAGE_INFO_V0 (0). A call that fails leaves the zeros.
    unsafe {
        getrusage(0, &mut times);
        proc_pid_rusage(getpid(), 0, &mut info);
    }
    // The processor times of `rusage_info` are in ticks of the machine, those of `rusage` in seconds: the latter.
    let of = |t: TimeValue| Duration::from_secs(t.seconds as u64) + Duration::from_micros(t.micros as u64);
    (of(times.user) + of(times.system), info.resident_size)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn usage() -> (Duration, u64) {
    (Duration::ZERO, 0)
}

/// Takes the samples; `before` is the processor time at the sample before.
pub struct Sampler {
    before: (Duration, Instant),
}

impl Sampler {
    pub fn new() -> Self {
        Self { before: (usage().0, Instant::now()) }
    }

    pub fn sample(&mut self, state: &State) {
        let mut queues = BTreeMap::new();
        for (name, queue) in state.queues.lock().unwrap().iter() {
            let s = queue.stats();
            queues.insert(name.clone(), (s.ready, s.leased, s.delayed, s.dead));
        }
        let queues: Vec<String> = queues
            .iter()
            .map(|(name, (ready, leased, delayed, dead))| format!("{}:{{\"ready\":{ready},\"leased\":{leased},\"delayed\":{delayed},\"dead\":{dead}}}", quote(name)))
            .collect();

        let streams: Vec<String> = state.streams.lock().unwrap().rules.keys().cloned().collect();
        let (end, start) = {
            let log = state.log.lock().unwrap();
            (log.next_offset(), log.start_offset())
        };
        let mut lag = Vec::new();
        {
            let groups = state.groups.lock().unwrap();
            let names = groups.list().unwrap_or_default();
            for stream in &streams {
                let prefix = crate::admin::stream_group(stream, "");
                for full in names.iter().filter(|n| n.starts_with(&prefix)) {
                    if let Ok(at) = groups.committed(full) {
                        lag.push(format!("{}:{}", quote(&format!("{stream} / {}", &full[prefix.len()..])), (end - at.max(start)).max(0)));
                    }
                }
            }
        }

        let ((used, memory), now) = (usage(), Instant::now());
        let elapsed = now.duration_since(self.before.1).as_secs_f64();
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
        let cpu = if elapsed > 0.0 { (used.saturating_sub(self.before.0).as_secs_f64() / elapsed / cores * 100.0).clamp(0.0, 100.0) } else { 0.0 };
        self.before = (used, now);
        let time = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis());

        let sample = format!(
            "{{\"timeMs\":{time},\"messages\":{end},\"mqttSessions\":{},\"memoryBytes\":{memory},\"cpuPercent\":{cpu:.2},\"queues\":{{{}}},\"lag\":{{{}}}}}",
            state.mqtt_connected.load(Ordering::Relaxed),
            queues.join(","),
            lag.join(",")
        );
        let mut history = state.history.lock().unwrap();
        history.push_back(sample);
        while history.len() > KEPT {
            history.pop_front();
        }
    }
}

/// The samples as a JSON array, the oldest first.
pub fn json(state: &State) -> String {
    let history = state.history.lock().unwrap();
    format!("[{}]", history.iter().map(String::as_str).collect::<Vec<_>>().join(","))
}

/// Samples until the process ends.
pub fn run(state: &State) {
    let mut sampler = Sampler::new();
    loop {
        sampler.sample(state);
        std::thread::sleep(EVERY);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_history_keeps_an_hour_and_knows_what_the_process_uses() {
        let dir = std::env::temp_dir().join(format!("macbeth-history-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log = macbeth_log::Log::open(dir.join("data"), macbeth_log::DEFAULT_SEGMENT_BYTES).unwrap();
        let state = State::new(log, crate::Groups::open(dir.join("data.groups")).unwrap());
        let mut sampler = Sampler::new();
        for _ in 0..KEPT + 3 {
            sampler.sample(&state);
        }
        assert_eq!(state.history.lock().unwrap().len(), KEPT);
        assert!(json(&state).starts_with("[{\"timeMs\":"));
        if cfg!(any(windows, target_os = "linux", target_os = "macos")) {
            assert!(usage().1 > 100_000);
            // Processor time grows while the process works.
            let (before, started) = (usage().0, Instant::now());
            while usage().0 <= before {
                assert!(started.elapsed() < Duration::from_secs(10), "no processor time is counted");
                std::hint::black_box((0..100_000u64).sum::<u64>());
            }
        }
    }
}
