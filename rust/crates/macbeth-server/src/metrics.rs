//! `GET /metrics` in the Prometheus text format, on its own port (`--metrics-port`). When the line protocol has a
//! token, the request must carry it: `Authorization: Bearer <token>`.

use crate::State;
use macbeth_core::password::equal_ct;
use std::fmt::Write as _;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

/// The current values. Names are the same as those of the .NET broker.
pub fn render(state: &State) -> io::Result<String> {
    let mut out = String::new();
    let _ = writeln!(out, "# TYPE macbeth_log_next_offset gauge\nmacbeth_log_next_offset {}", state.log.lock().unwrap().next_offset());
    {
        let queues = state.queues.lock().unwrap();
        let mut names: Vec<&String> = queues.keys().collect();
        names.sort();
        for name in names {
            let s = queues[name].stats();
            for (kind, value) in [("ready", s.ready), ("delayed", s.delayed), ("inflight", s.leased), ("dead", s.dead)] {
                let _ = writeln!(out, "macbeth_queue_{kind}{{queue=\"{name}\"}} {value}");
            }
        }
    }
    let groups = state.groups.lock().unwrap();
    let end = state.log.lock().unwrap().next_offset();
    let _ = writeln!(out, "# TYPE macbeth_group_lag gauge");
    for group in groups.list()? {
        if let Some((stream, name)) = group.strip_prefix("s~").and_then(|rest| rest.split_once('~')) {
            let _ = writeln!(out, "macbeth_group_lag{{group=\"{name}\",stream=\"{stream}\"}} {}", (end - groups.committed(&group)?).max(0));
            continue;
        }
        let _ = writeln!(out, "macbeth_group_lag{{group=\"{group}\"}} {}", (end - groups.committed(&group)?).max(0));
    }
    drop(groups);
    let bytes = state.log.lock().unwrap().total_bytes()?;
    let _ = writeln!(out, "# TYPE macbeth_log_bytes gauge\nmacbeth_log_bytes {bytes}");
    let mut topics: Vec<String> = match std::fs::read_dir(&state.partitioned_dir) {
        Ok(entries) => entries.filter_map(|e| Some(e.ok()?.file_name().to_str()?.strip_prefix("t-")?.to_string())).collect(),
        Err(_) => Vec::new(), // none made yet
    };
    topics.sort();
    for name in topics {
        let Some(topic) = state.partitioned(&name)? else { continue };
        let topic = topic.lock().unwrap();
        let _ = writeln!(out, "macbeth_partitioned_bytes{{topic=\"{name}\"}} {}", topic.total_bytes()?);
        for group in topic.group_names() {
            let _ = writeln!(out, "macbeth_partition_lag{{topic=\"{name}\",group=\"{group}\"}} {}", topic.lag(&group));
        }
    }
    if let Some(cluster) = state.cluster.get() {
        let _ = writeln!(out, "# TYPE macbeth_cluster_leader gauge\nmacbeth_cluster_leader {}", u8::from(cluster.is_leader()));
    }
    Ok(out)
}

fn answer(stream: TcpStream, state: &State) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut reader = BufReader::new((&stream).take(8 * 1024));
    let mut request = String::new();
    reader.read_line(&mut request)?;
    let mut authorized = state.line_token.is_none();
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 || header.trim().is_empty() {
            break;
        }
        if let (Some((name, value)), Some(token)) = (header.split_once(':'), state.line_token.as_deref()) {
            if name.eq_ignore_ascii_case("authorization") {
                authorized = value.trim().strip_prefix("Bearer ").is_some_and(|sent| equal_ct(sent.as_bytes(), token.as_bytes()));
            }
        }
    }
    let (status, body) = if !request.starts_with("GET /metrics ") {
        ("404 Not Found", String::new())
    } else if !authorized {
        ("401 Unauthorized", String::new())
    } else {
        ("200 OK", render(state)?)
    };
    write!(&stream, "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
}

/// Serves until the process ends, one request at a time.
pub fn serve(listener: TcpListener, state: Arc<State>) {
    for stream in listener.incoming().flatten() {
        if let Err(e) = answer(stream, &state) {
            eprintln!("metrics: {e}");
        }
    }
}
