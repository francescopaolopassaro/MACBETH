//! The rest of the HTTP API of the .NET server: retained messages, streams, topic ACL, services, the state of
//! tenants and maintenance.

use crate::acl_changes::Change;
use crate::admin::{is_valid_name, read_stream, stream_group, Rule};
use crate::http::{body, error, field, integer, ok, refused, required, status, word, Reply, Request};
use crate::json::{quote, Json};
use crate::{run_line, State};
use macbeth_core::acl::{Action, Rule as AclRule};
use std::collections::BTreeMap;

/// How long after its last status a service instance counts as live.
const LIVE_MS: i64 = 30_000;

fn payload_text(data: &[u8]) -> String {
    quote(&String::from_utf8_lossy(macbeth_core::queue::body_of(data)))
}

fn nullable(text: Option<&str>) -> String {
    text.map_or_else(|| "null".to_string(), quote)
}

fn retained(state: &State, request: &Request) -> Result<Reply, Reply> {
    let filter = request.query("filter").unwrap_or("#");
    if !macbeth_core::topic::is_valid_filter(filter) {
        return Err(error(400, "bad topic filter"));
    }
    let found: Vec<String> = state
        .retained_for(filter)
        .into_iter()
        .map(|(topic, kept)| format!("{{\"topic\":{},\"key\":{},\"timestampMs\":{},\"payload\":{}}}", quote(&topic), nullable(kept.key.as_deref()), kept.at_ms, payload_text(&kept.payload)))
        .collect();
    Ok(ok(format!("[{}]", found.join(","))))
}

fn name_of(text: &str) -> Result<&str, Reply> {
    is_valid_name(text).then_some(text).ok_or_else(|| error(400, "names are 1-100 letters, digits, '.', '_' or '-', starting with a letter or digit"))
}

fn rules_of(state: &State, name: &str) -> Result<Vec<Rule>, Reply> {
    state.streams.lock().unwrap().rules.get(name).cloned().ok_or_else(|| error(404, &format!("Stream '{name}' does not exist.")))
}

fn committed(state: &State, stream: &str, group: &str) -> Result<i64, Reply> {
    state.groups.lock().unwrap().committed(&stream_group(stream, group)).map_err(refused)
}

fn streams(state: &State, request: &Request, rest: &[&str]) -> Result<Reply, Reply> {
    match (request.method.as_str(), rest) {
        ("POST", []) => {
            let json = body(request)?;
            let name = name_of(field(&json, "name")?)?;
            let mut rules = Vec::new();
            match json.get("rules") {
                None | Some(Json::Null) => {}
                Some(Json::List(items)) => {
                    for item in items {
                        let kind = field(item, "type")?.to_ascii_lowercase();
                        if !["direct", "topic", "fanout"].contains(&kind.as_str()) {
                            return Err(error(400, "rules are Direct, Topic or Fanout"));
                        }
                        let pattern = if kind == "fanout" { "#" } else { field(item, "pattern")? };
                        if kind == "topic" && !macbeth_core::topic::is_valid_filter(pattern) {
                            return Err(error(400, "bad topic filter"));
                        }
                        rules.push(Rule { kind, pattern: pattern.to_string() });
                    }
                }
                Some(_) => return Err(error(400, "'rules' is a list")),
            }
            let existing = state.streams.lock().unwrap().rules.keys().find(|k| k.eq_ignore_ascii_case(name)).cloned();
            match existing {
                Some(other) if other != name => return Err(error(400, "a stream with the same name in different case exists")),
                Some(_) => {}
                None => state.create_stream(name, &rules).map_err(refused)?,
            }
            Ok(status(201, format!("{{\"name\":{}}}", quote(name))))
        }
        ("GET", []) => {
            let names: Vec<String> = state.streams.lock().unwrap().rules.keys().map(|n| quote(n)).collect();
            Ok(ok(format!("[{}]", names.join(","))))
        }
        ("GET", &[name, "read"]) => {
            let rules = rules_of(state, name)?;
            let group = name_of(request.query("group").unwrap_or(""))?;
            let max = request.number("max", 100)?.min(10_000) as usize;
            if max == 0 {
                return Err(error(400, "'max' is 1 or more"));
            }
            let (records, next) = read_stream(state, &rules, &stream_group(name, group), max).map_err(refused)?;
            let records: Vec<String> = records
                .iter()
                .map(|r| {
                    format!(
                        "{{\"offset\":{},\"topic\":{},\"key\":{},\"timestampMs\":{},\"payload\":{}}}",
                        r.offset,
                        quote(&r.envelope.topic),
                        nullable(r.envelope.key.as_deref()),
                        r.envelope.timestamp_ms,
                        payload_text(&r.envelope.payload)
                    )
                })
                .collect();
            Ok(ok(format!("{{\"records\":[{}],\"nextOffset\":{next}}}", records.join(","))))
        }
        ("GET", &[name, "groups"]) => {
            rules_of(state, name)?;
            let prefix = stream_group(name, "");
            let (end, start) = {
                let log = state.log.lock().unwrap();
                (log.next_offset(), log.start_offset())
            };
            let names = state.groups.lock().unwrap().list().map_err(refused)?;
            let mut groups = Vec::new();
            for group in names.iter().filter_map(|n| n.strip_prefix(&prefix)) {
                let at = committed(state, name, group)?;
                groups.push(format!("{{\"group\":{},\"committed\":{at},\"lag\":{}}}", quote(group), (end - at.max(start)).max(0)));
            }
            Ok(ok(format!("[{}]", groups.join(","))))
        }
        ("POST", &[name, "commit"]) => {
            rules_of(state, name)?;
            let json = body(request)?;
            let next = required(&json, "nextOffset")?;
            state.commit_stream(name, name_of(field(&json, "group")?)?, next).map_err(refused)?;
            Ok(ok(format!("{{\"committed\":{next}}}")))
        }
        ("POST", &[name, "seek"]) => {
            rules_of(state, name)?;
            let json = body(request)?;
            let group = name_of(field(&json, "group")?)?;
            let time = required(&json, "timestampMs")?;
            let offset = {
                let log = state.log.lock().unwrap();
                log.first_offset_at_or_after(time).map_err(refused)?.unwrap_or_else(|| log.next_offset())
            };
            state.commit_stream(name, group, offset).map_err(refused)?;
            Ok(ok(format!("{{\"offset\":{offset}}}")))
        }
        _ => Err(error(404, "not found")),
    }
}

fn action(text: &str) -> Result<(Action, &'static str), Reply> {
    match text.to_ascii_lowercase().as_str() {
        "publish" => Ok((Action::Publish, "Publish")),
        "subscribe" => Ok((Action::Subscribe, "Subscribe")),
        _ => Err(error(400, "the action is Publish or Subscribe")),
    }
}

/// The topic ACL: changes are kept over a restart and, in a cluster, made on every node.
fn acl(state: &State, request: &Request) -> Result<Reply, Reply> {
    match request.method.as_str() {
        "GET" => {
            let rules: Vec<String> = state
                .acl
                .read()
                .unwrap()
                .rules()
                .iter()
                .map(|r| {
                    let action = if r.action == Action::Publish { "Publish" } else { "Subscribe" };
                    format!("{{\"user\":{},\"action\":\"{action}\",\"topicFilter\":{},\"allow\":{}}}", quote(&r.user), quote(&r.filter), r.allow)
                })
                .collect();
            Ok(ok(format!("[{}]", rules.join(","))))
        }
        "POST" => {
            let json = body(request)?;
            let user = field(&json, "user")?.to_string();
            let (kind, name) = action(field(&json, "action")?)?;
            let filter = field(&json, "topicFilter")?.to_string();
            let Some(Json::Bool(allow)) = json.get("allow") else { return Err(error(400, "'allow' is true or false")) };
            let rule = AclRule { user: user.clone(), action: kind, filter: filter.clone(), allow: *allow };
            // Checked before it is written down.
            macbeth_core::acl::Acl::new(true).add(rule.clone()).map_err(|e| error(400, &e))?;
            state.change_acl(Change { add: true, rule }).map_err(unavailable)?;
            Ok(status(201, format!("{{\"user\":{},\"action\":\"{name}\",\"topicFilter\":{}}}", quote(&user), quote(&filter))))
        }
        "DELETE" => {
            let (Some(user), Some(filter)) = (request.query("user"), request.query("topicFilter")) else { return Err(error(400, "'user', 'action' and 'topicFilter' are needed")) };
            let (kind, _) = action(request.query("action").unwrap_or(""))?;
            let rule = AclRule { user: user.to_string(), action: kind, filter: filter.to_string(), allow: false };
            let removed = state.change_acl(Change { add: false, rule }).map_err(unavailable)?;
            Ok(ok(format!("{{\"removed\":{removed}}}")))
        }
        _ => Err(error(404, "not found")),
    }
}

/// Milliseconds since 1970 of `2026-12-30T10:11:12[.fraction](Z|+hh:mm|-hh:mm)`.
fn parse_time(text: &str) -> Option<i64> {
    let number = |from: usize, to: usize| text.get(from..to)?.parse::<i64>().ok();
    let (year, month, day) = (number(0, 4)?, number(5, 7)?, number(8, 10)?);
    let (hour, minute, second) = (number(11, 13)?, number(14, 16)?, number(17, 19)?);
    let mut rest = text.get(19..)?;
    let mut millis = 0;
    if let Some(after) = rest.strip_prefix('.') {
        let digits = after.find(|c: char| !c.is_ascii_digit()).unwrap_or(after.len());
        millis = format!("{:0<3}", &after[..digits.min(3)]).parse().ok()?;
        rest = &after[digits..];
    }
    let zone = match rest {
        "Z" => 0,
        _ => {
            let sign = match rest.as_bytes().first()? {
                b'+' => 1,
                b'-' => -1,
                _ => return None,
            };
            sign * (rest.get(1..3)?.parse::<i64>().ok()? * 60 + rest.get(4..6)?.parse::<i64>().ok()?)
        }
    };
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    Some(((days * 86_400 + hour * 3600 + minute * 60 + second) - zone * 60) * 1000 + millis)
}

/// The instances that announced themselves with a retained `tenants/<t>/services/<s>/<i>/status`.
fn services(state: &State, request: &Request) -> Result<Reply, Reply> {
    let now = crate::now_ms() as i64;
    let wanted = request.query("tenant");
    // tenant/service -> instance -> (live, JSON)
    let mut found: BTreeMap<(String, String), BTreeMap<String, (bool, String)>> = BTreeMap::new();
    for (_, kept) in state.retained_for("tenants/+/services/+/+/status") {
        let Some(json) = std::str::from_utf8(macbeth_core::queue::body_of(&kept.payload)).ok().and_then(Json::parse) else { continue };
        let text = |name: &str| json.get(name).and_then(Json::text);
        let (Some(service), Some(instance), Some(seen)) = (text("service"), text("instance"), text("lastSeenUtc")) else { continue };
        let Some(seen_ms) = parse_time(seen) else { continue };
        let tenant = text("tenant").unwrap_or("default");
        if wanted.is_some_and(|w| w != tenant) {
            continue;
        }
        let state = text("status").unwrap_or("unknown");
        let live = state == "online" && now - seen_ms <= LIVE_MS;
        let entry = format!(
            "{{\"tenant\":{},\"service\":{},\"instance\":{},\"status\":{},\"lastSeenUtc\":{},\"live\":{live}}}",
            quote(tenant),
            quote(service),
            quote(instance),
            quote(state),
            // As .NET writes it back.
            quote(&seen.strip_suffix('Z').map_or_else(|| seen.to_string(), |s| format!("{s}+00:00")))
        );
        found.entry((service.to_string(), tenant.to_string())).or_default().insert(instance.to_string(), (live, entry));
    }
    let services: Vec<String> = found
        .iter()
        .map(|((service, tenant), instances)| {
            let live = instances.values().filter(|i| i.0).count();
            let entries: Vec<&str> = instances.values().map(|i| i.1.as_str()).collect();
            format!("{{\"tenant\":{},\"service\":{},\"liveInstances\":{live},\"instances\":[{}]}}", quote(tenant), quote(service), entries.join(","))
        })
        .collect();
    Ok(ok(format!("[{}]", services.join(","))))
}

fn tenant_key(tenant: &str, name: &str) -> Result<(String, String), Reply> {
    if tenant.trim().is_empty() || name.is_empty() {
        return Err(error(400, "'tenant' is needed"));
    }
    Ok((tenant.to_string(), name.to_string()))
}

fn seconds(json: &Json, name: &str, default: i64) -> Result<u64, Reply> {
    Ok((integer(json, name)?.unwrap_or(default) as u64).min(315_360_000).saturating_mul(1000))
}

fn shadow(device: &str, reported: &Option<String>, desired: &Option<String>, version: u64) -> String {
    format!(
        "{{\"deviceId\":{},\"reportedJson\":{},\"desiredJson\":{},\"version\":{version}}}",
        quote(device),
        nullable(reported.as_deref()),
        nullable(desired.as_deref())
    )
}

/// `/api/v1/state`: in the memory of this node, or in Redis with `--state-redis`, as in the .NET server.
fn tenant_state(state: &State, request: &Request, rest: &[&str]) -> Result<Reply, Reply> {
    let online = |device: &str, online: bool| ok(format!("{{\"device\":{},\"online\":{online}}}", quote(device)));
    match (request.method.as_str(), rest) {
        ("POST", &["presence", device]) => {
            let json = body(request)?;
            let key = tenant_key(field(&json, "tenant")?, device)?;
            state.tenants.lock().unwrap().online(key, seconds(&json, "ttlSeconds", 60)?).map_err(unavailable)?;
            Ok(online(device, true))
        }
        ("DELETE", &["presence", device]) => {
            let key = tenant_key(request.query("tenant").unwrap_or(""), device)?;
            state.tenants.lock().unwrap().offline(&key).map_err(unavailable)?;
            Ok(online(device, false))
        }
        ("GET", &["presence", device]) => {
            let key = tenant_key(request.query("tenant").unwrap_or(""), device)?;
            let is = state.tenants.lock().unwrap().is_online(&key).map_err(unavailable)?;
            Ok(online(device, is))
        }
        ("POST", &["dedup"]) => {
            let json = body(request)?;
            let key = tenant_key(field(&json, "tenant")?, field(&json, "key")?)?;
            let first = state.tenants.lock().unwrap().mark(key, seconds(&json, "ttlSeconds", 300)?).map_err(unavailable)?;
            Ok(ok(format!("{{\"first\":{first}}}")))
        }
        ("POST", &["ratelimit"]) => {
            let json = body(request)?;
            let key = tenant_key(field(&json, "tenant")?, field(&json, "key")?)?;
            let limit = required(&json, "limit")? as u64;
            if limit == 0 {
                return Err(error(400, "'limit' is 1 or more"));
            }
            let window = (required(&json, "windowSeconds")? as u64).min(315_360_000).saturating_mul(1000);
            let (allowed, count) = state.tenants.lock().unwrap().acquire(key, limit, window).map_err(unavailable)?;
            if !allowed {
                return Ok(status(429, String::new()));
            }
            Ok(ok(format!("{{\"allowed\":true,\"count\":{count},\"limit\":{limit},\"retryAfter\":\"00:00:00\"}}")))
        }
        ("GET", &["shadow", device]) => {
            let key = tenant_key(request.query("tenant").unwrap_or(""), device)?;
            let found = state.tenants.lock().unwrap().shadow(&key).map_err(unavailable)?;
            let (reported, desired, version) = found.ok_or_else(|| error(404, &format!("No shadow for device '{device}'.")))?;
            Ok(ok(shadow(device, &reported, &desired, version)))
        }
        ("PUT", &["shadow", device, side @ ("reported" | "desired")]) => {
            let json = body(request)?;
            let key = tenant_key(field(&json, "tenant")?, device)?;
            let document = field(&json, "json")?;
            let (reported, desired, version) = state.tenants.lock().unwrap().update_shadow(key, side, document).map_err(unavailable)?;
            Ok(ok(shadow(device, &reported, &desired, version)))
        }
        ("POST", &["locks", name]) => {
            let json = body(request)?;
            let (tenant, owner) = (field(&json, "tenant")?, field(&json, "owner")?);
            let ttl = integer(&json, "ttlSeconds")?.unwrap_or(30);
            if owner.trim().is_empty() || !(1..=315_360_000).contains(&ttl) {
                return Err(error(400, "a lock needs an owner and a ttlSeconds of 1 or more"));
            }
            let wait = integer(&json, "waitMs")?.unwrap_or(0);
            if !(0..=crate::admin::MAX_LOCK_WAIT_MS as i64).contains(&(wait as i64)) {
                return Err(error(400, "waitMs is at most 60000"));
            }
            let key = tenant_key(tenant, name)?;
            let token = state.lock_within(&key, owner, ttl as u64 * 1000, wait as u64).map_err(unavailable)?;
            Ok(match token {
                Some(token) => ok(format!("{{\"name\":{},\"acquired\":true,\"owner\":{},\"token\":{token}}}", quote(name), quote(owner))),
                None => status(409, format!("{{\"name\":{},\"acquired\":false}}", quote(name))),
            })
        }
        ("DELETE", &["locks", name]) => {
            let owner = request.query("owner").unwrap_or("");
            if owner.trim().is_empty() {
                return Err(error(400, "a lock needs an owner"));
            }
            let key = tenant_key(request.query("tenant").unwrap_or(""), name)?;
            let released = state.release_lock(&key, owner).map_err(unavailable)?;
            let body = format!("{{\"name\":{},\"released\":{released}}}", quote(name));
            Ok(if released { ok(body) } else { status(409, body) })
        }
        ("GET", &["locks", name]) => {
            let key = tenant_key(request.query("tenant").unwrap_or(""), name)?;
            let holder = state.lock_holder(&key).map_err(unavailable)?;
            let held = holder.is_some();
            let token = holder.as_ref().map_or_else(|| "null".to_string(), |h| h.1.to_string());
            Ok(ok(format!("{{\"name\":{},\"held\":{held},\"owner\":{},\"token\":{token}}}", quote(name), nullable(holder.as_ref().map(|h| h.0.as_str())))))
        }
        _ => Err(error(404, "not found")),
    }
}

fn unavailable(e: std::io::Error) -> Reply {
    error(503, &e.to_string())
}

/// Gives back the leases that ran out and applies the retention now.
fn maintenance(state: &State) -> Result<Reply, Reply> {
    let now = crate::now_ms();
    let due: Vec<(String, usize)> = state.queues.lock().unwrap().iter().map(|(name, q)| (name.clone(), q.expired_leases(now))).filter(|(_, n)| *n > 0).collect();
    for (name, _) in &due {
        let mut out = Vec::new();
        run_line(state, &format!("QDEQ {name} 0"), &mut None, &mut out).map_err(refused)?;
    }
    let reclaimed: usize = due.iter().map(|(_, n)| n).sum();
    let removed = state.apply_retention().map_err(refused)?;
    Ok(ok(format!("{{\"reclaimedLeases\":{reclaimed},\"segmentsRemoved\":{removed}}}")))
}

pub(crate) fn route(state: &State, request: &Request, path: &[&str]) -> Result<Reply, Reply> {
    if let Some(first) = path.first() {
        word(first)?;
    }
    match path {
        ["retained"] if request.method == "GET" => retained(state, request),
        ["streams", rest @ ..] => streams(state, request, rest),
        ["acl"] => acl(state, request),
        ["services"] if request.method == "GET" => services(state, request),
        ["state", rest @ ..] => tenant_state(state, request, rest),
        ["admin", "maintenance"] if request.method == "POST" => maintenance(state),
        _ => Err(error(404, "not found")),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_time;

    #[test]
    fn times_with_a_zone_or_a_fraction_are_read() {
        assert_eq!(parse_time("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_time("2000-03-01T01:00:00.5+01:00"), Some(951_868_800_500));
        assert_eq!(parse_time("2026-12-30T10:11:12.1234567+00:00"), Some(1_798_625_472_123));
        assert_eq!(parse_time("yesterday"), None);
    }
}
