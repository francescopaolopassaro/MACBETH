//! `macbeth`: a MACBETH server from the terminal, over its line protocol (the Rust server, or the .NET server with
//! `Macbeth:Line:Port`).

use macbeth_client::{b64_decode, b64_encode, tls_config, Client, ClientError};
use std::io::{Read, Write};
use std::process::ExitCode;
use std::time::Duration;

const USAGE: &str = "usage: macbeth [options] <command>

options
  --server <host:port>   default 127.0.0.1:1884, or MACBETH_SERVER
  --token-file <file>    token of the server; or MACBETH_TOKEN
  --user <name> --password-file <file>   log in as a user (or MACBETH_PASSWORD), held to the ACL
  --tls-ca <file>        connect with TLS and trust this authority
  --tls-cert <file> --tls-key <file>   client certificate
  --server-name <name>   name checked against the server certificate (default: the host)

commands
  ping
  publish <topic> <text>                        append to the log
  read [from] [max]                             read the log
  tail [from]                                   follow the log until stopped
  queue create <queue> [--deliveries <n>] [--lease <ms>] [--dead-letter-topic <topic>] [--ttl <ms>] [--max <n>]
  queue set <queue> [the options of create] [--overflow <drop|reject>]
  queue publish <queue> <topic> <text> [--priority <0-9>]
  queue get <queue> [max] [--wait <ms>] [--ack]
  queue ack <queue> <token>
  queue nack <queue> <token> [delay ms]
  queue stats <queue>
  queue replay <queue> [max]                    put dead letters back
  exchange declare <name> <direct|topic|fanout|headers|words>
  exchange bind <exchange> <queue> <pattern>
  exchange unbind <exchange> <queue> <pattern>
  exchange publish <exchange> <routing key> <text>
  topic create <topic> <partitions>
  topic publish <topic> <text> [--key <key>]
  topic grow <topic> <partitions>
  topic lag <topic> <group>
  topic compact <topic>
  group list
  group lag <group>
  group commit <group> <next offset>
  user list | user set <name> --password-file <file> [--role <Admin|Reader>] | user remove <name>
  secret list | secret set <name> <value> | secret remove <name>
                    (user and secret use the HTTP API: --http <url> --api-key-file <file>, or MACBETH_HTTP and
                    MACBETH_API_KEY; --tls-ca for https)
  cluster [status | members | add <node> <host:port> | remove <node> | partitions <topic>]
  raw <line of the protocol...>

A text of '-' is read from standard input, '@file' from a file.";

struct Failure(String);

impl From<ClientError> for Failure {
    fn from(e: ClientError) -> Self {
        match e {
            ClientError::Io(e) => Failure(format!("cannot talk to the server: {e}")),
            ClientError::Server(reply) => Failure(format!("the server refused: {reply}")),
        }
    }
}

impl From<std::io::Error> for Failure {
    fn from(e: std::io::Error) -> Self {
        Failure(e.to_string())
    }
}

/// Removes `--name value` from the arguments and returns the value.
fn option(args: &mut Vec<String>, name: &str) -> Result<Option<String>, Failure> {
    let Some(at) = args.iter().position(|a| a == name) else { return Ok(None) };
    if at + 1 >= args.len() {
        return Err(Failure(format!("{name} takes a value")));
    }
    let value = args.remove(at + 1);
    args.remove(at);
    Ok(Some(value))
}

fn flag(args: &mut Vec<String>, name: &str) -> bool {
    let before = args.len();
    args.retain(|a| a != name);
    args.len() != before
}

/// A name that goes into a line: no spaces, so that it cannot become two fields.
fn word(text: &str) -> Result<&str, Failure> {
    if text.is_empty() || text.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(Failure(format!("'{text}' cannot be empty or contain spaces")));
    }
    Ok(text)
}

fn number(text: &str) -> Result<u64, Failure> {
    text.parse().map_err(|_| Failure(format!("'{text}' is not a number")))
}

fn payload(text: &str) -> Result<String, Failure> {
    let bytes = if text == "-" {
        let mut all = Vec::new();
        std::io::stdin().read_to_end(&mut all)?;
        all
    } else if let Some(path) = text.strip_prefix('@') {
        std::fs::read(path)?
    } else {
        text.as_bytes().to_vec()
    };
    if bytes.is_empty() {
        return Err(Failure("the payload is empty".to_string()));
    }
    Ok(b64_encode(&bytes))
}

/// The payload as text when it is one, otherwise as it came.
fn shown(base64: &str) -> String {
    match b64_decode(base64).map(String::from_utf8) {
        Some(Ok(text)) if !text.chars().any(|c| c.is_control() && !matches!(c, '\n' | '\t' | '\r')) => text,
        _ => format!("base64:{base64}"),
    }
}

/// A value given as it is, from standard input (`-`) or from a file (`@path`).
fn text_of(value: &str) -> Result<String, Failure> {
    let encoded = payload(value)?;
    String::from_utf8(b64_decode(&encoded).unwrap_or_default()).map_err(|_| Failure("a secret is text".to_string()))
}

/// Prints `offset topic payload` for each record line and returns the offset after the last one.
fn print_records(lines: &[String], out: &mut impl Write) -> Result<Option<u64>, Failure> {
    let mut next = None;
    for line in lines {
        if let [offset, _, topic, data] = line.split(' ').collect::<Vec<_>>()[..] {
            writeln!(out, "{offset}\t{topic}\t{}", shown(data))?;
            next = Some(number(offset)? + 1);
        }
    }
    Ok(next)
}

fn connect(args: &mut Vec<String>) -> Result<Client, Failure> {
    let server = option(args, "--server")?.or_else(|| std::env::var("MACBETH_SERVER").ok()).unwrap_or_else(|| "127.0.0.1:1884".to_string());
    let token = match option(args, "--token-file")? {
        Some(path) => Some(std::fs::read_to_string(path)?.trim().to_string()),
        None => std::env::var("MACBETH_TOKEN").ok().map(|t| t.trim().to_string()),
    };
    let (ca, cert, key) = (option(args, "--tls-ca")?, option(args, "--tls-cert")?, option(args, "--tls-key")?);
    let name = option(args, "--server-name")?;
    let login = match option(args, "--user")? {
        Some(user) => {
            let password = match option(args, "--password-file")? {
                Some(path) => std::fs::read_to_string(path)?.trim_end_matches(['\r', '\n']).to_string(),
                None => std::env::var("MACBETH_PASSWORD").map_err(|_| Failure("--user needs --password-file or MACBETH_PASSWORD".to_string()))?,
            };
            Some((user, password))
        }
        None => None,
    };
    let token = token.filter(|_| login.is_none());
    let log_in = |mut client: Client| -> Result<Client, Failure> {
        if let Some((user, password)) = &login {
            client.login(user, password)?;
        }
        Ok(client)
    };
    let Some(ca) = ca else {
        if cert.is_some() || key.is_some() || name.is_some() {
            return Err(Failure("--tls-cert, --tls-key and --server-name need --tls-ca".to_string()));
        }
        return log_in(match token {
            Some(token) => Client::connect_with_token(&server, &token)?,
            None => Client::connect(&server)?,
        });
    };
    let client = match (cert, key) {
        (Some(cert), Some(key)) => Some((std::fs::read(cert)?, std::fs::read(key)?)),
        (None, None) => None,
        _ => return Err(Failure("--tls-cert and --tls-key go together".to_string())),
    };
    let config = tls_config(&std::fs::read(ca)?, client.as_ref().map(|(c, k)| (c.as_slice(), k.as_slice())))?;
    let host = server.rsplit_once(':').map_or(server.as_str(), |(host, _)| host).trim_matches(['[', ']']);
    log_in(Client::connect_tls(&server, name.as_deref().unwrap_or(host), config, token.as_deref())?)
}

/// `user` and `secret`: the HTTP API. `None` when the words are of another command (a queue named "user", say).
fn manage(args: &mut Vec<String>, url: Option<String>) -> Result<Option<String>, Failure> {
    let Some(url) = url else { return Ok(None) };
    let key = match option(args, "--api-key-file")? {
        Some(path) => std::fs::read_to_string(path)?.trim().to_string(),
        None => std::env::var("MACBETH_API_KEY").map_err(|_| Failure("--http needs --api-key-file or MACBETH_API_KEY".to_string()))?.trim().to_string(),
    };
    let ca = option(args, "--tls-ca")?.map(std::fs::read).transpose()?;
    let password_file = option(args, "--password-file")?;
    let role = option(args, "--role")?.unwrap_or_else(|| "Reader".to_string());
    let call = |method: &str, path: &str, body: Option<String>| -> Result<String, Failure> {
        let (status, text) = macbeth_client::http_request(&url, &key, method, path, body.as_deref(), ca.as_deref())?;
        if status >= 300 {
            let why = macbeth_client::json_strings(&text, "error").into_iter().next().unwrap_or(text);
            return Err(Failure(format!("the server refused ({status}): {why}")));
        }
        Ok(text)
    };
    // Names go in the address as they are, so only what names may hold is let through.
    let named = |name: &str| -> Result<(), Failure> {
        if name.chars().all(|c| c.is_alphanumeric() || "._-".contains(c)) { Ok(()) } else { Err(Failure("a name is letters, digits, '.', '_' or '-'".to_string())) }
    };
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = match words[..] {
        ["user", "list"] => {
            let text = call("GET", "/api/v1/users", None)?;
            let (names, roles) = (macbeth_client::json_strings(&text, "name"), macbeth_client::json_strings(&text, "role"));
            let change: Vec<bool> = text.split("\"mustChangePassword\":").skip(1).map(|rest| rest.starts_with("true")).collect();
            names.iter().zip(&roles).zip(&change).map(|((name, role), change)| format!("{name}\t{role}{}", if *change { "\tmust change password" } else { "" })).collect::<Vec<_>>().join("\n")
        }
        ["user", "set", name] => {
            named(name)?;
            let path = password_file.ok_or_else(|| Failure("user set needs --password-file".to_string()))?;
            let password = std::fs::read_to_string(path)?.trim_end_matches(['\r', '\n']).to_string();
            call("PUT", &format!("/api/v1/users/{name}"), Some(format!("{{\"password\":{},\"role\":{}}}", macbeth_client::json_quote(&password), macbeth_client::json_quote(&role))))?;
            "OK".to_string()
        }
        ["user", "remove", name] => {
            named(name)?;
            call("DELETE", &format!("/api/v1/users/{name}"), None)?;
            "OK".to_string()
        }
        ["secret", "list"] => {
            let text = call("GET", "/api/v1/secrets", None)?;
            let inside = text.split_once('[').and_then(|(_, rest)| rest.rsplit_once(']')).map_or("", |(inside, _)| inside);
            inside.split(',').filter(|n| !n.is_empty()).map(|n| n.trim().trim_matches('"')).collect::<Vec<_>>().join("\n")
        }
        ["secret", "set", name, value] => {
            named(name)?;
            call("PUT", &format!("/api/v1/secrets/{name}"), Some(format!("{{\"value\":{}}}", macbeth_client::json_quote(&text_of(value)?))))?;
            "OK".to_string()
        }
        ["secret", "remove", name] => {
            named(name)?;
            call("DELETE", &format!("/api/v1/secrets/{name}"), None)?;
            "OK".to_string()
        }
        _ => return Ok(None),
    };
    Ok(Some(out))
}

fn run(mut args: Vec<String>) -> Result<(), Failure> {
    if args.is_empty() || flag(&mut args, "--help") {
        println!("{USAGE}");
        return Ok(());
    }
    // `raw` takes what follows as it is, so options are read only before it.
    let raw = args.iter().position(|a| a == "raw").map(|at| args.split_off(at));
    let http = option(&mut args, "--http")?.or_else(|| std::env::var("MACBETH_HTTP").ok());
    if raw.is_none() && args.iter().any(|a| a == "user" || a == "secret") {
        if let Some(out) = manage(&mut args, http)? {
            println!("{out}");
            return Ok(());
        }
    }
    let mut client = connect(&mut args)?;
    let out = &mut std::io::stdout().lock();
    if let Some(raw) = raw {
        for line in client.command(&raw[1..].join(" "))? {
            writeln!(out, "{line}")?;
        }
        return Ok(());
    }

    let deliveries = option(&mut args, "--deliveries")?;
    let lease = option(&mut args, "--lease")?;
    let dead_letter = option(&mut args, "--dead-letter-topic")?;
    let ttl = option(&mut args, "--ttl")?;
    let max_length = option(&mut args, "--max")?;
    let overflow = option(&mut args, "--overflow")?;
    let priority = option(&mut args, "--priority")?;
    let wait = option(&mut args, "--wait")?;
    let key = option(&mut args, "--key")?;
    let acknowledge = flag(&mut args, "--ack");
    if let Some(unknown) = args.iter().find(|a| a.starts_with("--")) {
        return Err(Failure(format!("unknown option {unknown}")));
    }

    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    let line = match words[..] {
        ["ping"] => "PING".to_string(),
        ["publish", topic, text] => format!("PUB {} {}", word(topic)?, payload(text)?),
        ["read", ref rest @ ..] if rest.len() <= 2 => {
            let from = rest.first().map_or(Ok(0), |t| number(t))?;
            let max = rest.get(1).map_or(Ok(100), |t| number(t))?;
            print_records(&client.command(&format!("READ {from} {max}"))?, out)?;
            return Ok(());
        }
        ["tail", ref rest @ ..] if rest.len() <= 1 => {
            let mut from = rest.first().map_or(Ok(0), |t| number(t))?;
            loop {
                match print_records(&client.command(&format!("READ {from} 1000"))?, out)? {
                    Some(next) => from = next,
                    None => std::thread::sleep(Duration::from_millis(200)),
                }
                out.flush()?;
            }
        }
        ["queue", verb @ ("create" | "set"), queue] => {
            let mut line = format!(
                "{} {} {} {}",
                if verb == "set" { "QSET" } else { "QCREATE" },
                word(queue)?,
                deliveries.as_deref().map_or(Ok(5), number)?,
                lease.as_deref().map_or(Ok(30_000), number)?
            );
            if let Some(topic) = dead_letter.as_deref() {
                line.push_str(&format!(" {}", word(topic)?));
            }
            if let Some(ttl) = ttl.as_deref() {
                line.push_str(&format!(" ttl={}", number(ttl)?));
            }
            if let Some(max) = max_length.as_deref() {
                line.push_str(&format!(" max={}", number(max)?));
            }
            if let Some(overflow) = overflow.as_deref() {
                line.push_str(&format!(" overflow={}", word(overflow)?));
            }
            line
        }
        ["queue", "publish", queue, topic, text] => {
            let mut line = format!("QPUB {} {} {}", word(queue)?, word(topic)?, payload(text)?);
            if let Some(priority) = priority.as_deref() {
                line.push_str(&format!(" {}", number(priority)?));
            }
            line
        }
        ["queue", "get", queue, ref rest @ ..] if rest.len() <= 1 => {
            let max = rest.first().map_or(Ok(1), |t| number(t))?;
            let wait = wait.as_deref().map_or(Ok(0), number)?;
            let leases = client.command(&format!("QDEQ {} {max} {wait}", word(queue)?))?;
            for lease in leases {
                if let ["L", token, offset, attempt, topic, data] = lease.split(' ').collect::<Vec<_>>()[..] {
                    writeln!(out, "{offset}\t{topic}\t{}\tattempt={attempt}\ttoken={token}", shown(data))?;
                    // Printed first: if the output is lost, the message is not acknowledged.
                    out.flush()?;
                    if acknowledge {
                        client.command(&format!("QACK {queue} {token}"))?;
                    }
                }
            }
            return Ok(());
        }
        ["queue", "ack", queue, token] => format!("QACK {} {}", word(queue)?, word(token)?),
        ["queue", "nack", queue, token, ref rest @ ..] if rest.len() <= 1 => {
            format!("QNACK {} {} {}", word(queue)?, word(token)?, rest.first().map_or(Ok(0), |t| number(t))?)
        }
        ["queue", "stats", queue] => format!("QSTATS {}", word(queue)?),
        ["queue", "replay", queue, ref rest @ ..] if rest.len() <= 1 => {
            format!("QREPLAY {} {}", word(queue)?, rest.first().map_or(Ok(1000), |t| number(t))?)
        }
        ["exchange", "declare", name, kind] => format!("XDECLARE {} {}", word(name)?, word(kind)?),
        ["exchange", "bind", exchange, queue, pattern] => format!("XBIND {} {} {}", word(exchange)?, word(queue)?, word(pattern)?),
        ["exchange", "unbind", exchange, queue, pattern] => format!("XUNBIND {} {} {}", word(exchange)?, word(queue)?, word(pattern)?),
        ["exchange", "publish", exchange, routing_key, text] => format!("XPUB {} {} {}", word(exchange)?, word(routing_key)?, payload(text)?),
        ["topic", "create", topic, partitions] => format!("PCREATE {} {}", word(topic)?, number(partitions)?),
        ["topic", "publish", topic, text] => {
            let key = key.as_deref().map_or_else(|| "-".to_string(), |k| b64_encode(k.as_bytes()));
            format!("PPUB {} {key} {}", word(topic)?, payload(text)?)
        }
        ["topic", "grow", topic, partitions] => format!("PGROW {} {}", word(topic)?, number(partitions)?),
        ["topic", "lag", topic, group] => format!("PLAG {} {}", word(topic)?, word(group)?),
        ["topic", "compact", topic] => format!("PCOMPACT {}", word(topic)?),
        ["group", "list"] => {
            for line in client.command("GROUPS")? {
                writeln!(out, "{}", line.strip_prefix("GROUP ").unwrap_or(&line))?;
            }
            return Ok(());
        }
        ["group", "lag", group] => format!("GLAG {}", word(group)?),
        ["group", "commit", group, next] => format!("GCOMMIT {} {}", word(group)?, number(next)?),
        ["cluster"] | ["cluster", "status"] => "CLUSTER".to_string(),
        ["cluster", "members"] => "CLUSTER MEMBERS".to_string(),
        ["cluster", "add", node, address] => format!("CLUSTER ADD {} {}", word(node)?, word(address)?),
        ["cluster", "remove", node] => format!("CLUSTER REMOVE {}", word(node)?),
        ["cluster", "partitions", topic] => format!("CLUSTER PARTITIONS {}", word(topic)?),
        _ => return Err(Failure(format!("unknown command\n{USAGE}"))),
    };
    for reply in client.command(&line)? {
        writeln!(out, "{reply}")?;
    }
    Ok(())
}

fn main() -> ExitCode {
    match run(std::env::args().skip(1).collect()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(Failure(message)) => {
            eprintln!("macbeth: {message}");
            ExitCode::FAILURE
        }
    }
}
