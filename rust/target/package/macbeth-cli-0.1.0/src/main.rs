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
  --tls-ca <file>        connect with TLS and trust this authority
  --tls-cert <file> --tls-key <file>   client certificate
  --server-name <name>   name checked against the server certificate (default: the host)

commands
  ping
  publish <topic> <text>                        append to the log
  read [from] [max]                             read the log
  tail [from]                                   follow the log until stopped
  queue create <queue> [--deliveries <n>] [--lease <ms>] [--dead-letter-topic <topic>] [--ttl <ms>] [--max <n>]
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
    let Some(ca) = ca else {
        if cert.is_some() || key.is_some() || name.is_some() {
            return Err(Failure("--tls-cert, --tls-key and --server-name need --tls-ca".to_string()));
        }
        return Ok(match token {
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
    Ok(Client::connect_tls(&server, name.as_deref().unwrap_or(host), config, token.as_deref())?)
}

fn run(mut args: Vec<String>) -> Result<(), Failure> {
    if args.is_empty() || flag(&mut args, "--help") {
        println!("{USAGE}");
        return Ok(());
    }
    // `raw` takes what follows as it is, so options are read only before it.
    let raw = args.iter().position(|a| a == "raw").map(|at| args.split_off(at));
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
        ["queue", "create", queue] => {
            let mut line = format!(
                "QCREATE {} {} {}",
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
