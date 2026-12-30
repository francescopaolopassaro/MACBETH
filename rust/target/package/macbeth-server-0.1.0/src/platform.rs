//! The platform pages of the .NET server: Kubernetes or OpenShift through `kubectl`/`oc`, and image push through
//! `docker`. The programs are found on PATH, or where `MACBETH_KUBECTL`, `MACBETH_OC` and `MACBETH_DOCKER` say.

use crate::accounts::Accounts;
use crate::http::{body, error, field, ok, Reply, Request};
use crate::json::{quote, Json};
use std::io::{self, BufRead, BufReader, Write};
use std::process::{Command, Stdio};

const MAX_MANIFEST: usize = 1024 * 1024;

fn program(name: &str) -> String {
    std::env::var(format!("MACBETH_{}", name.to_ascii_uppercase())).unwrap_or_else(|_| name.to_string())
}

/// What the program printed, or the 502 that says why it failed.
fn run(name: &str, arguments: &[&str], input: Option<&[u8]>) -> Result<String, Reply> {
    let gone = |e: io::Error| error(502, &format!("Could not run '{name}': {e}"));
    let mut child = Command::new(program(name))
        .args(arguments)
        .stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(gone)?;
    let writer = input.zip(child.stdin.take()).map(|(data, mut stdin)| {
        let data = data.to_vec();
        std::thread::spawn(move || stdin.write_all(&data))
    });
    let output = child.wait_with_output().map_err(gone)?;
    if let Some(writer) = writer {
        let _ = writer.join();
    }
    if !output.status.success() {
        let why = String::from_utf8_lossy(&output.stderr);
        return Err(error(502, &format!("{name} failed (exit {}): {}", output.status.code().unwrap_or(-1), why.trim())));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn cli(request: &Request) -> Result<&str, Reply> {
    let cli = request.query("cli").unwrap_or("kubectl");
    ["kubectl", "oc"].contains(&cli).then_some(cli).ok_or_else(|| error(400, "cli must be 'kubectl' or 'oc'."))
}

fn label<'a>(name: &'a str, what: &str) -> Result<&'a str, Reply> {
    let edge = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    let valid = !name.is_empty() && name.len() <= 63 && name.starts_with(edge) && name.ends_with(edge) && name.chars().all(|c| edge(c) || c == '-');
    valid.then_some(name).ok_or_else(|| error(400, &format!("{what} must be a DNS label (lowercase letters, digits and '-', max 63 characters).")))
}

fn items(text: &str) -> Result<Vec<Json>, Reply> {
    match Json::parse(text.trim()).and_then(|j| j.get("items").cloned()) {
        Some(Json::List(items)) => Ok(items),
        _ => Err(error(502, "the command did not answer with a list")),
    }
}

fn at<'a>(json: &'a Json, path: &[&str]) -> Option<&'a Json> {
    path.iter().try_fold(json, |json, name| json.get(name))
}

fn text_at<'a>(json: &'a Json, path: &[&str]) -> Option<&'a str> {
    at(json, path).and_then(Json::text)
}

fn list(values: impl Iterator<Item = String>) -> String {
    format!("[{}]", values.collect::<Vec<_>>().join(","))
}

fn nodes(request: &Request) -> Result<Reply, Reply> {
    let found = items(&run(cli(request)?, &["get", "nodes", "-o", "json"], None)?)?;
    Ok(ok(list(found.iter().map(|node| {
        let ready = matches!(at(node, &["status", "conditions"]), Some(Json::List(all)) if all.iter().any(|c| text_at(c, &["type"]) == Some("Ready") && text_at(c, &["status"]) == Some("True")));
        let roles = match at(node, &["metadata", "labels"]) {
            Some(Json::Object(labels)) => list(labels.keys().filter_map(|k| k.strip_prefix("node-role.kubernetes.io/")).map(quote)),
            _ => "[]".to_string(),
        };
        format!(
            "{{\"name\":{},\"ready\":{ready},\"roles\":{roles},\"kubeletVersion\":{}}}",
            quote(text_at(node, &["metadata", "name"]).unwrap_or("")),
            quote(text_at(node, &["status", "nodeInfo", "kubeletVersion"]).unwrap_or(""))
        )
    }))))
}

fn pods(request: &Request) -> Result<Reply, Reply> {
    let namespace = label(request.query("namespace").unwrap_or("default"), "namespace")?;
    let found = items(&run(cli(request)?, &["get", "pods", "-n", namespace, "-o", "json"], None)?)?;
    Ok(ok(list(found.iter().map(|pod| {
        let images = match at(pod, &["spec", "containers"]) {
            Some(Json::List(all)) => list(all.iter().map(|c| quote(text_at(c, &["image"]).unwrap_or("")))),
            _ => "[]".to_string(),
        };
        format!(
            "{{\"namespace\":{},\"name\":{},\"phase\":{},\"nodeName\":{},\"images\":{images}}}",
            quote(text_at(pod, &["metadata", "namespace"]).unwrap_or(namespace)),
            quote(text_at(pod, &["metadata", "name"]).unwrap_or("")),
            quote(text_at(pod, &["status", "phase"]).unwrap_or("Unknown")),
            text_at(pod, &["spec", "nodeName"]).map_or_else(|| "null".to_string(), quote)
        )
    }))))
}

fn output(text: String) -> Reply {
    ok(format!("{{\"output\":{}}}", quote(&text)))
}

fn image(request: &Request, accounts: &Accounts) -> Result<Reply, Reply> {
    let json = body(request)?;
    let reference = field(&json, "reference")?;
    let ascii = |c: char, more: &str| c.is_ascii_alphanumeric() || more.contains(c);
    if !(reference.len() <= 255 && reference.starts_with(|c: char| c.is_ascii_alphanumeric()) && reference.chars().all(|c| ascii(c, "._:/@-"))) {
        return Err(error(400, "Image reference contains invalid characters."));
    }
    if let Some(registry) = json.get("registry").and_then(Json::text).filter(|r| !r.is_empty()) {
        let (host, port) = registry.split_once(':').unwrap_or((registry, "0"));
        if !(!host.is_empty() && host.chars().all(|c| ascii(c, ".-")) && !port.is_empty() && port.len() <= 5 && port.chars().all(|c| c.is_ascii_digit())) || host.starts_with('-') {
            return Err(error(400, "Registry must be a host name, optionally with a port."));
        }
        if let Some(name) = json.get("credentialSecret").and_then(Json::text).filter(|n| !n.is_empty()) {
            if !crate::accounts::is_valid_secret_name(name) {
                return Err(error(400, "bad secret name"));
            }
            let secret = accounts.secret(name).map_err(|e| error(500, &e.to_string()))?.ok_or_else(|| error(400, &format!("Secret '{name}' does not exist.")))?;
            let Some((user, password)) = secret.split_once(':').filter(|(user, _)| !user.is_empty()) else { return Err(error(502, "Registry secret must be stored as 'user:password'.")) };
            run("docker", &["login", registry, "-u", user, "--password-stdin"], Some(password.as_bytes()))?;
        }
    }
    Ok(output(run("docker", &["push", reference], None)?))
}

pub(crate) fn route(request: &Request, accounts: &Accounts, path: &[&str]) -> Result<Reply, Reply> {
    match (request.method.as_str(), path) {
        ("GET", ["nodes"]) => nodes(request),
        ("GET", ["pods"]) => pods(request),
        ("POST", ["manifests"]) => {
            if request.body.len() > MAX_MANIFEST {
                return Err(error(413, "the manifest is too large"));
            }
            if request.body.iter().all(u8::is_ascii_whitespace) {
                return Err(error(400, "the manifest is empty"));
            }
            Ok(output(run(cli(request)?, &["apply", "-f", "-"], Some(&request.body))?))
        }
        ("DELETE", ["pods", namespace, name]) => {
            let (namespace, name) = (label(namespace, "namespace")?, label(name, "name")?);
            Ok(output(run(cli(request)?, &["delete", "pod", name, "-n", namespace, "--ignore-not-found"], None)?))
        }
        ("POST", ["images", "push"]) => image(request, accounts),
        _ => Err(error(404, "not found")),
    }
}

/// `GET /platform/logs`: the lines of the pods as server-sent events, until the client goes away.
pub(crate) fn logs(request: &Request, writer: &mut dyn Write) -> Result<io::Result<()>, Reply> {
    let namespace = label(request.query("namespace").unwrap_or("default"), "namespace")?;
    let selector = request.query("selector").unwrap_or("");
    if selector.is_empty() || selector.len() > 256 || !selector.chars().all(|c| c.is_ascii_alphanumeric() || "_./=,!-".contains(c)) {
        return Err(error(400, "selector must be a label selector such as app=shop,tier!=db."));
    }
    let tail = request.number("tail", 100)?;
    if tail > 10_000 {
        return Err(error(400, "tail must be between 0 and 10000."));
    }
    let cli = cli(request)?;
    let tail = format!("--tail={tail}");
    let arguments = ["logs", "-n", namespace, "-l", selector, "--all-containers=true", "--prefix=true", "--follow=true", "--ignore-errors=true", "--max-log-requests=20", tail.as_str()];
    let mut child = Command::new(program(cli))
        .args(arguments)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| error(502, &format!("Could not run '{cli}': {e}")))?;
    let lines = BufReader::new(child.stdout.take().expect("piped"));
    let send = || -> io::Result<()> {
        writer.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n")?;
        writer.flush()?;
        for line in lines.split(b'\n') {
            let line = String::from_utf8_lossy(&line?).replace('\r', "");
            writer.write_all(format!("data: {line}\n\n").as_bytes())?;
            writer.flush()?;
        }
        Ok(())
    };
    let sent = send();
    let _ = child.kill();
    let _ = child.wait();
    Ok(sent)
}
