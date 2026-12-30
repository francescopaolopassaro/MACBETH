//! Topic permissions changed over HTTP: kept on disk as the changes made to the rules of the configuration and, in a
//! cluster, replicated. The same operations and snapshot lines as the .NET server.

use crate::{b64_decode, b64_encode, State};
use macbeth_core::acl::{Acl, Action, Rule};
use std::io::{self, Write};
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    pub add: bool,
    pub rule: Rule,
}

pub struct Changes {
    /// The rules of the configuration.
    base: Acl,
    list: Vec<Change>,
    file: PathBuf,
}

impl Default for Changes {
    fn default() -> Self {
        Changes { base: Acl::new(true), list: Vec::new(), file: PathBuf::new() }
    }
}

fn name(action: Action) -> &'static str {
    if action == Action::Publish {
        "Publish"
    } else {
        "Subscribe"
    }
}

/// `<+|-> <base64 user> <action> <base64 filter> <1|0>`
pub fn encode(change: &Change) -> String {
    let Change { add, rule } = change;
    format!("{} {} {} {} {}", if *add { '+' } else { '-' }, b64_encode(rule.user.as_bytes()), name(rule.action), b64_encode(rule.filter.as_bytes()), u8::from(rule.allow))
}

pub fn decode(words: &[&str]) -> Option<Change> {
    let [sign, user, action, filter, allow] = words else { return None };
    let text = |part: &str| String::from_utf8(b64_decode(part)?).ok();
    let action = match *action {
        "Publish" => Action::Publish,
        "Subscribe" => Action::Subscribe,
        _ => return None,
    };
    Some(Change { add: *sign == "+", rule: Rule { user: text(user)?, action, filter: text(filter)?, allow: *allow == "1" } })
}

fn same(a: &Rule, b: &Rule) -> bool {
    a.user == b.user && a.action == b.action && a.filter == b.filter
}

impl Changes {
    pub fn open(file: PathBuf) -> io::Result<Self> {
        let mut changes = Changes { file, ..Changes::default() };
        match std::fs::read_to_string(&changes.file) {
            Ok(text) => changes.list = text.lines().filter_map(|l| decode(&l.split(' ').collect::<Vec<_>>())).collect(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        Ok(changes)
    }

    /// The rules of the configuration with the changes made on top.
    pub fn effective(&self) -> Acl {
        let mut acl = self.base.clone();
        for change in &self.list {
            if change.add {
                // Checked when it was made.
                let _ = acl.add(change.rule.clone());
            } else {
                acl.remove(&change.rule.user, change.rule.action, &change.rule.filter);
            }
        }
        acl
    }

    fn save(&self) -> io::Result<()> {
        if self.file.as_os_str().is_empty() {
            return Ok(());
        }
        let tmp = self.file.with_extension("acl-tmp");
        {
            let mut f = std::fs::File::create(&tmp)?;
            for change in &self.list {
                writeln!(f, "{}", encode(change))?;
            }
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.file)
    }
}

impl State {
    /// The rules of the configuration, on which the changes made while running apply.
    pub fn set_acl_base(&self, base: Acl) {
        let mut changes = self.acl_changes.lock().unwrap();
        changes.base = base;
        *self.acl.write().unwrap() = changes.effective();
    }

    /// True when rules of that user, action and filter were there.
    pub fn apply_acl(&self, change: Change) -> io::Result<bool> {
        let mut changes = self.acl_changes.lock().unwrap();
        let existed = changes.effective().rules().iter().any(|r| same(r, &change.rule));
        // A removal makes what was done before to the same rules irrelevant: the list does not grow for ever.
        if !change.add {
            changes.list.retain(|c| !same(&c.rule, &change.rule));
        }
        changes.list.push(change);
        changes.save()?;
        *self.acl.write().unwrap() = changes.effective();
        Ok(existed)
    }

    /// Changes the rules here, or on every node of a cluster.
    pub fn change_acl(&self, change: Change) -> io::Result<bool> {
        if self.cluster.get().is_none_or(|c| c.is_mixed()) {
            return self.apply_acl(change);
        }
        let existed = self.acl.read().unwrap().rules().iter().any(|r| same(r, &change.rule));
        self.administer(format!("acl {}", encode(&change)))?;
        Ok(existed)
    }

    pub fn export_acl(&self) -> Vec<String> {
        self.acl_changes.lock().unwrap().list.iter().map(|c| format!("AC {}", encode(c))).collect()
    }

    pub fn load_acl(&self, changes: Vec<Change>) -> io::Result<()> {
        let mut held = self.acl_changes.lock().unwrap();
        held.list = changes;
        held.save()?;
        *self.acl.write().unwrap() = held.effective();
        Ok(())
    }
}
