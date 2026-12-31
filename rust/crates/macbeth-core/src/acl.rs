//! Topic access control, the same rules as the .NET `TopicAcl`: rules are checked in order and the first match wins;
//! when nothing matches, the default applies. Publish rules match the topic with MQTT wildcards; subscribe rules match
//! when their filter is `#` or equal to the requested filter (a simplified containment check, as in .NET).

use crate::topic::{is_valid_filter, matches};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Publish,
    Subscribe,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rule {
    /// Empty string means anonymous clients.
    pub user: String,
    pub action: Action,
    pub filter: String,
    pub allow: bool,
}

#[derive(Debug, Clone)]
pub struct Acl {
    rules: Vec<Rule>,
    default_allow: bool,
}

impl Acl {
    pub fn new(default_allow: bool) -> Self {
        Self { rules: Vec::new(), default_allow }
    }

    pub fn add(&mut self, rule: Rule) -> Result<(), String> {
        if !is_valid_filter(&rule.filter) {
            return Err(format!("invalid topic filter: {}", rule.filter));
        }
        self.rules.push(rule);
        Ok(())
    }

    /// Removes the rules of a user for an action on a filter; true when there was one.
    pub fn remove(&mut self, user: &str, action: Action, filter: &str) -> bool {
        let before = self.rules.len();
        self.rules.retain(|r| r.user != user || r.action != action || r.filter != filter);
        self.rules.len() != before
    }

    pub fn rules(&self) -> &[Rule] {
        &self.rules
    }

    pub fn is_allowed(&self, user: &str, action: Action, topic_or_filter: &str) -> bool {
        for rule in &self.rules {
            if rule.user != user || rule.action != action {
                continue;
            }
            let hit = match action {
                Action::Publish => matches(&rule.filter, topic_or_filter),
                Action::Subscribe => rule.filter == "#" || rule.filter == topic_or_filter,
            };
            if hit {
                return rule.allow;
            }
        }
        self.default_allow
    }

    /// Whether a rule allows this concrete name: the first rule of the user for the action whose filter matches it
    /// decides, and with none the answer is no, whatever the default is.
    pub fn is_granted(&self, user: &str, action: Action, name: &str) -> bool {
        self.rules.iter().find(|r| r.user == user && r.action == action && matches(&r.filter, name)).is_some_and(|r| r.allow)
    }

    /// Parses an ACL file:
    ///   default allow|deny
    ///   rule <user|-> publish|subscribe <filter> allow|deny
    /// `-` stands for anonymous clients. Blank lines and lines starting with `#` are ignored.
    pub fn parse(text: &str) -> Result<Acl, String> {
        let mut acl = Acl::new(true);
        for (n, raw) in text.lines().enumerate() {
            let line = raw.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<&str> = line.split_whitespace().collect();
            let fail = |m: &str| format!("acl line {}: {m}", n + 1);
            match fields.as_slice() {
                ["default", value] => {
                    acl.default_allow = parse_allow(value).ok_or_else(|| fail("default must be allow or deny"))?;
                }
                ["rule", user, action, filter, verdict] => {
                    let action = match *action {
                        "publish" => Action::Publish,
                        "subscribe" => Action::Subscribe,
                        _ => return Err(fail("action must be publish or subscribe")),
                    };
                    let allow = parse_allow(verdict).ok_or_else(|| fail("verdict must be allow or deny"))?;
                    let user = if *user == "-" { String::new() } else { user.to_string() };
                    acl.add(Rule { user, action, filter: filter.to_string(), allow })
                        .map_err(|e| fail(&e))?;
                }
                _ => return Err(fail("expected 'default allow|deny' or 'rule <user|-> publish|subscribe <filter> allow|deny'")),
            }
        }
        Ok(acl)
    }
}

fn parse_allow(text: &str) -> Option<bool> {
    match text {
        "allow" => Some(true),
        "deny" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_matching_rule_wins_and_default_applies_otherwise() {
        let acl = Acl::parse(
            "# sensors may publish their own room only\n\
             default deny\n\
             rule sensor publish sensors/+/temp allow\n\
             rule - publish public/# allow\n",
        )
        .unwrap();
        assert!(acl.is_allowed("sensor", Action::Publish, "sensors/kitchen/temp"));
        assert!(!acl.is_allowed("sensor", Action::Publish, "sensors/kitchen/humidity"));
        assert!(acl.is_allowed("", Action::Publish, "public/news"));
        assert!(!acl.is_allowed("mallory", Action::Publish, "public/news"));
    }

    #[test]
    fn deny_rule_before_allow_rule_takes_precedence() {
        let acl = Acl::parse("rule - subscribe secret/# deny\nrule - subscribe # allow\n").unwrap();
        assert!(!acl.is_allowed("", Action::Subscribe, "secret/#"));
        assert!(acl.is_allowed("", Action::Subscribe, "public/#"));
    }

    #[test]
    fn subscribe_rules_need_equal_filter_or_hash() {
        let acl = Acl::parse("default deny\nrule bob subscribe sensors/# allow\n").unwrap();
        assert!(acl.is_allowed("bob", Action::Subscribe, "sensors/#"));
        assert!(!acl.is_allowed("bob", Action::Subscribe, "sensors/kitchen"), "subscribe is not a containment check");
    }

    #[test]
    fn bad_lines_and_filters_are_rejected() {
        assert!(Acl::parse("rule a publish a/# maybe").is_err());
        assert!(Acl::parse("rule a shout a/b allow").is_err());
        assert!(Acl::parse("rule a publish a/#/b allow").is_err());
        assert!(Acl::parse("nonsense").is_err());
    }
}
