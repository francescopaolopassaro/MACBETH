//! MQTT-compatible topic rules: `+` matches one level, `#` matches the rest and must be last.
//! Topics starting with `$` are not matched by a filter whose first level is a wildcard.

/// A concrete topic name: non-empty and without wildcard characters.
pub fn is_valid_topic_name(topic: &str) -> bool {
    !topic.is_empty() && !topic.contains(['+', '#', '\0'])
}

/// A subscription filter: wildcards only as whole levels, `#` only as the last level.
pub fn is_valid_filter(filter: &str) -> bool {
    if filter.is_empty() || filter.contains('\0') {
        return false;
    }
    let levels: Vec<&str> = filter.split('/').collect();
    for (i, level) in levels.iter().enumerate() {
        match *level {
            "#" if i != levels.len() - 1 => return false,
            "#" | "+" => {}
            l if l.contains('+') || l.contains('#') => return false,
            _ => {}
        }
    }
    true
}

/// Returns true when `topic` is selected by `filter`.
pub fn matches(filter: &str, topic: &str) -> bool {
    if topic.starts_with('$') && (filter.starts_with('+') || filter.starts_with('#')) {
        return false;
    }
    let f: Vec<&str> = filter.split('/').collect();
    let t: Vec<&str> = topic.split('/').collect();
    for (i, level) in f.iter().enumerate() {
        if *level == "#" {
            return true;
        }
        if i >= t.len() {
            return false;
        }
        if *level != "+" && *level != t[i] {
            return false;
        }
    }
    f.len() == t.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcards_follow_mqtt_rules() {
        assert!(matches("a/+/c", "a/xyz/c"));
        assert!(!matches("a/+", "a/b/c"));
        assert!(matches("a/#", "a"));
        assert!(matches("#", "anything/at/all"));
        assert!(!matches("#", "$SYS/broker"));
        assert!(matches("$SYS/#", "$SYS/broker"));
    }

    #[test]
    fn filter_validation() {
        assert!(is_valid_filter("a/+/c"));
        assert!(is_valid_filter("a/#"));
        assert!(!is_valid_filter("a/#/c"));
        assert!(!is_valid_filter("a/b+/c"));
        assert!(is_valid_topic_name("a/b/c"));
        assert!(!is_valid_topic_name("a/+"));
    }
}
