//! Tenant scoping, identical to the .NET `MacbethConnection` rules:
//! topics live under `tenants/{tenant}/...` and presence under `tenants/{tenant}/services/{service}/{instance}/status`.

pub const DEFAULT_TENANT: &str = "default";

/// Tenant names: 1 to 63 lowercase letters, digits or '-', starting with a letter or digit.
pub fn is_valid_tenant(tenant: &str) -> bool {
    let bytes = tenant.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return false;
    }
    let first_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
    first_ok && bytes.iter().all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Broker topic for an application topic inside a tenant.
pub fn scoped_topic(tenant: &str, topic: &str) -> String {
    format!("tenants/{tenant}/{topic}")
}

/// Presence topic of one service instance in one tenant.
pub fn status_topic(tenant: &str, service: &str, instance: &str) -> String {
    format!("tenants/{tenant}/services/{service}/{instance}/status")
}

/// Removes the tenant prefix from a broker topic. Returns None when the topic belongs to another tenant.
pub fn strip_tenant<'a>(tenant: &str, broker_topic: &'a str) -> Option<&'a str> {
    let prefix = format!("tenants/{tenant}/");
    broker_topic.strip_prefix(prefix.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_names_follow_the_dotnet_rules() {
        assert!(is_valid_tenant("acme"));
        assert!(is_valid_tenant("acme-2"));
        assert!(!is_valid_tenant("Acme"));
        assert!(!is_valid_tenant("-acme"));
        assert!(!is_valid_tenant("bad tenant"));
        assert!(!is_valid_tenant(""));
        assert!(!is_valid_tenant(&"a".repeat(64)));
    }

    #[test]
    fn topics_are_scoped_and_stripped() {
        assert_eq!(scoped_topic("acme", "invoices/created"), "tenants/acme/invoices/created");
        assert_eq!(status_topic("acme", "billing", "b-1"), "tenants/acme/services/billing/b-1/status");
        assert_eq!(strip_tenant("acme", "tenants/acme/invoices/created"), Some("invoices/created"));
        assert_eq!(strip_tenant("acme", "tenants/globex/invoices/created"), None);
    }
}
