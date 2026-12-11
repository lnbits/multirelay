use nostr::nips::nip11::RelayInformationDocument;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use url::Url;

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct RelayInfo(Map<String, Value>);

impl Default for RelayInfo {
    fn default() -> Self {
        Self(Map::from_iter([
            ("name".into(), json!("Multirelay")),
            (
                "description".into(),
                json!("A shared pool of Nostr relays."),
            ),
            ("supported_nips".into(), json!([1, 11])),
            (
                "software".into(),
                json!("https://github.com/lnbits/multirelay"),
            ),
            ("version".into(), json!(env!("CARGO_PKG_VERSION"))),
        ]))
    }
}

impl RelayInfo {
    pub(super) fn parse(value: &Value) -> Result<Self, &'static str> {
        let fields = value
            .as_object()
            .ok_or("Expected a relay information document")?;
        if value.to_string().len() > 8192 {
            return Err("Relay information must fit in 8 KiB");
        }
        for (key, value) in fields {
            match key.as_str() {
                "name" | "description" | "version" if !value.is_string() => {
                    return Err("Name, description and version must be text");
                }
                "pubkey" | "self" => {
                    if !value.as_str().is_some_and(|s| {
                        !s.bytes().any(|b| b.is_ascii_uppercase())
                            && nostr::prelude::PublicKey::from_hex(s).is_ok()
                    }) {
                        return Err("Public keys must be 64 lowercase hex characters");
                    }
                }
                "banner" | "icon" | "software" | "terms_of_service" | "contact" => {
                    let url = value
                        .as_str()
                        .and_then(|s| Url::parse(s).ok())
                        .ok_or("Enter a valid URL or contact URI")?;
                    if !(matches!(url.scheme(), "http" | "https") && url.has_host()
                        || key == "contact" && url.scheme() == "mailto" && !url.path().is_empty())
                    {
                        return Err("Use an HTTP(S) URL or a mailto contact");
                    }
                }
                "supported_nips"
                    if !value.as_array().is_some_and(|a| {
                        a.iter().all(|n| n.as_u64().is_some_and(|n| n <= 65535))
                    }) =>
                {
                    return Err("Supported NIPs must be an array of nonnegative NIP numbers");
                }
                _ => {}
            }
        }
        RelayInformationDocument::deserialize(value)
            .map_err(|_| "Invalid NIP-11 relay information fields")?;
        Ok(Self(fields.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_defaults_and_optional_nip11_fields() {
        let mut document = serde_json::to_value(RelayInfo::default()).unwrap();
        document["contact"] = json!("mailto:ops@example.org");
        document["limitation"] = json!({"max_subscriptions":32});
        assert_eq!(
            serde_json::to_value(RelayInfo::parse(&document).unwrap()).unwrap(),
            document
        );
    }

    #[test]
    fn rejects_invalid_nip11_documents() {
        for document in [
            json!([]),
            json!({"name":3}),
            json!({"self":"abc"}),
            json!({"supported_nips":[1,-2]}),
            json!({"icon":"javascript:alert(1)"}),
            json!({"contact":false}),
            json!({"fees":{"publication":"free"}}),
            json!({"limitation":{"max_subscriptions":"many"}}),
            json!({"description":"x".repeat(8192)}),
        ] {
            assert!(RelayInfo::parse(&document).is_err());
        }
    }
}
