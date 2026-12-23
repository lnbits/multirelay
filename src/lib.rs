//! NIP-01 routing. The LNbits component persists this state between callbacks.
use nostr::prelude::{ClientMessage, Event, Filter, RelayMessage};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[cfg(target_arch = "wasm32")]
mod component;
#[cfg(any(target_arch = "wasm32", test))]
mod info;
#[cfg(target_arch = "wasm32")]
use info::RelayInfo;

const MAX_SUBSCRIPTIONS: usize = 32;
const MAX_PENDING: usize = 128;
const MAX_FRAME: usize = 64 * 1024;
const PROBE: &str = "diagnostic";
const OFFLINE: &str = "error: no upstream relays connected";
const ONLINE: &str = "upstream relays connected";

#[derive(Default, Serialize, Deserialize)]
struct Access {
    public: bool,
    #[serde(default)]
    private_disabled: bool,
    token: String,
}

impl Access {
    // Only the host supplies this event envelope. Never inspect a Nostr frame
    // or a URL parameter for an internal identity.
    fn admit(&self, event: &Value, now: u64) -> Option<Client> {
        let token = event["token"].as_str();
        let internal_extension = match event.get("internalExtensionId") {
            Some(Value::String(id)) if !id.is_empty() && event["token"].is_null() => {
                Some(id.clone())
            }
            None if self.accepts(token) => None,
            _ => return None,
        };
        Some(Client {
            public: token.is_none() && internal_extension.is_none(),
            internal_extension,
            active_at: now,
        })
    }

    fn accepts(&self, token: Option<&str>) -> bool {
        match token {
            None => self.public,
            Some(s) => !self.private_disabled && !s.is_empty() && s == self.token,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Relay {
    name: String,
    socket: Option<String>,
    pending_close: Option<(String, Vec<String>)>,
    sent: u64,
    received: u64,
    failures: u32,
    retry_at: u64,
    notice: String,
}

#[derive(Serialize, Deserialize)]
struct Client {
    // Older router records only distinguish public and private URL clients.
    internal_extension: Option<String>,
    public: bool,
    active_at: u64,
}

#[derive(Serialize, Deserialize)]
struct Subscription {
    client: String,
    original: String,
    filters: Vec<Value>,
    has_history: bool,
    waiting: BTreeSet<String>,
    #[serde(default)]
    rejected: BTreeSet<String>,
    deadline: Option<u64>,
}

#[derive(Serialize, Deserialize)]
struct Publication {
    clients: BTreeSet<String>,
    waiting: BTreeSet<String>,
    deadline: u64,
}

#[derive(Serialize, Deserialize)]
enum Effect {
    CloseRelay(String),
    CloseClient(String),
    Up(VecDeque<String>, String),
    Down(String, Value),
}

#[derive(Default, Serialize, Deserialize)]
struct Router {
    sequence: u64,
    relays: BTreeMap<String, Relay>,
    clients: BTreeMap<String, Client>,
    internal_session: Option<String>,
    subs: BTreeMap<String, Subscription>,
    publications: BTreeMap<String, Publication>,
    retired: VecDeque<String>,
    outbox: VecDeque<Effect>,
    delivering: Option<String>,
    probe: Option<Probe>,
}

#[derive(Serialize, Deserialize)]
struct Probe {
    id: String,
    deadline: u64,
    published: bool,
    received: bool,
    status: String,
}

/// Cryptography and exact per-subscription deduplication use host facilities.
trait Events {
    fn valid(&self, event: &Event) -> bool;
    fn first_seen(&self, subscription: &str, id: &str) -> bool;
}

impl Router {
    fn sockets(&self) -> BTreeSet<String> {
        self.relays
            .values()
            .filter_map(|r| r.socket.clone())
            .collect()
    }

    fn broadcast(&mut self, frame: &str, sockets: &BTreeSet<String>) {
        if !sockets.is_empty() {
            self.outbox
                .push_back(Effect::Up(sockets.iter().cloned().collect(), frame.into()));
        }
    }

    fn reply(&mut self, client: &str, frame: Value) {
        if client == PROBE {
            if let Some(probe) = self.probe.as_mut() {
                match frame[0].as_str() {
                    Some("OK") if frame[1] == probe.id => {
                        probe.published = frame[2] == true;
                        if !probe.published {
                            probe.status = "Publish rejected".into();
                        }
                    }
                    Some("EVENT") if frame[2]["id"] == probe.id => probe.received = true,
                    _ => {}
                }
                if probe.published && probe.received {
                    probe.status = "Round trip confirmed".into();
                }
            }
        } else if self.clients.contains_key(client) {
            self.outbox.push_back(Effect::Down(client.into(), frame));
        }
    }

    fn internal_clients(&self) -> BTreeMap<&str, usize> {
        let mut callers = BTreeMap::new();
        for id in self
            .clients
            .values()
            .filter_map(|c| c.internal_extension.as_deref())
        {
            *callers.entry(id).or_default() += 1;
        }
        callers
    }

    fn notify_internal(&mut self, notice: &str) {
        for (id, client) in &self.clients {
            if client.internal_extension.is_some() {
                self.outbox
                    .push_back(Effect::Down(id.clone(), json!(["NOTICE", notice])));
            }
        }
    }

    fn connected(&mut self, id: &str, client: Client, session: Option<&str>) {
        if client.internal_extension.is_some() {
            let Some(session) = session.filter(|s| !s.is_empty()) else {
                self.outbox.push_back(Effect::CloseClient(id.into()));
                return;
            };
            if self
                .internal_session
                .as_deref()
                .is_some_and(|s| s != session)
            {
                // A restart or re-registration may bypass closed callbacks.
                // Keep relay settings and counters. The next maintenance pass
                // opens by name, reusing sockets already restored by the host.
                let old: Vec<_> = self
                    .clients
                    .iter()
                    .filter(|(_, c)| c.internal_extension.is_some())
                    .map(|(id, _)| id.clone())
                    .collect();
                // Revoking listen permission leaves outbound sockets alive.
                // Only send CLOSE once open by name confirms the same socket.
                let retired: Vec<_> = self
                    .subs
                    .iter()
                    .filter(|(_, s)| old.contains(&s.client))
                    .map(|(wire, _)| wire.clone())
                    .collect();
                for relay in self.relays.values_mut() {
                    if let Some(socket) = relay.socket.take() {
                        relay.pending_close = Some((socket, retired.clone()));
                    }
                    relay.retry_at = 0;
                }
                for id in old {
                    self.disconnect(&id);
                }
            }
            self.internal_session = Some(session.into());
            if self.sockets().is_empty() {
                self.outbox
                    .push_back(Effect::Down(id.into(), json!(["NOTICE", OFFLINE])));
            }
        }
        self.clients.insert(id.into(), client);
    }

    fn client_message(&mut self, client: &str, text: &str, now: u64, events: &impl Events) {
        if client != PROBE {
            let Some(session) = self.clients.get_mut(client) else {
                return;
            };
            session.active_at = now;
        }
        if text.len() > MAX_FRAME {
            self.reply(client, json!(["NOTICE", "Frame exceeds 64 KiB"]));
            return;
        }
        let Ok(message) = ClientMessage::from_json(text) else {
            self.reply(client, json!(["NOTICE", "Invalid Nostr message"]));
            return;
        };
        match message {
            ClientMessage::Req {
                subscription_id,
                filters,
            } => {
                let name = subscription_id.to_string();
                if name.is_empty() || name.len() > 64 || filters.len() > 16 || text.len() > 8192 {
                    self.reply(
                        client,
                        json!(["CLOSED", name, "invalid: subscription exceeds limits"]),
                    );
                    return;
                }
                self.close_subscription(client, &name);
                if self.subs.values().filter(|s| s.client == client).count() >= MAX_SUBSCRIPTIONS
                    || self.subs.len() >= 128
                {
                    self.reply(
                        client,
                        json!(["CLOSED", name, "rate-limited: too many subscriptions"]),
                    );
                    return;
                }
                self.sequence += 1;
                let wire = format!("m{:x}", self.sequence);
                let sockets = self.sockets();
                let sub = Subscription {
                    client: client.into(),
                    original: name,
                    // Preserve relay-specific filter fields when forwarding and reconnecting.
                    filters: serde_json::from_str::<Vec<Value>>(text)
                        .expect("parsed REQ")
                        .into_iter()
                        .skip(2)
                        .collect(),
                    has_history: false,
                    waiting: sockets.clone(),
                    rejected: BTreeSet::new(),
                    deadline: Some(now + 5),
                };
                self.broadcast(&request_frame(&wire, &sub.filters), &sockets);
                self.subs.insert(wire, sub);
                self.finish_requests(now);
            }
            ClientMessage::Close(id) => self.close_subscription(client, id.as_str()),
            ClientMessage::Event(event) => {
                let id = event.id.to_hex();
                if !events.valid(&event) {
                    self.reply(
                        client,
                        json!(["OK", id, false, "invalid: event verification failed"]),
                    );
                    return;
                }
                if let Some(p) = self.publications.get_mut(&id) {
                    p.clients.insert(client.into());
                    return;
                }
                let sockets = self.sockets();
                if sockets.is_empty() || self.publications.len() >= MAX_PENDING {
                    self.reply(client, json!(["OK", id, false, "error: no relay capacity"]));
                    return;
                }
                self.publications.insert(
                    id,
                    Publication {
                        clients: BTreeSet::from([client.into()]),
                        waiting: sockets.clone(),
                        deadline: now + 15,
                    },
                );
                self.broadcast(text, &sockets);
            }
            _ => self.reply(
                client,
                json!([
                    "NOTICE",
                    "Supported client messages are REQ, EVENT and CLOSE"
                ]),
            ),
        }
    }

    fn close_subscription(&mut self, client: &str, original: &str) {
        if let Some(wire) = self
            .subs
            .iter()
            .find(|(_, s)| s.client == client && s.original == original)
            .map(|(wire, _)| wire.clone())
        {
            let sub = self.subs.remove(&wire).expect("active subscription");
            self.broadcast(&json!(["CLOSE", wire]).to_string(), &self.sockets());
            if sub.has_history {
                self.retired.push_back(wire);
            }
        }
    }

    fn disconnect(&mut self, client: &str) {
        self.clients.remove(client);
        let names: Vec<_> = self
            .subs
            .values()
            .filter(|s| s.client == client)
            .map(|s| s.original.clone())
            .collect();
        for name in names {
            self.close_subscription(client, &name);
        }
        self.publications.retain(|_, p| {
            p.clients.remove(client);
            !p.clients.is_empty()
        });
        self.outbox
            .retain(|e| !matches!(e,Effect::Down(id,_) if id==client));
    }

    fn opened(&mut self, url: &str, socket: String, now: u64) {
        let offline = self.sockets().is_empty();
        let Some(relay) = self.relays.get_mut(url) else {
            return;
        };
        relay.retry_at = now + 60;
        relay.failures = 0;
        if relay.socket.as_ref() == Some(&socket) {
            return;
        }
        let old = relay.socket.replace(socket.clone());
        if let Some((previous, retired)) = relay.pending_close.take()
            && previous == socket
        {
            for wire in retired {
                self.outbox.push_back(Effect::Up(
                    VecDeque::from([socket.clone()]),
                    json!(["CLOSE", wire]).to_string(),
                ));
            }
        }
        for (wire, sub) in &mut self.subs {
            if let Some(old) = &old {
                sub.waiting.remove(old);
            }
            if sub.deadline.is_some() {
                sub.waiting.insert(socket.clone());
            }
            self.outbox.push_back(Effect::Up(
                VecDeque::from([socket.clone()]),
                request_frame(wire, &sub.filters),
            ));
        }
        if let Some(old) = old {
            self.lost(&old, now);
        }
        if offline {
            self.notify_internal(ONLINE);
        }
    }

    fn lost(&mut self, socket: &str, now: u64) {
        for sub in self.subs.values_mut() {
            sub.waiting.remove(socket);
            sub.rejected.remove(socket);
        }
        for p in self.publications.values_mut() {
            p.waiting.remove(socket);
        }
        for effect in &mut self.outbox {
            if let Effect::Up(ids, _) = effect {
                ids.retain(|id| id != socket);
            }
        }
        self.finish_requests(now);
        if self.sockets().is_empty() {
            self.notify_internal(OFFLINE);
        }
    }

    fn relay_message(&mut self, socket: &str, text: &str, now: u64, events: &impl Events) {
        let Some(relay) = self
            .relays
            .values_mut()
            .find(|r| r.socket.as_deref() == Some(socket))
        else {
            return;
        };
        if text.len() > MAX_FRAME {
            return;
        }
        let Ok(message) = RelayMessage::from_json(text) else {
            return;
        };
        relay.received += 1;
        match message {
            RelayMessage::Event {
                subscription_id,
                event,
            } => {
                let wire = subscription_id.as_str();
                let Some(sub) = self.subs.get_mut(wire) else {
                    return;
                };
                if !sub.filters.iter().any(|raw| {
                    serde_json::from_value::<Filter>(raw.clone())
                        .is_ok_and(|f| f.match_event(&event, Default::default()))
                }) || !events.valid(&event)
                    || !events.first_seen(wire, &event.id.to_hex())
                {
                    return;
                }
                sub.has_history = true;
                let (client, original) = (sub.client.clone(), sub.original.clone());
                if let Some(session) = self.clients.get_mut(&client) {
                    session.active_at = now;
                }
                self.reply(&client, json!(["EVENT", original, event]));
            }
            RelayMessage::EndOfStoredEvents(id) => {
                if let Some(sub) = self.subs.get_mut(id.as_str()) {
                    sub.waiting.remove(socket);
                }
            }
            RelayMessage::Closed {
                subscription_id,
                message,
            } => {
                relay.notice = message.chars().take(256).collect();
                if let Some(sub) = self.subs.get_mut(subscription_id.as_str()) {
                    sub.waiting.remove(socket);
                    sub.rejected.insert(socket.to_owned());
                }
            }
            RelayMessage::Notice(message) => relay.notice = message.chars().take(256).collect(),
            RelayMessage::Ok {
                event_id, status, ..
            } => {
                let id = event_id.to_hex();
                if let Some(p) = self.publications.get_mut(&id)
                    && p.waiting.remove(socket)
                    && status
                {
                    self.publish_result(&id, true, "");
                }
            }
            _ => {}
        }
        self.finish_requests(now);
    }

    fn publish_result(&mut self, id: &str, accepted: bool, reason: &str) {
        if let Some(p) = self.publications.remove(id) {
            for client in p.clients {
                self.reply(&client, json!(["OK", id, accepted, reason]));
            }
        }
    }

    fn finish_requests(&mut self, now: u64) {
        let sockets = self.sockets();
        let mut rejected = Vec::new();
        let mut complete = Vec::new();
        for sub in self.subs.values_mut() {
            // CLOSED is terminal for this upstream, even after its EOSE.
            // Keep the subscription while any other upstream can deliver.
            if !sockets.is_empty()
                && sockets.is_subset(&sub.rejected)
                && self
                    .clients
                    .get(&sub.client)
                    .is_some_and(|c| c.internal_extension.is_some())
            {
                rejected.push((sub.client.clone(), sub.original.clone()));
            } else if sub
                .deadline
                .is_some_and(|t| t <= now || sub.waiting.is_empty())
            {
                sub.deadline = None;
                sub.waiting.clear();
                complete.push((sub.client.clone(), sub.original.clone()));
            }
        }
        for (client, id) in rejected {
            self.close_subscription(&client, &id);
            self.reply(
                &client,
                json!([
                    "CLOSED",
                    id,
                    "error: all upstream relays rejected the subscription"
                ]),
            );
        }
        for (client, id) in complete {
            self.reply(&client, json!(["EOSE", id]));
        }
        let failed: Vec<_> = self
            .publications
            .iter()
            .filter(|(_, p)| p.deadline <= now || p.waiting.is_empty())
            .map(|(id, _)| id.clone())
            .collect();
        for id in failed {
            self.publish_result(&id, false, "error: no upstream confirmed publication");
        }
    }
}

fn request_frame(wire: &str, filters: &[Value]) -> String {
    let mut frame = vec![json!("REQ"), json!(wire)];
    frame.extend_from_slice(filters);
    Value::Array(frame).to_string()
}

fn relay_url(value: &str) -> Result<String, &'static str> {
    let url = url::Url::parse(value).map_err(|_| "Invalid relay URL")?;
    if value.len() > 512
        || url.scheme() != "wss"
        || !url.has_host()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("Use a public wss:// relay URL without credentials or a fragment");
    }
    Ok(url.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    #[derive(Default)]
    struct Memory(RefCell<BTreeSet<(String, String)>>);
    impl Events for Memory {
        fn valid(&self, _: &Event) -> bool {
            true
        }
        fn first_seen(&self, sub: &str, id: &str) -> bool {
            self.0.borrow_mut().insert((sub.into(), id.into()))
        }
    }
    fn router() -> Router {
        let mut r = Router::default();
        for socket in ["a", "b"] {
            r.relays.insert(
                socket.into(),
                Relay {
                    socket: Some(socket.into()),
                    ..Default::default()
                },
            );
        }
        for client in ["c", "d"] {
            r.clients.insert(
                client.into(),
                Client {
                    internal_extension: None,
                    public: true,
                    active_at: 0,
                },
            );
        }
        r
    }
    fn replies(r: &Router) -> Vec<(&str, &Value)> {
        r.outbox
            .iter()
            .filter_map(|e| {
                if let Effect::Down(id, v) = e {
                    Some((id.as_str(), v))
                } else {
                    None
                }
            })
            .collect()
    }
    #[test]
    fn private_access_fails_closed_even_before_initialization() {
        let mut a = Access::default();
        assert!(!a.accepts(None) && !a.accepts(Some("")));
        a.token = "secret".into();
        assert!(a.accepts(Some("secret")));
        a.public = true;
        assert!(a.accepts(None));
        assert!(!a.accepts(Some("wrong")));
        a.private_disabled = true;
        assert!(a.accepts(None) && !a.accepts(Some("secret")));
    }
    fn internal_client() -> Client {
        Access {
            private_disabled: true,
            ..Default::default()
        }
        .admit(
            &json!({"internalExtensionId":"marketstalls", "token":null}),
            42,
        )
        .unwrap()
    }
    #[test]
    fn only_a_trusted_internal_origin_bypasses_url_access() {
        let client = internal_client();
        assert_eq!(client.internal_extension.as_deref(), Some("marketstalls"));
        assert!(!client.public);
        let access = Access::default();
        for event in [
            json!({"token":"marketstalls"}),
            json!({"text":"{\"internalExtensionId\":\"marketstalls\"}"}),
            json!({"internalExtensionId":""}),
            json!({"internalExtensionId":"marketstalls", "token":"private"}),
        ] {
            assert!(access.admit(&event, 42).is_none());
        }
        let old: Client = serde_json::from_value(json!({"public":false,"active_at":17})).unwrap();
        assert!(old.internal_extension.is_none() && !old.public);
        let old_router = serde_json::to_value(router()).unwrap();
        let mut old_router = old_router.as_object().unwrap().clone();
        old_router.remove("internal_session");
        assert!(
            serde_json::from_value::<Router>(Value::Object(old_router))
                .unwrap()
                .internal_session
                .is_none()
        );
    }
    #[test]
    fn notices_only_reach_internal_clients_on_pool_transitions() {
        let mut r = router();
        r.connected("first", internal_client(), Some("session"));
        r.relays.remove("a");
        r.lost("a", 1);
        assert!(replies(&r).is_empty());
        r.relays.get_mut("b").unwrap().socket = None;
        r.lost("b", 2);
        r.connected("second", internal_client(), Some("session"));
        assert_eq!(r.internal_clients()["marketstalls"], 2);
        assert_eq!(
            replies(&r),
            vec![
                ("first", &json!(["NOTICE", OFFLINE])),
                ("second", &json!(["NOTICE", OFFLINE])),
            ]
        );
        r.outbox.clear();
        r.opened("b", "restored".into(), 5);
        r.opened("b", "restored".into(), 6);
        assert_eq!(
            replies(&r),
            vec![
                ("first", &json!(["NOTICE", ONLINE])),
                ("second", &json!(["NOTICE", ONLINE])),
            ]
        );
    }
    #[test]
    fn restarted_target_retires_stale_internal_routes_and_reopens_named_relays() {
        let mut r = router();
        let db = Memory::default();
        r.connected("first", internal_client(), Some("before"));
        for c in ["first", "c"] {
            r.client_message(c, r#"["REQ","same",{}]"#, 1, &db);
        }
        r.subs.get_mut("m1").unwrap().has_history = true;
        r.relays.get_mut("a").unwrap().sent = 12;
        r.outbox.clear();
        r.connected("next", internal_client(), Some("after"));
        assert_eq!(r.internal_clients()["marketstalls"], 1);
        assert!(!r.clients.contains_key("first"));
        assert_eq!(r.retired.front().unwrap(), "m1");
        assert_eq!(r.subs.len(), 1);
        assert_eq!(r.subs["m2"].client, "c");
        assert_eq!(r.relays["a"].sent, 12);
        assert!(r.sockets().is_empty());
        assert_eq!(replies(&r), vec![("next", &json!(["NOTICE", OFFLINE]))]);
        r.client_message("next", r#"["REQ","same",{}]"#, 2, &db);
        r.outbox.clear();
        r.opened("a", "new".into(), 3);
        assert_eq!(r.sockets(), BTreeSet::from(["new".into()]));
        assert_eq!(replies(&r), vec![("next", &json!(["NOTICE", ONLINE]))]);
        assert!(
            r.outbox
                .iter()
                .any(|e| matches!(e, Effect::Up(_, text) if input_json(text)[1] == "m3"))
        );
    }
    #[test]
    fn listener_reactivation_closes_retired_wires_only_on_reused_sockets() {
        let mut r = router();
        r.connected("first", internal_client(), Some("old"));
        for c in ["first", "c"] {
            r.client_message(c, r#"["REQ","same",{}]"#, 1, &Memory::default());
        }
        r.connected("next", internal_client(), Some("new"));
        r.outbox.clear();
        r.opened("a", "a".into(), 2);
        r.opened("a", "a".into(), 3);
        r.opened("b", "replacement".into(), 4);
        let upstream: Vec<_> = r
            .outbox
            .iter()
            .filter_map(|effect| match effect {
                Effect::Up(ids, text) => Some((ids[0].as_str(), input_json(text))),
                _ => None,
            })
            .collect();
        assert_eq!(
            upstream,
            vec![
                ("a", json!(["CLOSE", "m1"])),
                ("a", json!(["REQ", "m2", {}])),
                ("replacement", json!(["REQ", "m2", {}])),
            ]
        );
    }
    #[test]
    fn internal_subscription_needs_at_least_one_willing_upstream() {
        let db = Memory::default();
        for mixed in [true, false] {
            let mut r = router();
            r.connected("first", internal_client(), Some("session"));
            r.client_message("first", r#"["REQ","orders",{"kinds":[4]}]"#, 1, &db);
            let rejected = r#"["CLOSED","m1","auth-required: private details"]"#;
            r.relay_message("a", rejected, 2, &db);
            assert!(replies(&r).is_empty());
            if mixed {
                r.relay_message("b", r#"["EOSE","m1"]"#, 3, &db);
                assert_eq!(replies(&r), vec![("first", &json!(["EOSE", "orders"]))]);
                r.outbox.clear();
                assert_eq!(r.subs.len(), 1);
            }
            r.relay_message("b", rejected, 4, &db);
            assert!(r.subs.is_empty());
            assert_eq!(
                replies(&r),
                vec![(
                    "first",
                    &json!([
                        "CLOSED",
                        "orders",
                        "error: all upstream relays rejected the subscription"
                    ])
                )]
            );
            r.client_message("first", r#"["REQ","orders",{}]"#, 5, &db);
            assert!(r.subs["m2"].rejected.is_empty());
        }
    }

    #[test]
    fn validates_and_normalizes_relay_urls() {
        assert_eq!(
            relay_url("wss://RELAY.example").unwrap(),
            "wss://relay.example/"
        );
        for url in [
            "ws://test.example",
            "wss://a:b@relay.example",
            "wss://relay.example/#key",
            "invalid",
        ] {
            assert!(relay_url(url).is_err());
        }
    }
    #[test]
    fn subscription_ids_are_isolated_and_all_filters_survive_replay() {
        let mut r = router();
        let db = Memory::default();
        for c in ["c", "d"] {
            r.client_message(c, r#"["REQ","same",{"kinds":[1]},{"kinds":[4]}]"#, 100, &db);
        }
        assert_eq!(r.subs.len(), 2);
        r.outbox.clear();
        r.opened("b", "new".into(), 101);
        let sent: Vec<_> = r
            .outbox
            .iter()
            .filter_map(|e| {
                if let Effect::Up(id, f) = e {
                    assert_eq!(id.front().unwrap(), "new");
                    Some(input_json(f))
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(sent.len(), 2);
        assert_ne!(sent[0][1], sent[1][1]);
        assert_eq!(sent[0][3], json!({"kinds":[4]}));
        r.client_message("d", r#"["CLOSE","same"]"#, 101, &db);
        assert_eq!(r.subs.len(), 1);
        assert_eq!(r.subs.values().next().unwrap().client, "c");
        r.disconnect("c");
        assert!(r.clients.get("c").is_none() && r.subs.is_empty());
    }
    fn input_json(s: &str) -> Value {
        serde_json::from_str(s).unwrap()
    }
    #[test]
    fn eose_once_at_deadline_or_when_all_distinct_relays_finish() {
        let db = Memory::default();
        for timeout in [true, false] {
            let mut r = router();
            r.client_message("c", r#"["REQ","feed",{}]"#, 100, &db);
            for _ in 0..2 {
                r.relay_message("a", r#"["EOSE","m1"]"#, 101, &db);
            }
            r.finish_requests(104);
            assert!(replies(&r).is_empty());
            if timeout {
                r.finish_requests(105);
            }
            r.relay_message("b", r#"["EOSE","m1"]"#, 106, &db);
            assert_eq!(replies(&r), vec![("c", &json!(["EOSE", "feed"]))]);
            assert_eq!(r.subs.len(), 1);
        }
    }
    #[test]
    fn acknowledgments_only_count_targeted_relays_and_answer_all_publishers_once() {
        let mut r = router();
        let db = Memory::default();
        let id = "ab".repeat(32);
        r.publications.insert(
            id.clone(),
            Publication {
                clients: BTreeSet::from(["c".into(), "d".into()]),
                waiting: r.sockets(),
                deadline: 20,
            },
        );
        let ack = |ok| json!(["OK", id, ok, ""]).to_string();
        r.relay_message("unknown", &ack(true), 10, &db);
        r.relay_message("a", &ack(false), 10, &db);
        assert!(replies(&r).is_empty());
        r.relay_message("b", &ack(true), 11, &db);
        r.relay_message("b", &ack(true), 11, &db);
        assert_eq!(replies(&r).len(), 2);
        assert!(replies(&r).iter().all(|(_, v)| v[2] == true));
    }
    #[test]
    fn rejection_and_disconnect_finish_pending_publication() {
        let mut r = router();
        let id = "ab".repeat(32);
        r.publications.insert(
            id.clone(),
            Publication {
                clients: BTreeSet::from(["c".into()]),
                waiting: r.sockets(),
                deadline: 20,
            },
        );
        r.relay_message(
            "b",
            &json!(["OK", id, false, "blocked"]).to_string(),
            10,
            &Memory::default(),
        );
        r.lost("a", 11);
        assert_eq!(replies(&r).len(), 1);
        assert_eq!(replies(&r)[0].1[2], false);
    }
    #[test]
    fn replacing_subscription_discards_old_eose_and_cleans_seen_scope() {
        let mut r = router();
        let db = Memory::default();
        r.client_message("c", r#"["REQ","a",{}]"#, 100, &db);
        r.subs.get_mut("m1").unwrap().has_history = true;
        r.client_message("c", r#"["REQ","a",{}]"#, 100, &db);
        r.relay_message("a", r#"["EOSE","m1"]"#, 101, &db);
        assert_eq!(r.retired.front().unwrap(), "m1");
        assert_eq!(r.subs["m2"].waiting.len(), 2);
    }
}
