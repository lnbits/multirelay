use super::*;
use bitcoin_hashes::Sha256;
use serde::de::DeserializeOwned;

wit_bindgen::generate!({path:"wasm/multirelay.wit",world:"multirelay"});
use lnbits::extension::{host, nostr as crypto};

struct Component;
export!(Component);

struct Host;
impl Events for Host {
    fn valid(&self, event: &Event) -> bool {
        crypto::verify_event(&crypto::Event {
            event_json: json!(event).to_string(),
        })
        .valid
    }
    fn first_seen(&self, subscription: &str, id: &str) -> bool {
        let key = format!("{subscription}-{id}");
        if read("seen", &key).is_some() {
            return false;
        }
        write("seen", json!({"id":key,"subscription":subscription}));
        true
    }
}

fn read(table: &str, id: &str) -> Option<Value> {
    host::storage_get(&host::Key {
        table: table.into(),
        id: id.into(),
    })
    .data_json
    .map(|s| serde_json::from_str(&s).expect("invalid storage record"))
}

fn write(table: &str, data: Value) {
    host::storage_set(&host::Write {
        table: table.into(),
        data_json: data.to_string(),
    });
}

fn load<T: Default + DeserializeOwned>(id: &str) -> T {
    match read("records", id) {
        None => T::default(),
        Some(row) => serde_json::from_str(row["value"].as_str().expect("invalid state field"))
            .expect("invalid stored state"),
    }
}

fn save(id: &str, value: &impl Serialize) {
    write(
        "records",
        json!({"id":id,"value":serde_json::to_string(value).expect("invalid state")}),
    );
}

fn token() -> String {
    let generate = || {
        host::random_id(&host::Prefix {
            prefix: "mr".into(),
        })
        .id
    };
    format!("{}{}", generate(), generate())
}

#[derive(Deserialize)]
struct PublishedInfo {
    public: bool,
    private_token_hash: Option<Sha256>,
    document: RelayInfo,
}

fn published_info(row: &Value) -> Option<PublishedInfo> {
    row["relay_info"]
        .as_str()
        .map(|value| serde_json::from_str(value).expect("invalid stored relay information"))
}

fn settings() -> (Access, RelayInfo) {
    let row = read("records", "access").unwrap_or(Value::Null);
    let mut access: Access = row["value"]
        .as_str()
        .map(|value| serde_json::from_str(value).expect("invalid stored access settings"))
        .unwrap_or_default();
    if let Some(info) = published_info(&row) {
        return (access, info.document);
    }
    // Older installs stored the document separately from the access settings.
    let info: RelayInfo = load("nip11");
    if access.token.is_empty() {
        access.token = token();
    }
    save_settings(&access, &info);
    (access, info)
}

fn save_settings(access: &Access, info: &RelayInfo) {
    let published = json!({
        "public": access.public,
        "private_token_hash": (!access.private_disabled).then(|| Sha256::hash(access.token.as_bytes())),
        "document": info,
    });
    // One row update keeps HTTP access and WebSocket admission in sync.
    write(
        "records",
        json!({
            "id": "access",
            "value": serde_json::to_string(access).expect("invalid access settings"),
            "relay_info": published.to_string(),
        }),
    );
}

fn status(state: &Router, access: &Access, info: &RelayInfo) -> String {
    let relays: Vec<_> = state
        .relays
        .iter()
        .map(|(url, r)| {
            json!({
                "url":url,"connected":r.socket.is_some(),"sent":r.sent,"received":r.received,
                "failures":r.failures,"notice":r.notice
            })
        })
        .collect();
    json!({"public":access.public,"private":!access.private_disabled,"token":access.token,"relays":relays,"clients":state.clients.len(),"internalClients":state.internal_clients(),"subscriptions":state.subs.len(),"probe":state.probe,"info":info}).to_string()
}

fn error(message: &str) -> String {
    json!({"ok":false,"error":message}).to_string()
}
fn input(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or(Value::Null)
}
fn socket(value: &str) -> host::Connection {
    host::Connection {
        connection_id: value.into(),
    }
}

impl Router {
    /// Host socket errors trap the invocation. Checkpoint each pending operation
    /// before I/O, so a failed peer cannot strand later operations on every retry.
    fn flush(&mut self) {
        for _ in 0..40 {
            let Some(effect) = self.outbox.pop_front() else {
                break;
            };
            match effect {
                Effect::Up(mut ids, text) => {
                    let Some(id) = ids.pop_front() else { continue };
                    if !ids.is_empty() {
                        self.outbox.push_front(Effect::Up(ids, text.clone()));
                    }
                    let Some(r) = self
                        .relays
                        .values_mut()
                        .find(|r| r.socket.as_deref() == Some(&id))
                    else {
                        continue;
                    };
                    r.sent += 1;
                    save("router", self);
                    host::websocket_send(&host::Frame {
                        connection_id: id,
                        text,
                    });
                }
                Effect::Down(id, value) => {
                    if !self.clients.contains_key(&id) {
                        continue;
                    }
                    self.delivering = Some(id.clone());
                    save("router", self);
                    let result = host::websocket_send_client(&host::Frame {
                        connection_id: id.clone(),
                        text: value.to_string(),
                    });
                    self.delivering = None;
                    if !result.sent {
                        self.disconnect(&id);
                    }
                }
                Effect::CloseRelay(id) => {
                    save("router", self);
                    host::websocket_close(&socket(&id));
                }
                Effect::CloseClient(id) => {
                    save("router", self);
                    host::websocket_close_client(&socket(&id));
                }
            }
        }
        save("router", self);
    }

    fn remove_client(&mut self, id: &str) {
        self.disconnect(id);
        self.outbox.push_back(Effect::CloseClient(id.into()));
    }

    fn clean_seen(&mut self) {
        let Some(wire) = self.retired.front() else {
            return;
        };
        let page = host::storage_get_paginated(&host::PageRequest {
            table: "seen".into(),
            filters_json: json!({"subscription":wire}).to_string(),
            limit: 24,
        });
        let rows: Vec<Value> = serde_json::from_str(&page.rows_json).expect("invalid storage page");
        for row in &rows {
            host::storage_delete(&host::Key {
                table: "seen".into(),
                id: row["id"].as_str().expect("missing row id").into(),
            });
        }
        if rows.len() as u64 >= page.total {
            self.retired.pop_front();
        }
    }

    fn connect_relay(&mut self, url: &str, now: u64) {
        let Some(relay) = self.relays.get_mut(url) else {
            return;
        };
        relay.failures = relay.failures.saturating_add(1);
        relay.retry_at = now + (1u64 << relay.failures.min(8));
        let name = relay.name.clone();
        let previous = relay.socket.take();
        // A failed dial traps. Leave the persisted relay offline and eligible
        // for a later retry; never dial on inbound client or relay callbacks.
        save("router", self);
        let conn = host::websocket_open(&host::OpenRequest {
            url: url.into(),
            name: Some(name),
        });
        self.relays.get_mut(url).expect("configured relay").socket = previous;
        self.opened(url, conn.connection_id, now);
    }

    fn retry_relays(&mut self, now: u64) {
        let mut due: Vec<_> = self
            .relays
            .iter()
            .filter(|(_, r)| r.retry_at <= now)
            .map(|(url, r)| (r.retry_at, url.clone()))
            .collect();
        // Oldest first, so an unavailable relay cannot starve the others.
        due.sort();
        for (_, url) in due.into_iter().take(4) {
            self.connect_relay(&url, now);
        }
    }

    fn advance(&mut self, now: u64) {
        // A trapped send can leave a disconnected recipient's subscriptions
        // behind. All exports are serialized for the same extension owner.
        if let Some(dead) = self.delivering.take() {
            self.disconnect(&dead);
        }
        self.finish_requests(now);
        self.clean_seen();
        if self
            .probe
            .as_ref()
            .is_some_and(|p| p.deadline <= now || (p.published && p.received))
        {
            self.close_subscription(PROBE, "probe");
            if let Some(p) = &mut self.probe
                && p.status == "Waiting for relays"
            {
                p.status = "Timed out".into();
            }
        }
    }
}

impl Guest for Component {
    fn dashboard(_: String) -> String {
        let (access, info) = settings();
        status(&load("router"), &access, &info)
    }

    fn configure(request: String) -> String {
        let data = input(&request);
        let now = host::now().timestamp;
        let mut state: Router = load("router");
        let (mut access, info) = settings();
        match data["action"].as_str() {
            Some("save-info") => {
                let info = match RelayInfo::parse(&data["info"]) {
                    Ok(info) => info,
                    Err(message) => return error(message),
                };
                save_settings(&access, &info);
                return status(&state, &access, &info);
            }
            Some(action @ ("access" | "private-access")) => {
                let public = action == "access";
                let key = if public { "public" } else { "private" };
                let Some(enabled) = data[key].as_bool() else {
                    return error("Expected a boolean access setting");
                };
                if public {
                    access.public = enabled;
                } else {
                    access.private_disabled = !enabled;
                }
                save_settings(&access, &info);
                if !enabled {
                    let ids: Vec<_> = state
                        .clients
                        .iter()
                        .filter(|(_, c)| c.internal_extension.is_none() && c.public == public)
                        .map(|(id, _)| id.clone())
                        .collect();
                    for id in ids {
                        state.remove_client(&id);
                    }
                }
            }
            Some("rotate") => {
                access.token = token();
                save_settings(&access, &info);
                let ids: Vec<_> = state
                    .clients
                    .iter()
                    .filter(|(_, c)| c.internal_extension.is_none() && !c.public)
                    .map(|(id, _)| id.clone())
                    .collect();
                for id in ids {
                    state.remove_client(&id);
                }
            }
            Some(action @ ("add" | "connect" | "remove")) => {
                let url = match relay_url(data["url"].as_str().unwrap_or_default()) {
                    Ok(url) => url,
                    Err(e) => return error(e),
                };
                if action == "add" {
                    if state.relays.contains_key(&url) {
                        return error("Relay already configured");
                    }
                    if state.relays.len() >= 32 {
                        return error("At most 32 relays can be configured");
                    }
                    let name = host::random_id(&host::Prefix {
                        prefix: "relay".into(),
                    })
                    .id;
                    state.relays.insert(
                        url.clone(),
                        Relay {
                            name,
                            ..Default::default()
                        },
                    );
                } else if action == "connect" {
                    if !state.relays.contains_key(&url) {
                        return error("Unknown relay");
                    }
                    state.connect_relay(&url, now);
                } else if let Some(relay) = state.relays.remove(&url)
                    && let Some(s) = relay.socket
                {
                    state.lost(&s, now);
                    state.outbox.push_back(Effect::CloseRelay(s));
                }
            }
            _ => return error("Unknown settings action"),
        }
        state.advance(now);
        state.flush();
        status(&state, &access, &info)
    }

    fn relay_info(request: String) -> String {
        let row = host::storage_get_public(&host::Key {
            table: "records".into(),
            id: "access".into(),
        });
        // The manifest maps the path to path_token. LNbits folds query keys to camelCase.
        let params = input(&request);
        let info = row
            .data_json
            .and_then(|row| published_info(&input(&row)))
            .filter(|info| match params["path_token"].as_str() {
                Some(token) => info.private_token_hash == Some(Sha256::hash(token.as_bytes())),
                None => info.public,
            });
        let (status, content_type, body) = match info {
            Some(info) => (200, "application/nostr+json", json!(info.document)),
            None => (404, "application/json", json!({"detail": "Not found"})),
        };
        json!({
            "status": status,
            "headers": {
                "Content-Type": content_type,
                "Access-Control-Allow-Origin": "*",
                "Access-Control-Allow-Methods": "GET, OPTIONS",
                "Access-Control-Allow-Headers": "Accept",
                "Cache-Control": "no-store"
            },
            "body": body
        })
        .to_string()
    }

    fn client_event(request: String) -> String {
        let data = input(&request);
        let Some(id) = data["connectionId"].as_str() else {
            return error("Missing connection ID");
        };
        let kind = data["type"].as_str();
        if kind == Some("connect") {
            let access: Access = load("access");
            return json!({"accept": access.admit(&data, 0).is_some()}).to_string();
        }
        let now = host::now().timestamp;
        let mut state: Router = load("router");
        state.advance(now);
        match kind {
            Some("connected") => {
                let access: Access = load("access");
                if let Some(client) = access.admit(&data, now) {
                    state.connected(id, client, data["internalSessionId"].as_str());
                } else {
                    state.outbox.push_back(Effect::CloseClient(id.into()));
                }
            }
            Some("message") => {
                state.client_message(id, data["text"].as_str().unwrap_or_default(), now, &Host)
            }
            Some("closed") => state.disconnect(id),
            _ => return error("Unknown client callback"),
        }
        state.flush();
        "{}".into()
    }

    fn relay_event(request: String) -> String {
        let data = input(&request);
        let Some(id) = data["connectionId"].as_str() else {
            return error("Missing connection ID");
        };
        let now = host::now().timestamp;
        let mut state: Router = load("router");
        state.advance(now);
        match data["type"].as_str() {
            Some("closed") => {
                if let Some(r) = state
                    .relays
                    .values_mut()
                    .find(|r| r.socket.as_deref() == Some(id))
                {
                    r.socket = None;
                    r.failures = r.failures.saturating_add(1);
                    r.retry_at = now + 2;
                    r.notice = format!("Connection closed ({})", data["code"]);
                    state.lost(id, now);
                }
            }
            Some("message") => {
                state.relay_message(id, data["text"].as_str().unwrap_or_default(), now, &Host)
            }
            _ => return error("Unknown relay callback"),
        }
        state.flush();
        "{}".into()
    }

    fn maintain(_: String) -> String {
        settings();
        let now = host::now().timestamp;
        let mut state: Router = load("router");
        state.advance(now);
        // A crash cannot deliver closed callbacks. Retire abandoned routing data.
        let expired: Vec<_> = state
            .clients
            .iter()
            .filter(|(_, c)| now.saturating_sub(c.active_at) >= 86400)
            .map(|(id, _)| id.clone())
            .collect();
        for id in expired {
            state.remove_client(&id);
        }
        // A failed dial traps. Deliver due client replies before attempting it.
        if !state.outbox.is_empty() {
            state.flush();
        }
        state.retry_relays(now);
        state.flush();
        "{}".into()
    }

    fn test_message(request: String) -> String {
        let data = input(&request);
        let mut state: Router = load("router");
        if state.sockets().is_empty() {
            return error("Connect a relay first");
        }
        let message = data["message"]
            .as_str()
            .unwrap_or("Multirelay round-trip test");
        if message.is_empty() || message.len() > 1024 {
            return error("Enter up to 1024 bytes of text");
        }
        let keys = match data["senderKey"].as_str().filter(|s| !s.is_empty()) {
            Some(key) => crypto::Keys {
                private_key: key.into(),
                public_key: crypto::get_public_key(&crypto::Secret {
                    private_key: key.into(),
                })
                .public_key,
            },
            None => crypto::generate_keypair(),
        };
        let recipient = match data["recipient"].as_str().filter(|s| !s.is_empty()) {
            Some(key) => {
                crypto::normalize_public_key(&crypto::PublicKey {
                    public_key: key.into(),
                })
                .public_key
            }
            None => keys.public_key.clone(),
        };
        let now = host::now().timestamp;
        let rumor = json!({"kind":14,"created_at":now,"tags":[["p",recipient]],"content":message});
        let wrap = |dest: &str| {
            input(
                &crypto::gift_wrap(&crypto::Gift {
                    private_key: keys.private_key.clone(),
                    event_json: rumor.to_string(),
                    recipient: dest.into(),
                })
                .event_json,
            )
        };
        let event = wrap(&recipient);
        let id = event["id"].as_str().expect("gift wrap event id");
        state.disconnect(PROBE);
        state.probe = Some(Probe {
            id: id.into(),
            deadline: now + 30,
            published: false,
            received: false,
            status: "Waiting for relays".into(),
        });
        state.client_message(
            PROBE,
            &json!(["REQ","probe",{"ids":[id]}]).to_string(),
            now,
            &Host,
        );
        state.client_message(PROBE, &json!(["EVENT", event]).to_string(), now, &Host);
        if recipient != keys.public_key {
            let copy = wrap(&keys.public_key);
            state.client_message(PROBE, &json!(["EVENT", copy]).to_string(), now, &Host);
        }
        state.flush();
        json!({"probe":state.probe}).to_string()
    }
}
