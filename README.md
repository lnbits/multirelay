# Multirelay

Multirelay is an admin-managed Nostr relay multiplexer for LNbits. Clients connect to one WebSocket. The extension forwards subscriptions and signed events to the configured public `wss://` relays and shares the same upstream sockets across clients. Upstream relays provide the event history.

## Use

Install the runtime ZIP on LNbits 1.8.0-rc1 or later with inbound and outbound WASM WebSocket support. Approve the requested storage, WebSocket and extension scheduler permissions and activate the extension as admin-only. CI tests against the [LNbits host revision](https://github.com/lnbits/lnbits/commit/685f9cb5049a5a941c8cc9ecfe521eaa13c6efab).

To let another user manage Multirelay, grant access under **Extensions → Installed → Manage → Allowed users**. They can change the shared relay list, rotate the private token and run diagnostics. Removing their grant blocks further dashboard and management API access.

Open Multirelay, add your upstream relay URLs and copy the private relay URL into your Nostr client. Rotating the token disconnects private clients. Enabling public access also opens `/api/v1/ext/multirelay` without a token. You can disable either endpoint independently to disconnect its clients. The upstream table shows connection status, traffic counters and the latest relay notice. The NIP-17 diagnostic tests the configured relay pool. It encrypts a kind-14 message inside a signed kind-1059 gift wrap, then checks that an upstream acknowledges and returns that wrap. It defaults to a temporary self-message. With a distinct recipient it also publishes a separately encrypted sender copy. This diagnostic uses the configured upstreams directly and does not discover a recipient’s inbox relays.

Select **NIP-11 config** to edit the relay information document. Its HTTP handler uses the existing `ext.storage.read_public` grant for the `records.relay_info` field. Approve this grant when upgrading. A private relay URL requires its current path token.

Clients can fetch the document at either enabled relay URL with `Accept: application/nostr+json`. Invalid tokens and disabled URLs return HTTP 404.

## Internal WASM clients

On an LNbits host with internal WebSocket support, approve the caller’s `websocket.connect_internal` permission for the `multirelay` target. Multirelay uses its existing `websocket.listen` grant. Both external URLs can remain disabled. The caller opens a named connection to `multirelay` and sends standard NIP-01 frames over that connection. Each merchant should have a distinct connection name. Multiple connections may use the same subscription ID.

Only LNbits sets `internalExtensionId` on a client callback. The handler checks that metadata and requires a null token for internal clients. It never uses a query parameter or client frame to identify an extension. The dashboard groups internal connections by calling extension. URL token rotation and URL access switches affect only the corresponding external clients. Revoke the caller’s grant to disconnect its internal clients.

Internal clients receive a `NOTICE` with `error: no upstream relays connected` if none are connected at admission or when the last upstream disconnects. The next connection restores subscriptions and emits `upstream relays connected`. Clients can keep their subscriptions during an outage. If every connected upstream explicitly rejects an internal subscription, the client receives a sanitized `CLOSED` response and must resubscribe. A single rejection leaves other upstreams available. A publication still needs a positive `OK` from an upstream, and that acknowledgment alone does not confirm delivery to the intended recipient.

After a restart, listen grant revocation or reactivation, the first internal client’s host-issued `internalSessionId` lets Multirelay retire stale internal routes and reopen named upstreams at the next maintenance tick. Relay settings, traffic counters and private credentials survive this process. Callers must reopen their own connections and resubscribe.

## Relay behavior

- Each `REQ` receives an independent upstream subscription ID. Filters are forwarded to each connected relay, including newly connected relays. A replacement `REQ`, a `CLOSE`, or a client disconnect releases the previous subscription.
- Signed events from upstreams are checked against the subscription and delivered once per event ID per subscription. The extension stores seen IDs for active subscriptions and removes them in batches after closure.
- Clients receive a single `EOSE` when every queried upstream has finished or disconnected. Five seconds is the fallback deadline. On the current host the extension observes it on the next socket callback or maintenance tick. With silent peers, the minute schedule can delay delivery. Live events continue after `EOSE`.
- A publication goes to all connected relays. The first affirmative upstream `OK` acknowledges it to the publisher. A rejection from one relay leaves the remaining relays a chance to accept. When every relay rejects or the confirmation window expires, the publisher receives a negative `OK`.
- Adding a relay saves its URL immediately. The dashboard then attempts to connect. The maintenance schedule retries offline relays and restores connections after a restart. Socket and invocation limits come from LNbits. Idle client routing records expire after 24 hours.
- Supported client commands are `REQ`, `EVENT`, and `CLOSE`. Upstream relays that require a signer for NIP-42 authentication need separate support.
- The WASM host exposes text frames and connection state. WebSocket ping latency is unavailable on this host revision.

## Build and verify

Use Rust 1.96.1, the `wasm32-wasip2` target, a WASI C compiler for the Nostr crate, Node.js, and Python 3.12. Set `CC_wasm32_wasip2` and `AR_wasm32_wasip2` to the WASI SDK's clang and llvm-ar. For a toolchain with an external sysroot also set `CFLAGS_wasm32_wasip2`. CI pins the SDK download and its checksum.

- `make check` checks Rust formatting, browser JavaScript and runs Rust unit tests.
- `make build` builds the component into `wasm/multirelay.wasm`.
- `make package` writes the installable runtime package to `dist/multirelay.zip`.
- `make test-integration LNBITS_CORE_PATH=/path/to/lnbits PYTHON=/path/to/lnbits/.venv/bin/python` rebuilds and tests the ZIP. Install the core checkout's locked test dependencies first. The suite uses a temporary SQLite database, real Wasmtime invocations, ordinary WebSocket clients, a WASM callback fixture for two internal connections and two local relay peers. It verifies private NIP-04 routing, suppression of duplicate events, isolated acknowledgments and outage recovery with both external endpoints disabled. It runs independently of live LNbits instances and public relays.
- `make test-compose LNBITS_CORE_PATH=/path/to/lnbits PYTHON=/path/to/lnbits/.venv/bin/python` builds the ZIP and tests it against two independent strfry relays. It requires Docker with Compose v2. Each run creates a temporary Compose project, binds random loopback ports and removes the containers afterward. The suite checks overlapping histories, publication to both relays, recovery from an upstream outage, live changes to the relay list, and clients reusing a subscription ID. Different tag limits exercise mixed and unanimous publication rejections. The restart test starts a new LNbits test-host process on the original SQLite storage and waits for the real scheduler to reconnect both upstreams before using the saved private token.

CI runs on branches and pull requests. A separate Compose job downloads and tests the same ZIP as the host integration job. A matching version tag such as `v0.1.0` publishes the verified ZIP and SHA-256 checksum after both jobs pass.
