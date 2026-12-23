"""Exercise the release manifest and routing against controllable WebSocket peers."""

import asyncio
import json
import re
from contextlib import AsyncExitStack
from pathlib import Path
from zipfile import ZipFile

import httpx
import nostr_sdk as sdk
import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed, InvalidStatus

from relay_host import (
    BASE,
    RELAY_URLS,
    ROOT,
    frame,
    packaged_host,
    sign_in_new_account,
    signed,
)


class Relay:
    def __init__(self):
        self.frames = asyncio.Queue()
        self.socket = None
        self.connections = 0

    async def accept(self, connection):
        self.socket = connection
        self.connections += 1
        async for message in connection:
            await self.frames.put(json.loads(message))

    async def next(self, command):
        frame = await asyncio.wait_for(self.frames.get(), 5)
        assert frame[0] == command, frame
        return frame

    async def send(self, *frame):
        await self.socket.send(json.dumps(frame))


def test_release_manifest_matches_compiled_component():
    from wasmtime import Engine
    from wasmtime.component import Component

    with ZipFile(ROOT / "dist/multirelay.zip") as archive:
        manifest = json.loads(archive.read("multirelay/config.json"))
        assert manifest["admin_only"] and manifest["extension_type"] == "wasm"
        public_routes = [
            (r["method"], r["path"], r["export"])
            for r in manifest["api_routes"]
            if r["auth"] != "admin"
        ]
        assert public_routes == [
            ("GET", "/", "relay-info"),
            ("GET", "/{token}", "relay-info"),
        ]
        public_read = next(
            p for p in manifest["permissions"] if p["id"] == "ext.storage.read_public"
        )
        assert public_read["policies"] == [
            {"table_name": "records", "public_fields": ["relay_info"]}
        ]
        assert all(r["auth"] == "admin" for r in manifest["ui_routes"])
        engine = Engine()
        component = Component(
            engine, archive.read("multirelay/" + manifest["wasm"]["module"])
        )
        exports = component.type.exports(engine)
        for e in manifest["wasm"]["exports"]:
            assert e["name"] in exports and e["sync"]
        backend = {
            name
            for name in component.type.imports(engine)
            if name.startswith("lnbits:")
        }
        assert backend == {"lnbits:extension/host", "lnbits:extension/nostr"}


@pytest.mark.anyio
async def test_granted_user_manages_shared_relays_until_revoked(tmp_path, monkeypatch):
    peer = Relay()
    url = RELAY_URLS[0]
    async with AsyncExitStack() as stack:
        server = await stack.enter_async_context(serve(peer.accept, "127.0.0.1", 0))
        target = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        admin = await stack.enter_async_context(
            packaged_host(tmp_path, monkeypatch, {url: target})
        )
        from lnbits.settings import settings

        # LNbits loads the dashboard template relative to its working directory.
        monkeypatch.chdir(Path(settings.lnbits_path).parent)
        user = await stack.enter_async_context(
            httpx.AsyncClient(base_url=admin.api.base_url)
        )
        user_id = await sign_in_new_account(user)
        page = "/ext/multirelay"
        grants = "/api/v1/extension/multirelay/allowed-users"
        assert (await user.get(BASE + "/status")).status_code == 403
        assert (await user.get(page)).status_code == 403

        (await admin.api.put(grants, json={"user": user_id})).raise_for_status()
        assert (await user.get(grants)).status_code == 403
        (await user.get(page)).raise_for_status()
        frame_config = await user.post(BASE + "/_ui/frame", json={"path": page})
        frame_config.raise_for_status()
        (await user.get(frame_config.json()["frameUrl"])).raise_for_status()

        schema = (await user.get("/openapi.json")).json()
        for path in (BASE, BASE + "/{token}"):
            responses = schema["paths"][path]["get"]["responses"]
            assert "application/nostr+json" in responses["200"]["content"]
            assert "404" in responses
        previous = await admin.get()
        accept = {"Accept": "application/nostr+json"}
        assert (await user.get(BASE, headers=accept)).status_code == 404
        default = await user.get(BASE + "/" + previous["token"], headers=accept)
        default.raise_for_status()
        assert (
            sdk.RelayInformationDocument.from_json(default.text).name() == "Multirelay"
        )
        document = {
            "name": "Grant test",
            "contact": "mailto:relay@example.org",
            "supported_nips": [1, 11],
        }
        saved = await user.post(
            BASE + "/settings", json={"action": "save-info", "info": document}
        )
        assert saved.json()["info"] == document
        invalid = await user.post(
            BASE + "/settings",
            json={"action": "save-info", "info": {"supported_nips": [-1]}},
        )
        assert invalid.json()["ok"] is False
        async with httpx.AsyncClient(
            base_url=admin.api.base_url,
            headers={**accept, "Origin": "https://client.example"},
        ) as reader:
            private_url = BASE + "/" + previous["token"]
            token_keys = ("token", "path_token", "pathToken")
            query_token = dict.fromkeys(token_keys, previous["token"])
            info = await reader.get(private_url)
            assert info.status_code == 200 and info.json() == document
            parsed = sdk.RelayInformationDocument.from_json(info.text)
            assert parsed.name() == document["name"] and parsed.supported_nips() == [
                1,
                11,
            ]
            assert info.headers["content-type"] == "application/nostr+json"
            assert info.headers["cache-control"] == "no-store"
            assert info.headers["access-control-allow-origin"] == "*"
            assert "GET" in info.headers["access-control-allow-methods"]
            assert "Accept" in info.headers["access-control-allow-headers"]
            assert (
                await reader.get(BASE, params=query_token)
            ).status_code == 404
            assert (
                await reader.get(
                    private_url,
                    params=dict.fromkeys(token_keys, "invalid"),
                )
            ).json() == document
            denied = await reader.get(BASE + "/invalid")
            assert denied.status_code == 404 and denied.json() == {
                "detail": "Not found"
            }
            assert denied.headers["content-type"] == "application/json"
            assert denied.headers["cache-control"] == "no-store"
            assert denied.headers["access-control-allow-origin"] == "*"
            await admin.configure(action="access", public=True)
            assert (await reader.get(BASE)).json() == document
            permissions_url = "/api/v1/extension/multirelay/permissions"
            grants_response = await admin.api.get(permissions_url)
            grants_response.raise_for_status()
            permissions = grants_response.json()["extension_permissions"]
            without_listener = [p for p in permissions if p["id"] != "websocket.listen"]
            (
                await admin.api.put(
                    permissions_url, json={"permissions": without_listener}
                )
            ).raise_for_status()
            assert (await reader.get(BASE)).json() == document
            assert (await reader.get(private_url)).json() == document
            assert (
                await reader.get(BASE + "/wrong", params=query_token)
            ).status_code == 404
            with pytest.raises(InvalidStatus) as rejected:
                async with connect(admin.websocket_url, proxy=None):
                    pytest.fail(
                        "WebSocket accepted after revoking the listener permission"
                    )
            assert rejected.value.response.status_code == 403
            (
                await admin.api.put(permissions_url, json={"permissions": permissions})
            ).raise_for_status()
            await admin.configure(action="private-access", private=False)
            assert (await reader.get(private_url)).status_code == 404
            assert (await reader.get(BASE)).json() == document
            await admin.configure(action="private-access", private=True)
            await admin.configure(action="access", public=False)
            assert (await reader.get(BASE)).status_code == 404
        for action in ("add", "connect"):
            result = await user.post(
                BASE + "/settings", json={"action": action, "url": url}
            )
            result.raise_for_status()
        rotated = await user.post(BASE + "/settings", json={"action": "rotate"})
        rotated.raise_for_status()
        shared = await admin.get()
        assert [r["url"] for r in shared["relays"] if r["connected"]] == [url]
        assert shared["token"] == rotated.json()["token"] != previous["token"]
        assert (await user.get(private_url, headers=accept)).status_code == 404
        (
            await user.post(BASE + "/test", json={"message": "granted user"})
        ).raise_for_status()
        _, sub, _ = await peer.next("REQ")
        _, event = await peer.next("EVENT")
        await peer.send("EVENT", sub, event)
        await peer.send("OK", event["id"], True, "")
        async with asyncio.timeout(5):
            while (await admin.get())["probe"]["status"] != "Round trip confirmed":
                await asyncio.sleep(0.05)

        pending = await user.post(BASE + "/_ui/frame", json={"path": page})
        pending.raise_for_status()
        allowed = await admin.api.get(grants)
        allowed.raise_for_status()
        (grant,) = allowed.json()
        (await admin.api.delete(grants + "/" + grant["reference"])).raise_for_status()
        assert (await user.get(page)).status_code == 403
        assert (await user.get(pending.json()["frameUrl"])).status_code == 403
        assert (
            await user.post(BASE + "/_ui/frame", json={"path": page})
        ).status_code == 403
        assert (await user.get(BASE + "/status")).status_code == 403
        assert (
            await user.post(BASE + "/settings", json={"action": "rotate"})
        ).status_code == 403
        assert (await user.post(BASE + "/test", json={})).status_code == 403
        assert (await admin.get())["token"] == shared["token"]


@pytest.mark.anyio
async def test_packaged_multirelay(tmp_path, monkeypatch):
    async with AsyncExitStack() as stack:
        peers = [Relay(), Relay()]
        local = {}
        for url, peer in zip(RELAY_URLS, peers, strict=True):
            server = await stack.enter_async_context(serve(peer.accept, "127.0.0.1", 0))
            local[url] = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"

        host = await stack.enter_async_context(
            packaged_host(tmp_path, monkeypatch, local)
        )
        from lnbits.core.wasm_ext.wasm.invoke import invoke_wasm_extension_export

        api, base_ws = host.api, host.websocket_url
        get, configure = host.get, host.configure
        for name in ("app.js", "app.css", "assets/icon.png"):
            asset = await api.get("/ext-assets/multirelay/" + name)
            assert asset.status_code == 200 and len(asset.content) > 100
        # The opaque iframe can only load assets mounted by the extension host.
        html = (tmp_path / "extensions/multirelay/ui/index.html").read_text()
        for asset_path in re.findall(r'(?:src|href)="([^"]+)"', html):
            assert (await api.get(asset_path)).status_code == 200
        status = await get()
        assert status["private"] and not status["public"] and status["token"]
        for path in [base_ws, base_ws + "/invalid"]:
            with pytest.raises(InvalidStatus):
                async with connect(path, proxy=None):
                    pytest.fail("Unauthorized client admitted")
        for url in RELAY_URLS:
            await configure(action="add", url=url)
            await configure(action="connect", url=url)
        await configure(action="access", public=True)
        a = await stack.enter_async_context(connect(base_ws, proxy=None))
        b = await stack.enter_async_context(
            connect(base_ws + "/" + status["token"], proxy=None)
        )
        req = ["REQ", "feed", {"kinds": [4]}, {"kinds": [1]}]
        await a.send(json.dumps(req))
        requests = [await p.next("REQ") for p in peers]
        wire_a = requests[0][1]
        assert requests[0] == requests[1] and requests[0][2:] == req[2:]
        await b.send(json.dumps(req))
        wire_b = (await peers[0].next("REQ"))[1]
        assert wire_b != wire_a and (await peers[1].next("REQ"))[1] == wire_b
        assert [p.connections for p in peers] == [1, 1]
        event = signed()
        await peers[0].send("EVENT", wire_a, {**event, "content": "tampered"})
        await peers[0].send("EVENT", wire_a, event)
        await peers[1].send("EVENT", wire_a, event)
        await peers[0].send("EOSE", wire_a)
        await peers[1].send("EOSE", wire_a)
        assert await frame(a) == ["EVENT", "feed", event]
        assert await frame(a) == ["EOSE", "feed"]
        await peers[1].send("EVENT", wire_b, event)
        assert await frame(b) == ["EVENT", "feed", event]
        # Both upstreams remain silent on b's subscription. On this host the
        # first invocation after its deadline sends exactly one EOSE. Late
        # events must still be delivered on the same subscription.
        offline = "wss://unavailable.example/"
        await configure(action="add", url=offline)
        await asyncio.sleep(5.05)
        with pytest.raises(ValueError, match="Cannot open WebSocket"):
            await invoke_wasm_extension_export(
                "multirelay",
                "maintain",
                {},
                owner_id="extension:multirelay",
                context="schedule",
            )
        assert await frame(b) == ["EOSE", "feed"]
        relays = {r["url"]: r for r in (await get())["relays"]}
        assert relays[offline]["failures"] == 1 and not relays[offline]["connected"]
        assert all(relays[url]["connected"] for url in RELAY_URLS)
        await configure(action="remove", url=offline)
        late = signed()
        await peers[0].send("EOSE", wire_b)
        await peers[0].send("EVENT", wire_b, late)
        assert await frame(b) == ["EVENT", "feed", late]
        await a.send(json.dumps(["EVENT", event]))
        for p in peers:
            assert await p.next("EVENT") == ["EVENT", event]
        await peers[0].send("OK", event["id"], False, "blocked")
        await peers[1].send("OK", event["id"], True, "")
        assert await frame(a) == ["OK", event["id"], True, ""]
        await a.send(json.dumps(["CLOSE", "feed"]))
        for p in peers:
            assert await p.next("CLOSE") == ["CLOSE", wire_a]
        # Close and reconnect a simulated upstream, then replay only live filters.
        await peers[1].socket.close()
        async with asyncio.timeout(5):
            while (await get())["relays"][1]["connected"]:
                await asyncio.sleep(0.02)
        await asyncio.sleep(2.05)
        await invoke_wasm_extension_export(
            "multirelay",
            "maintain",
            {},
            owner_id="extension:multirelay",
            context="schedule",
        )
        assert await peers[1].next("REQ") == ["REQ", wire_b, *req[2:]]
        assert peers[1].connections == 2
        rotated = await configure(action="rotate")
        async with asyncio.timeout(5):
            with pytest.raises(ConnectionClosed):
                while await b.recv():
                    pass
        private_url = base_ws + "/" + rotated["token"]
        async with connect(private_url, proxy=None) as private_client:
            await configure(action="private-access", private=False)
            with pytest.raises(ConnectionClosed):
                await asyncio.wait_for(private_client.recv(), 5)
        with pytest.raises(InvalidStatus):
            async with connect(private_url, proxy=None):
                pytest.fail("Private access remains enabled")
        assert (await get())["clients"] == 1
        await configure(action="access", public=False)
        async with asyncio.timeout(5):
            with pytest.raises(ConnectionClosed):
                await a.recv()
        sender, recipient = sdk.Keys.generate(), sdk.Keys.generate()
        response = await api.post(
            BASE + "/test",
            json={
                "message": "integration round trip",
                "senderKey": sender.secret_key().to_bech32(),
                "recipient": recipient.public_key().to_bech32(),
            },
        )
        response.raise_for_status()
        for p in peers:
            # One close for the revoked private client may precede the probe.
            first = await asyncio.wait_for(p.frames.get(), 5)
            if first[0] == "CLOSE":
                first = await p.next("REQ")
            assert first[0] == "REQ"
            rumors = []
            wrapper_keys = set()
            for keys in (recipient, sender):
                _, gift = await p.next("EVENT")
                assert (
                    gift["kind"] == 1059
                    and "integration round trip" not in gift["content"]
                )
                assert gift["tags"][0][:2] == ["p", keys.public_key().to_hex()]
                wrapper_keys.add(gift["pubkey"])
                event = sdk.Event.from_json(json.dumps(gift))
                assert event.verify()
                unwrapped = await sdk.UnwrappedGift.from_gift_wrap(
                    sdk.NostrSigner.keys(keys), event
                )
                assert unwrapped.sender().to_hex() == sender.public_key().to_hex()
                rumor = json.loads(unwrapped.rumor().as_json())
                assert "sig" not in rumor and rumor["kind"] == 14
                assert rumor["tags"] == [["p", recipient.public_key().to_hex()]]
                assert rumor["content"] == "integration round trip"
                rumors.append(rumor)
                if keys is recipient:
                    await p.send("EVENT", first[1], gift)
                await p.send("OK", gift["id"], True, "")
            assert rumors[0] == rumors[1]
            assert (
                len(wrapper_keys) == 2
                and sender.public_key().to_hex() not in wrapper_keys
            )
        async with asyncio.timeout(5):
            while (await get())["probe"]["status"] != "Round trip confirmed":
                await asyncio.sleep(0.05)

        # A failed dial must keep the relay configuration and the healthy
        # upstreams usable. Failure traps are confined to the admin action.
        await configure(action="add", url=offline)
        failed = await api.post(
            BASE + "/settings", json={"action": "connect", "url": offline}
        )
        assert failed.is_error
        relays = {r["url"]: r for r in (await get())["relays"]}
        assert relays[offline]["failures"] == 1 and not relays[offline]["connected"]
        assert all(relays[url]["connected"] for url in RELAY_URLS)
        await configure(action="remove", url=offline)


async def install_internal_caller(stack, monkeypatch, tmp_path):
    """Run a tiny WASM callback that returns each received frame unchanged."""
    from collections import defaultdict

    from fastapi import FastAPI
    from wasmtime import wat2wasm

    from lnbits.core.crud.extensions import create_installed_extension
    from lnbits.core.models.extensions import InstallableExtension
    from lnbits.core.wasm_ext.api.outbound_websockets import outbound_websockets
    from lnbits.core.wasm_ext.api.permissions import validate_wasm_extension_permissions
    from lnbits.core.wasm_ext.routes.register import (
        register_wasm_extension,
        unregister_wasm_extension,
    )
    from lnbits.core.wasm_ext.wasm import invoke
    from lnbits.core.wasm_ext.wasm.loader import load_wasm_extension
    from lnbits.settings import settings

    monkeypatch.setattr(settings, "lnbits_admin_extensions", ["multirelay", "buyer"])
    config = {
        "id": "buyer",
        "name": "Test client",
        "short_description": "Test client",
        "extension_type": "wasm",
        "version": "0.1.0",
        "admin_only": True,
        "wasm": {
            "module": "caller.wasm",
            "exports": [{"name": "receive", "visibility": "event"}],
        },
        "events": {"onWebSocket": "receive"},
        "permissions": [
            {"id": "websocket.connect_internal", "policies": [{"id": "multirelay"}]}
        ],
    }
    folder = tmp_path / "extensions/buyer"
    folder.mkdir()
    (folder / "config.json").write_text(json.dumps(config))
    (folder / "caller.wasm").write_bytes(
        wat2wasm((ROOT / "tests/caller.wat").read_text())
    )
    ext = load_wasm_extension("buyer")
    installed = InstallableExtension(
        id=ext.id,
        name=ext.name,
        version=ext.version,
        active=True,
        permissions=ext.config.permissions,
    )
    validate_wasm_extension_permissions(installed, installed.permissions, ext.config)
    await create_installed_extension(installed)
    app = FastAPI()
    await register_wasm_extension(app, ext.id)
    stack.callback(unregister_wasm_extension, app, ext.id)
    stack.push_async_callback(outbound_websockets.stop, ext.id)

    received = defaultdict(asyncio.Queue)
    dispatch = invoke.invoke_wasm_extension_export

    async def observe(*args, **kwargs):
        result = await dispatch(*args, **kwargs)
        if args[:2] == ("buyer", "receive"):
            received[result["connectionId"]].put_nowait(result)
        return result

    monkeypatch.setattr(invoke, "invoke_wasm_extension_export", observe)
    return outbound_websockets, received


@pytest.mark.anyio
async def test_internal_clients_share_upstreams_and_isolate_replies(
    tmp_path, monkeypatch
):
    async with AsyncExitStack() as stack:
        peers = [Relay(), Relay()]
        local = {}
        for url, peer in zip(RELAY_URLS, peers, strict=True):
            server = await stack.enter_async_context(serve(peer.accept, "127.0.0.1", 0))
            local[url] = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        host = await stack.enter_async_context(
            packaged_host(tmp_path, monkeypatch, local)
        )
        sockets, received = await install_internal_caller(stack, monkeypatch, tmp_path)

        async def send(client, *message):
            await sockets.send("buyer", None, client, json.dumps(message))

        async def receive(client):
            event = await asyncio.wait_for(received[client].get(), 8)
            assert event["type"] == "message", event
            return json.loads(event["text"])

        status = await host.configure(action="private-access", private=False)
        assert not status["public"] and not status["private"]
        for path in ["?internalExtensionId=buyer", "/buyer", "/" + status["token"]]:
            with pytest.raises(InvalidStatus):
                async with connect(host.websocket_url + path, proxy=None):
                    pytest.fail("External client bypassed endpoint controls")
        for url in RELAY_URLS:
            await host.configure(action="add", url=url)
            await host.configure(action="connect", url=url)

        a, b = await asyncio.gather(
            *(
                sockets.open_internal("buyer", None, "multirelay", name)
                for name in ("merchant-a", "merchant-b")
            )
        )
        assert a != b
        requests = []
        customers = [sdk.Keys.generate(), sdk.Keys.generate()]
        merchants = [sdk.Keys.generate(), sdk.Keys.generate()]
        for client, merchant in zip((a, b), merchants, strict=True):
            filters = {"kinds": [4], "#p": [merchant.public_key().to_hex()]}
            await send(client, "REQ", "orders", filters)
            first, second = [await p.next("REQ") for p in peers]
            assert first == second and first[2] == filters
            requests.append(first[1])
        assert requests[0] != requests[1]
        assert [peer.connections for peer in peers] == [1, 1]
        await host.configure(action="rotate")
        await host.configure(action="access", public=False)
        status = await host.configure(action="private-access", private=False)
        assert status["internalClients"] == {"buyer": 2}
        assert status["clients"] == status["subscriptions"] == 2

        for i, client in enumerate((a, b)):
            recipient = merchants[i].public_key()
            ciphertext = sdk.nip04_encrypt(
                customers[i].secret_key(), recipient, "order"
            )
            event = json.loads(
                sdk.EventBuilder(sdk.Kind(4), ciphertext)
                .tags([sdk.Tag.parse(["p", recipient.to_hex()])])
                .sign_with_keys(customers[i])
                .as_json()
            )
            for peer in peers:
                # A misrouted message on the other wire must fail its filter.
                await peer.send("EVENT", requests[1 - i], event)
                await peer.send("EVENT", requests[i], event)
                await peer.send("EOSE", requests[i])
            assert await receive(client) == ["EVENT", "orders", event]
            assert await receive(client) == ["EOSE", "orders"]

        event = signed()
        await send(a, "EVENT", event)
        for peer in peers:
            assert await peer.next("EVENT") == ["EVENT", event]
        await peers[0].send("OK", event["id"], False, "blocked")
        await peers[1].send("OK", event["id"], True, "")
        assert await receive(a) == ["OK", event["id"], True, ""]

        await sockets.close("buyer", None, a)
        for peer in peers:
            assert await peer.next("CLOSE") == ["CLOSE", requests[0]]
        for peer in peers:
            await peer.socket.close()
        assert await receive(b) == ["NOTICE", "error: no upstream relays connected"]
        await host.configure(action="connect", url=RELAY_URLS[0])
        assert (await peers[0].next("REQ"))[1] == requests[1]
        assert await receive(b) == ["NOTICE", "upstream relays connected"]
        await sockets.close("buyer", None, b)
        assert await peers[0].next("CLOSE") == ["CLOSE", requests[1]]
        status = await host.get()
        assert status["internalClients"] == {}
        assert status["clients"] == status["subscriptions"] == 0
