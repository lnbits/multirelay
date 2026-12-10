"""Exercise the release manifest and routing against controllable WebSocket peers."""

import asyncio
import json
import re
from contextlib import AsyncExitStack
from zipfile import ZipFile

import nostr_sdk as sdk
import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed, InvalidStatus

from relay_host import BASE, RELAY_URLS, ROOT, frame, packaged_host, signed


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
        assert all(
            r["auth"] == "admin" for r in manifest["api_routes"] + manifest["ui_routes"]
        )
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
        for name in ("app.js", "app.css"):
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
        response = await api.post(
            BASE + "/test", json={"message": "integration round trip"}
        )
        response.raise_for_status()
        for p in peers:
            # One close for the revoked private client may precede the probe.
            first = await asyncio.wait_for(p.frames.get(), 5)
            if first[0] == "CLOSE":
                first = await p.next("REQ")
            assert first[0] == "REQ"
            _, probe_event = await p.next("EVENT")
            assert (
                probe_event["kind"] == 4
                and "integration round trip" not in probe_event["content"]
            )
            assert sdk.Event.from_json(json.dumps(probe_event)).verify()
            await p.send("EVENT", first[1], probe_event)
            await p.send("OK", probe_event["id"], True, "")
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
