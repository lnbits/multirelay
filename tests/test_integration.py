"""Exercise the release ZIP, LNbits routes, Wasmtime, SQLite and two WebSocket peers."""

import asyncio
import json
import re
import socket
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from zipfile import ZipFile

import httpx
import nostr_sdk as sdk
import pytest
import uvicorn
from fastapi import FastAPI
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed, InvalidStatus

ROOT = Path(__file__).resolve().parents[1]
BASE = "/api/v1/ext/multirelay"
WS = "/api/v1/ws/ext/multirelay"


@pytest.fixture
def anyio_backend():
    return "asyncio"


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


def signed():
    return json.loads(
        sdk.EventBuilder(sdk.Kind(1), "hello")
        .sign_with_keys(sdk.Keys.generate())
        .as_json()
    )


async def frame(ws):
    return json.loads(await asyncio.wait_for(ws.recv(), 6))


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
    # Core opens its primary database at import time.
    monkeypatch.setenv("LNBITS_DATA_FOLDER", str(tmp_path))
    monkeypatch.setenv("LNBITS_DATABASE_URL", "")
    monkeypatch.setenv("LNBITS_BACKEND_WALLET_CLASS", "FakeWallet")
    from lnbits.core.crud.extensions import create_installed_extension
    from lnbits.core.helpers import migrate_databases
    from lnbits.core.models.extensions import InstallableExtension
    from lnbits.core.views.websocket_api import websocket_router
    from lnbits.core.wasm_ext.api import outbound_websockets as outbound
    from lnbits.core.wasm_ext.api.permissions import validate_wasm_extension_permissions
    from lnbits.core.wasm_ext.routes.register import (
        register_wasm_extension,
        unregister_wasm_extension,
    )
    from lnbits.core.wasm_ext.storage.crud import migrate_wasm_extension_database
    from lnbits.core.wasm_ext.wasm.invoke import invoke_wasm_extension_export
    from lnbits.core.wasm_ext.wasm.loader import load_wasm_extension
    from lnbits.decorators import check_admin
    from lnbits.settings import settings

    monkeypatch.setattr(settings, "lnbits_admin_extensions", ["multirelay"])
    monkeypatch.setattr(settings, "lnbits_extensions_deactivate_all", False)
    extensions = tmp_path / "extensions"
    monkeypatch.setattr(settings, "lnbits_wasm_extensions_path", str(extensions))
    with ZipFile(ROOT / "dist/multirelay.zip") as archive:
        assert all(
            p.startswith("multirelay/") and not p.endswith(".py")
            for p in archive.namelist()
        )
        archive.extractall(extensions)
    await migrate_databases()
    ext = load_wasm_extension("multirelay")
    installed = InstallableExtension(
        id=ext.id,
        name=ext.name,
        version=ext.version,
        active=True,
        permissions=ext.config.permissions,
    )
    validate_wasm_extension_permissions(installed, installed.permissions, ext.config)
    await create_installed_extension(installed)
    await migrate_wasm_extension_database(installed)
    app = FastAPI()
    app.include_router(websocket_router)
    await register_wasm_extension(app, ext.id)

    async with AsyncExitStack() as stack:
        stack.callback(unregister_wasm_extension, app, ext.id)
        peers = [Relay(), Relay()]
        urls = ["wss://first.example/", "wss://second.example/"]
        local = {}
        for url, peer in zip(urls, peers, strict=True):
            server = await stack.enter_async_context(serve(peer.accept, "127.0.0.1", 0))
            local[url] = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"

        # Only the public-network dialer is replaced. LNbits owns both socket
        # lifecycles, dispatches all callbacks, and validates every host import.
        @asynccontextmanager
        async def dial(url, **_):
            if url not in local:
                raise OSError("Test relay unavailable")
            async with connect(local[url], proxy=None) as conn:
                yield conn

        monkeypatch.setattr(outbound, "safe_websocket", dial)
        stack.push_async_callback(outbound.outbound_websockets.stop, ext.id)
        listener = socket.socket()
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        api_server = uvicorn.Server(
            uvicorn.Config(app, lifespan="off", log_level="error", ws="websockets-sansio")
        )
        serving = asyncio.create_task(api_server.serve(sockets=[listener]))

        async def stop():
            api_server.should_exit = True
            await asyncio.wait_for(serving, 8)
            listener.close()

        stack.push_async_callback(stop)
        async with asyncio.timeout(5):
            while not api_server.started:
                await asyncio.sleep(0.01)
        api = await stack.enter_async_context(
            httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}")
        )
        base_ws = f"ws://127.0.0.1:{port}{WS}"
        assert (await api.get(BASE + "/status")).status_code in (401, 403)
        app.dependency_overrides[check_admin] = lambda: True

        async def get():
            resp = await api.get(BASE + "/status")
            resp.raise_for_status()
            return resp.json()

        async def configure(**data):
            resp = await api.post(BASE + "/settings", json=data)
            resp.raise_for_status()
            return resp.json()

        for name in ("app.js", "app.css"):
            asset = await api.get("/ext-assets/multirelay/" + name)
            assert asset.status_code == 200 and len(asset.content) > 100
        # The opaque iframe can only load assets mounted by the extension host.
        html = (extensions / "multirelay/ui/index.html").read_text()
        for asset_path in re.findall(r'(?:src|href)="([^"]+)"', html):
            assert (await api.get(asset_path)).status_code == 200
        status = await get()
        assert status["private"] and not status["public"] and status["token"]
        for path in [base_ws, base_ws + "/invalid"]:
            with pytest.raises(InvalidStatus):
                async with connect(path, proxy=None):
                    pytest.fail("Unauthorized client admitted")
        for url in urls:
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
                ext.id, "maintain", {}, owner_id="extension:multirelay", context="schedule"
            )
        assert await frame(b) == ["EOSE", "feed"]
        relays = {r["url"]: r for r in (await get())["relays"]}
        assert relays[offline]["failures"] == 1 and not relays[offline]["connected"]
        assert all(relays[url]["connected"] for url in urls)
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
            ext.id, "maintain", {}, owner_id="extension:multirelay", context="schedule"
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
        assert all(relays[url]["connected"] for url in urls)
        await configure(action="remove", url=offline)
