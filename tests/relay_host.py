"""Run the release ZIP on LNbits with test-owned upstream WebSocket addresses."""

import asyncio
import json
import socket
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4
from zipfile import ZipFile

import httpx
import nostr_sdk as sdk
import uvicorn
from fastapi import FastAPI
from websockets.asyncio.client import connect

ROOT = Path(__file__).resolve().parents[1]
BASE = "/api/v1/ext/multirelay"
RELAY_URLS = ("wss://first.example/", "wss://second.example/")


@dataclass
class RelayHost:
    api: httpx.AsyncClient
    websocket_url: str

    async def get(self):
        resp = await self.api.get(BASE + "/status")
        resp.raise_for_status()
        return resp.json()

    async def configure(self, **data):
        resp = await self.api.post(BASE + "/settings", json=data)
        resp.raise_for_status()
        result = resp.json()
        assert result.get("ok") is not False, result
        return result


def signed(*, tags=()):
    return json.loads(
        sdk.EventBuilder(sdk.Kind(1), "hello")
        .tags([sdk.Tag.parse(tag) for tag in tags])
        .sign_with_keys(sdk.Keys.generate())
        .as_json()
    )


async def frame(ws):
    return json.loads(await asyncio.wait_for(ws.recv(), 6))


async def sign_in_new_account(api):
    from lnbits.core.crud.users import create_account
    from lnbits.core.models.users import Account

    account = Account(id=uuid4().hex, username=f"relay_{uuid4().hex[:12]}")
    password = uuid4().hex
    account.hash_password(password)
    await create_account(account)
    response = await api.post(
        "/api/v1/auth", json={"username": account.username, "password": password}
    )
    response.raise_for_status()
    api.headers["Authorization"] = "Bearer " + response.json()["access_token"]
    return account.id


@asynccontextmanager
async def packaged_host(tmp_path, monkeypatch, targets, *, install=True, port=0):
    # Core opens its primary database at import time.
    monkeypatch.setenv("LNBITS_DATA_FOLDER", str(tmp_path))
    monkeypatch.setenv("LNBITS_DATABASE_URL", "")
    monkeypatch.setenv("LNBITS_BACKEND_WALLET_CLASS", "FakeWallet")
    from lnbits.core.crud.extensions import (
        create_installed_extension,
        create_user_extension,
    )
    from lnbits.core.db import db
    from lnbits.core.helpers import migrate_databases
    from lnbits.core.models.extensions import InstallableExtension, UserExtension
    from lnbits.core.views.auth_api import auth_router
    from lnbits.core.views.extension_api import extension_router
    from lnbits.core.views.websocket_api import extension_websocket_router
    from lnbits.core.wasm_ext.api import outbound_websockets as outbound
    from lnbits.core.wasm_ext.api.permissions import validate_wasm_extension_permissions
    from lnbits.core.wasm_ext.routes.register import (
        register_wasm_extension,
        unregister_wasm_extension,
    )
    from lnbits.core.wasm_ext.storage.crud import migrate_wasm_extension_database
    from lnbits.core.wasm_ext.wasm.loader import load_wasm_extension
    from lnbits.db import Database
    from lnbits.settings import AuthMethods, settings

    # Core CRUD modules share a Database object created on first import. Give
    # every host fresh SQLite storage, including later tests in the same process.
    monkeypatch.setattr(settings, "lnbits_data_folder", str(tmp_path))
    database = Database("database")
    monkeypatch.setattr(db, "engine", database.engine)
    monkeypatch.setattr(db, "lock", database.lock)
    monkeypatch.setattr(settings, "lnbits_admin_extensions", ["multirelay"])
    monkeypatch.setattr(
        settings, "auth_allowed_methods", [AuthMethods.username_and_password.value]
    )
    monkeypatch.setattr(settings, "lnbits_allowed_users", [])
    monkeypatch.setattr(settings, "lnbits_extensions_deactivate_all", False)
    extensions = tmp_path / "extensions"
    monkeypatch.setattr(settings, "lnbits_wasm_extensions_path", str(extensions))
    await migrate_databases()
    if install:
        with ZipFile(ROOT / "dist/multirelay.zip") as archive:
            assert all(
                p.startswith("multirelay/") and not p.endswith(".py")
                for p in archive.namelist()
            )
            archive.extractall(extensions)
        ext = load_wasm_extension("multirelay")
        installed = InstallableExtension(
            id=ext.id,
            name=ext.name,
            version=ext.version,
            active=True,
            permissions=ext.config.permissions,
        )
        validate_wasm_extension_permissions(
            installed, installed.permissions, ext.config
        )
        await create_installed_extension(installed)
        await migrate_wasm_extension_database(installed)
    app = FastAPI()
    app.include_router(auth_router)
    app.include_router(extension_router)
    app.include_router(extension_websocket_router)
    ext = await register_wasm_extension(app, "multirelay")

    async with AsyncExitStack() as stack:
        stack.push_async_callback(database.engine.dispose)
        stack.callback(unregister_wasm_extension, app, ext.id)

        # Only the public-network dialer is replaced. LNbits owns both socket
        # lifecycles, dispatches all callbacks, and validates every host import.
        @asynccontextmanager
        async def dial(url, **_):
            if url not in targets:
                raise OSError("Test relay unavailable")
            async with connect(targets[url], proxy=None) as conn:
                yield conn

        monkeypatch.setattr(outbound, "safe_websocket", dial)
        stack.push_async_callback(outbound.outbound_websockets.stop, ext.id)
        listener = socket.socket()
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(("127.0.0.1", port))
        port = listener.getsockname()[1]
        api_server = uvicorn.Server(
            uvicorn.Config(
                app, lifespan="off", log_level="error", ws="websockets-sansio"
            )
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
        base_ws = f"ws://127.0.0.1:{port}{BASE}"
        assert (await api.get(BASE + "/status")).status_code in (401, 403)
        admin_id = await sign_in_new_account(api)
        monkeypatch.setattr(settings, "lnbits_admin_users", [admin_id])
        await create_user_extension(
            UserExtension(user=admin_id, extension=ext.id, active=True)
        )

        yield RelayHost(api, base_ws)
