"""Verify NIP-01 history and publication against two independent strfry databases."""

import asyncio
import json
import subprocess
from collections import Counter
from uuid import uuid4

import pytest
from websockets.asyncio.client import connect

from relay_host import RELAY_URLS, ROOT, frame, packaged_host, signed


@pytest.fixture(scope="module")
def relay_addresses():
    compose = [
        "docker",
        "compose",
        "-f",
        str(ROOT / "tests/strfry/compose.yaml"),
        "-p",
        f"multirelay-test-{uuid4().hex}",
    ]
    try:
        subprocess.run(
            [*compose, "up", "-d", "--wait", "--wait-timeout", "60"], check=True
        )
        addresses = []
        for service in ("relay-a", "relay-b"):
            binding = subprocess.check_output(
                [*compose, "port", service, "7777"], text=True
            ).strip()
            assert binding.startswith("127.0.0.1:"), binding
            addresses.append(f"ws://{binding}")
        assert addresses[0] != addresses[1]
        yield addresses
    finally:
        try:
            subprocess.run([*compose, "logs", "--no-color"], check=False)
        finally:
            subprocess.run([*compose, "down", "--volumes"], check=True)


@pytest.fixture
async def client(tmp_path, monkeypatch, relay_addresses):
    targets = dict(zip(RELAY_URLS, relay_addresses, strict=True))
    async with packaged_host(tmp_path, monkeypatch, targets) as host:
        for url in targets:
            await host.configure(action="add", url=url)
            await host.configure(action="connect", url=url)
        status = await host.get()
        assert {r["url"] for r in status["relays"] if r["connected"]} == set(targets)
        async with connect(
            host.websocket_url + "/" + status["token"], proxy=None
        ) as ws:
            yield ws


async def publish(ws, event):
    await ws.send(json.dumps(["EVENT", event]))
    reply = await frame(ws)
    assert reply[:3] == ["OK", event["id"], True], reply


async def history(ws, subscription, ids):
    await ws.send(json.dumps(["REQ", subscription, {"ids": ids}]))
    events = []
    async with asyncio.timeout(10):
        msg = await frame(ws)
        while msg != ["EOSE", subscription]:
            assert msg[:2] == ["EVENT", subscription], msg
            events.append(msg[2])
            msg = await frame(ws)
    return events


@pytest.mark.anyio
async def test_combines_history_and_emits_one_eose(client, relay_addresses):
    first, second, shared = signed(), signed(), signed()
    for url, unique in zip(relay_addresses, (first, second), strict=True):
        async with connect(url, proxy=None) as upstream:
            await publish(upstream, unique)
            await publish(upstream, shared)

    expected = [first["id"], second["id"], shared["id"]]
    for url, unique in zip(relay_addresses, (first, second), strict=True):
        async with connect(url, proxy=None) as upstream:
            stored = await history(upstream, "seeded", expected)
            assert {e["id"] for e in stored} == {unique["id"], shared["id"]}
    events = await history(client, "feed", expected)
    assert Counter(e["id"] for e in events) == Counter(expected)
    # A second query on the same socket also checks that no duplicate feed
    # events or EOSE were queued behind the first EOSE.
    assert await history(client, "barrier", [signed()["id"]]) == []


@pytest.mark.anyio
async def test_publication_is_stored_on_both_relays(client, relay_addresses):
    event = signed()
    await publish(client, event)

    async def verify_history(url):
        # Multirelay can acknowledge before the second relay commits. A fresh
        # historical query distinguishes a stored event from a live delivery.
        async with asyncio.timeout(12):
            events = []
            while not events:
                async with connect(url, proxy=None) as upstream:
                    events = await history(upstream, "stored", [event["id"]])
                if not events:
                    await asyncio.sleep(0.1)
            assert events == [event], (url, events)

    await asyncio.gather(*(verify_history(url) for url in relay_addresses))
