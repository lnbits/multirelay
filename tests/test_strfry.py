"""Verify NIP-01 history and publication against two independent strfry databases."""

import asyncio
import json
import subprocess
from collections import Counter
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
from websockets.asyncio.client import connect

from relay_host import RELAY_URLS, ROOT, frame, packaged_host, signed
from restart_host import host_process


@pytest.fixture(scope="module")
def compose():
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
        yield compose
    finally:
        try:
            subprocess.run([*compose, "logs", "--no-color"], check=False)
        finally:
            subprocess.run([*compose, "down", "--volumes"], check=True)


def relay_address(compose, service):
    binding = subprocess.check_output(
        [*compose, "port", service, "7777"], text=True
    ).strip()
    assert binding.startswith("127.0.0.1:"), binding
    return f"ws://{binding}"


@pytest.fixture
def targets(compose):
    addresses = [relay_address(compose, service) for service in ("relay-a", "relay-b")]
    assert addresses[0] != addresses[1]
    return dict(zip(RELAY_URLS, addresses, strict=True))


@pytest.fixture
async def host(tmp_path, monkeypatch, targets):
    async with packaged_host(tmp_path, monkeypatch, targets) as running:
        yield running


async def add_relays(host, *urls):
    for url in urls:
        await host.configure(action="add", url=url)
        await host.configure(action="connect", url=url)


@asynccontextmanager
async def private_client(host):
    status = await host.get()
    async with connect(host.websocket_url + "/" + status["token"], proxy=None) as ws:
        yield ws


@pytest.fixture
async def client(host):
    await add_relays(host, *RELAY_URLS)
    async with private_client(host) as ws:
        yield ws


async def publish(ws, event, *, accepted=True):
    await ws.send(json.dumps(["EVENT", event]))
    reply = await frame(ws)
    assert reply[:3] == ["OK", event["id"], accepted], reply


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
async def test_combines_history_and_emits_one_eose(client, targets):
    first, second, shared = signed(), signed(), signed()
    for url, unique in zip(targets.values(), (first, second), strict=True):
        async with connect(url, proxy=None) as upstream:
            await publish(upstream, unique)
            await publish(upstream, shared)

    expected = [first["id"], second["id"], shared["id"]]
    for url, unique in zip(targets.values(), (first, second), strict=True):
        async with connect(url, proxy=None) as upstream:
            stored = await history(upstream, "seeded", expected)
            assert {e["id"] for e in stored} == {unique["id"], shared["id"]}
    events = await history(client, "feed", expected)
    assert Counter(e["id"] for e in events) == Counter(expected)
    # A second query on the same socket also checks that no duplicate feed
    # events or EOSE were queued behind the first EOSE.
    await barrier(client)


@pytest.mark.anyio
async def test_publication_is_stored_on_both_relays(client, targets):
    event = signed()
    await publish(client, event)

    await asyncio.gather(*(wait_stored(url, event) for url in targets.values()))


async def stored(url, event):
    async with connect(url, proxy=None) as upstream:
        return await history(upstream, "stored", [event["id"]])


async def wait_stored(url, event):
    # The first upstream can acknowledge before the second commits.
    async with asyncio.timeout(12):
        events = await stored(url, event)
        while not events:
            await asyncio.sleep(0.1)
            events = await stored(url, event)
        assert events == [event], (url, events)


async def barrier(ws):
    # A new empty query must get its own EOSE without any stray frames from
    # earlier subscriptions or publications.
    assert await history(ws, "barrier", [signed()["id"]]) == []


@pytest.mark.anyio
async def test_live_subscription_recovers_after_relay_outage(
    client, host, targets, compose
):
    from lnbits.core.wasm_ext.wasm.invoke import invoke_wasm_extension_export

    a, b = RELAY_URLS
    seen, missed, live = signed(), signed(), signed()
    assert await history(client, "feed", [e["id"] for e in (seen, missed, live)]) == []
    await asyncio.to_thread(
        subprocess.run, [*compose, "stop", "-t", "1", "relay-b"], check=True
    )
    try:
        async with asyncio.timeout(10):
            while any(
                r["url"] == b and r["connected"] for r in (await host.get())["relays"]
            ):
                await asyncio.sleep(0.1)
        async with connect(targets[a], proxy=None) as upstream:
            await publish(upstream, seen)
        assert await frame(client) == ["EVENT", "feed", seen]
    finally:
        await asyncio.to_thread(
            subprocess.run, [*compose, "up", "-d", "--wait", "relay-b"], check=True
        )
    targets[b] = relay_address(compose, "relay-b")
    async with connect(targets[b], proxy=None) as upstream:
        await publish(upstream, seen)
        await publish(upstream, missed)
        # Drive the normal maintenance export through the host until the relay's
        # retry deadline. The downstream client never sends a second REQ.
        async with asyncio.timeout(10):
            while not any(
                r["url"] == b and r["connected"] for r in (await host.get())["relays"]
            ):
                await invoke_wasm_extension_export(
                    "multirelay",
                    "maintain",
                    {},
                    owner_id="extension:multirelay",
                    context="schedule",
                )
                await asyncio.sleep(0.1)
        assert await frame(client) == ["EVENT", "feed", missed]
        await publish(upstream, live)
        assert await frame(client) == ["EVENT", "feed", live]
    await barrier(client)


@pytest.mark.anyio
async def test_upstream_list_changes_during_subscription(host, targets):
    a, b = RELAY_URLS
    backfill, publication = signed(), signed()
    async with connect(targets[b], proxy=None) as upstream:
        await publish(upstream, backfill)
    await add_relays(host, a)
    async with private_client(host) as client:
        assert await history(client, "feed", [backfill["id"]]) == []
        await add_relays(host, b)
        assert await frame(client) == ["EVENT", "feed", backfill]
        await host.configure(action="remove", url=a)
        await publish(client, publication)
        await wait_stored(targets[b], publication)
        assert await stored(targets[a], publication) == []
        await barrier(client)


@pytest.mark.anyio
async def test_clients_can_replace_and_close_the_same_subscription_id(
    client, host, targets
):
    old, stale, replacement, closed = (signed() for _ in range(4))
    before, during, after = (signed() for _ in range(3))
    async with private_client(host) as other, connect(
        targets[RELAY_URLS[0]], proxy=None
    ) as upstream:
        assert await history(client, "feed", [old["id"], stale["id"]]) == []
        assert (
            await history(other, "feed", [e["id"] for e in (before, during, after)])
            == []
        )
        await publish(upstream, old)
        await publish(upstream, before)
        assert await frame(client) == ["EVENT", "feed", old]
        assert await frame(other) == ["EVENT", "feed", before]

        assert await history(client, "feed", [replacement["id"], closed["id"]]) == []
        await publish(upstream, stale)
        await publish(upstream, replacement)
        await publish(upstream, during)
        assert await frame(client) == ["EVENT", "feed", replacement]
        assert await frame(other) == ["EVENT", "feed", during]

        await client.send(json.dumps(["CLOSE", "feed"]))
        await barrier(client)
        await publish(upstream, closed)
        await publish(upstream, after)
        assert await frame(other) == ["EVENT", "feed", after]
        await barrier(client)
        await barrier(other)


@pytest.mark.anyio
async def test_disagreeing_then_unanimously_rejecting_relays(client, host, targets):
    # A permits one tag and B permits two. Both events carry valid signatures.
    a, b = targets.values()
    tags = [["t", "one"], ["t", "two"]]
    mixed, rejected = signed(tags=tags), signed(tags=[*tags, ["t", "three"]])
    for event, accepted in ((mixed, True), (rejected, False)):
        before = {r["url"]: r["received"] for r in (await host.get())["relays"]}
        await publish(client, event, accepted=accepted)
        # Both OK callbacks must have arrived before looking for duplicates.
        async with asyncio.timeout(8):
            while any(
                r["received"] <= before[r["url"]] for r in (await host.get())["relays"]
            ):
                await asyncio.sleep(0.05)
        await barrier(client)
    await wait_stored(b, mixed)
    assert await stored(a, mixed) == []
    for url in (a, b):
        assert await stored(url, rejected) == []


@pytest.mark.anyio
async def test_host_restart_restores_relays_and_private_access(tmp_path, targets):
    before, from_a, from_b = signed(), signed(), signed()
    async with host_process(tmp_path, targets, install=True) as original:
        await add_relays(original, *RELAY_URLS)
        token = (await original.configure(action="rotate"))["token"]
        private_url = original.websocket_url + "/" + token
        port = original.api.base_url.port
        async with connect(private_url, proxy=None) as ws:
            await publish(ws, before)
            assert await history(ws, "feed", [before["id"]]) == [before]

    # The first interpreter has exited. Seed distinct records while LNbits is down.
    for url, event in zip(targets.values(), (from_a, from_b), strict=True):
        async with connect(url, proxy=None) as upstream:
            await publish(upstream, event)

    async with host_process(tmp_path, targets, install=False, port=port) as restarted:
        # The first client request on the new process uses the previously issued
        # private URL token. No administrator configures or connects relays.
        async with connect(private_url, proxy=None) as ws:
            ids = [e["id"] for e in (before, from_a, from_b)]
            events = await history(ws, "feed", ids)
            assert Counter(e["id"] for e in events) == Counter(ids)
        state = await restarted.get()
        assert state["token"] == token and state["private"] and not state["public"]
        assert {r["url"] for r in state["relays"] if r["connected"]} == set(targets)
