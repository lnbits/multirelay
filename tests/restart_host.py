"""Start the packaged LNbits test host in a fresh interpreter on each boot."""

import asyncio
import multiprocessing
from contextlib import asynccontextmanager

import httpx
import pytest

from relay_host import RelayHost, packaged_host


def run_host(folder, targets, install, port, pipe):
    async def serve():
        with pytest.MonkeyPatch.context() as patch:
            async with packaged_host(
                folder, patch, targets, install=install, port=port
            ) as host:
                from lnbits.core.services.scheduler import scheduler
                from lnbits.core.wasm_ext.api.outbound_websockets import (
                    outbound_websockets,
                )
                from lnbits.core.wasm_ext.wasm.scheduler import (
                    ensure_wasm_extension_schedules,
                )
                from lnbits.settings import settings

                patch.setattr(settings, "lnbits_scheduler_enabled", True)
                await ensure_wasm_extension_schedules("multirelay")
                task = asyncio.create_task(scheduler.run())
                try:
                    if not install:
                        # Wait for actual sockets in this new process. Persisted
                        # dashboard status alone cannot establish recovery.
                        async with asyncio.timeout(140):
                            while {
                                c.url
                                for c in outbound_websockets.connections.values()
                                if c.socket is not None
                            } != set(targets):
                                await asyncio.sleep(0.1)
                    pipe.send(
                        (
                            str(host.api.base_url),
                            host.websocket_url,
                            host.api.headers["Authorization"],
                        )
                    )
                    await asyncio.to_thread(pipe.recv)
                finally:
                    await scheduler.stop()
                    await task

    with pipe:
        asyncio.run(serve())


@asynccontextmanager
async def host_process(folder, targets, *, install, port=0):
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(target=run_host, args=(folder, targets, install, port, child))
    process.start()
    child.close()
    try:
        # Two cron ticks may be needed after a restart if the persisted retry
        # deadline falls just after the first tick.
        assert await asyncio.to_thread(
            parent.poll, 155
        ), "LNbits host startup timed out"
        origin, websocket_url, authorization = parent.recv()
        async with httpx.AsyncClient(
            base_url=origin, headers={"Authorization": authorization}
        ) as api:
            yield RelayHost(api, websocket_url)
    finally:
        if process.is_alive():
            try:
                parent.send("stop")
            except OSError:
                pass
        parent.close()
        await asyncio.to_thread(process.join, 10)
        if process.is_alive():
            process.kill()
            await asyncio.to_thread(process.join)
        assert process.exitcode == 0, f"LNbits test host exited with {process.exitcode}"
        process.close()
