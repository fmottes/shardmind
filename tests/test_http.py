"""Exercise the real HTTP app without needing a network listener."""

import asyncio
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

from shardmind.bootstrap import build_runtime
from shardmind.mcp.http import serve_http
from shardmind.mcp.main import create_server, main


class HttpTests(unittest.IsolatedAsyncioTestCase):
    def test_invalid_options(self) -> None:
        for args in (["--port", "65536"], ["--sync-interval", "-1"], ["--host", "0.0.0.0"]):
            with self.assertRaises(SystemExit), patch("sys.stderr"):
                main(["--transport", "streamable-http", *args])
        with (
            patch.dict(os.environ, SHARDMIND_HTTP_TOKEN=""),
            self.assertRaises(SystemExit),
            patch("sys.stderr"),
        ):
            main(["--transport", "streamable-http"])

    async def test_shared_runtime(self) -> None:
        with (
            tempfile.TemporaryDirectory() as root,
            patch.dict(
                os.environ,
                {
                    "SHARDMIND_VAULT_PATH": str(Path(root) / "vault"),
                    "SHARDMIND_SQLITE_PATH": str(Path(root) / "test.db"),
                    "SHARDMIND_EMBEDDING_BACKEND": "none",
                },
            ),
        ):
            threads = set()
            loop_thread = threading.get_ident()
            closed = []
            synced = asyncio.Event()
            loop = asyncio.get_running_loop()

            def build():
                threads.add(threading.get_ident())
                runtime = build_runtime()
                runtime.index.connection.set_trace_callback(
                    lambda sql: threads.add(threading.get_ident())
                )
                close = runtime.index.close

                def tracked_close():
                    closed.append(threading.get_ident())
                    close()

                runtime.index.close = tracked_close
                sync = runtime.vault.sync_index

                def track_sync():
                    result = sync()
                    if result["added"]:
                        loop.call_soon_threadsafe(synced.set)
                    return result

                runtime.vault.sync_index = track_sync
                return runtime

            async def exercise(server):
                self.assertEqual(server.config.host, "127.0.0.1")
                app = server.config.app
                async with (
                    app.router.lifespan_context(app),
                    httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app),
                        base_url="http://127.0.0.1:8765",
                        headers={"accept": "application/json, text/event-stream"},
                    ) as client,
                ):

                    async def request(method="tools/list", params=None, **headers):
                        return await client.post(
                            "/mcp",
                            headers=headers,
                            json={
                                "jsonrpc": "2.0",
                                "id": 1,
                                "method": method,
                                "params": params or {},
                            },
                        )

                    self.assertEqual((await request()).status_code, 401)
                    self.assertEqual((await request(Authorization="Bearer bad")).status_code, 401)
                    client.headers["Authorization"] = "Bearer test"
                    self.assertEqual((await request(Origin="https://example.org")).status_code, 403)
                    self.assertEqual((await request(Host="example.org")).status_code, 421)
                    tools = (await request()).json()["result"]["tools"]
                    self.assertEqual(tools, schemas)

                    async def call(name, **args):
                        res = await request(
                            "tools/call", {"name": "shardmind_" + name, "arguments": args}
                        )
                        return res.json()["result"]["structuredContent"]["result"]

                    created = await asyncio.gather(
                        *(call("create_note", content=f"Note {i}") for i in range(3))
                    )
                    self.assertEqual(len({item["id"] for item in created}), 3)
                    (Path(root) / "vault/notes/manual.md").write_text("Plain text")
                    await asyncio.wait_for(synced.wait(), 3)
                    self.assertEqual(len((await call("list_objects"))["objects"]), 4)

            rt = build_runtime()
            try:
                schemas = [
                    t.model_dump(mode="json", by_alias=True, exclude_none=True)
                    for t in await create_server(rt.tools).list_tools()
                ]
            finally:
                rt.close()
            with (
                patch("shardmind.mcp.http.build_runtime", build),
                patch("uvicorn.Server.serve", exercise),
            ):
                await serve_http(8765, 1, "test")
            self.assertEqual(threads, set(closed))
            self.assertEqual(len(closed), 1)
            self.assertNotIn(loop_thread, threads)
