"""Exercise the real HTTP app without needing a network listener."""

import asyncio
import json
import os
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import httpx
from mcp.shared.exceptions import McpError
from mcp.shared.memory import create_connected_server_and_client_session

from shardmind.bootstrap import build_runtime
from shardmind.mcp.http import bridge_server, serve_http
from shardmind.mcp.main import create_server, main


class HttpTests(unittest.IsolatedAsyncioTestCase):
    def test_default_port_and_override(self) -> None:
        with (
            patch("shardmind.mcp.http.serve_http") as serve,
            patch.dict(os.environ, SHARDMIND_HTTP_TOKEN="test"),
        ):
            main(["--transport", "streamable-http"])
            serve.assert_awaited_once_with(38457, 60, "test")
            main(["--transport", "streamable-http", "--port", "19001"])
            serve.assert_awaited_with(19001, 60, "test")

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

    async def test_busy_port_does_not_open_vault(self):
        with (
            patch("socket.create_server", side_effect=OSError("address in use")),
            patch("shardmind.mcp.http.build_runtime") as build,
        ):
            with self.assertRaisesRegex(SystemExit, "127.0.0.1:38457.*address in use"):
                await serve_http(38457, 0, None)
            build.assert_not_called()

    async def test_cancelled_build_closes_runtime_on_its_worker(self):
        started = asyncio.Event()
        finish = threading.Event()
        loop = asyncio.get_running_loop()
        threads = []
        runtime = Mock()
        runtime.close.side_effect = lambda: threads.append(threading.get_ident())

        def build():
            threads.append(threading.get_ident())
            loop.call_soon_threadsafe(started.set)
            finish.wait(timeout=3)
            return runtime

        with (
            patch("socket.create_server") as bind,
            patch("shardmind.mcp.http.build_runtime", build),
            patch("shardmind.mcp.http.sync_vault") as sync,
        ):
            task = asyncio.create_task(serve_http(38457, 0, None))
            await asyncio.wait_for(started.wait(), 2)
            task.cancel()
            finish.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
            sync.assert_not_called()
            bind.return_value.__exit__.assert_called_once()
        runtime.close.assert_called_once_with()
        self.assertEqual(threads, [threads[0], threads[0]])
        self.assertNotEqual(threads[0], threading.get_ident())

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
            discovery = threading.Event()
            startup_blocked = []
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
                    if not startup_blocked:
                        startup_blocked.append(discovery.wait(timeout=3))
                    result = sync()
                    if result["added"]:
                        loop.call_soon_threadsafe(synced.set)
                    return result

                runtime.vault.sync_index = track_sync
                return runtime

            async def exercise(server, *, sockets):
                self.assertEqual(sockets, [bind.return_value])
                self.assertEqual(server.config.host, "127.0.0.1")
                app = server.config.app
                async with (
                    app.router.lifespan_context(app),
                    httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app),
                        base_url="http://127.0.0.1:38457",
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
                    discovery.set()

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
                    await self.check_bridge(app)

            rt = build_runtime()
            try:
                schemas = [
                    t.model_dump(mode="json", by_alias=True, exclude_none=True)
                    for t in await create_server(rt.tools).list_tools()
                ]
            finally:
                rt.close()
            with (
                patch("socket.create_server") as bind,
                patch("shardmind.mcp.http.build_runtime", build),
                patch("uvicorn.Server.serve", exercise),
            ):
                await serve_http(38457, 1, "test")
            self.assertEqual(threads, set(closed))
            self.assertEqual(len(closed), 1)
            self.assertNotIn(loop_thread, threads)
            self.assertEqual(startup_blocked, [True])

    async def check_bridge(self, app):
        transport = httpx.ASGITransport(app=app)
        offline = True
        writes = []

        async def drop_response(request):
            if offline:
                raise httpx.ConnectError("service unavailable")
            response = await transport.handle_async_request(request)
            body = json.loads(request.content)
            if body["method"] == "tools/call" and body["params"]["name"] == "shardmind_create_note":
                writes.append(body)
                await response.aclose()
                raise httpx.ReadError("connection lost after write")
            return response

        async with (
            httpx.AsyncClient(
                transport=httpx.MockTransport(drop_response),
                headers={"Authorization": "Bearer test"},
            ) as http,
            create_connected_server_and_client_session(bridge_server(http, 38457)) as session,
        ):
            with self.assertRaisesRegex(McpError, "Cannot reach ShardMind"):
                await session.list_tools()
            offline = False
            self.assertEqual(len((await session.list_tools()).tools), 15)
            result = await session.call_tool("shardmind_create_note", {"content": "Once"})
            self.assertTrue(result.isError)
            self.assertIn("before retrying", result.content[0].text)
            self.assertEqual(len(writes), 1)
            objects = await session.call_tool("shardmind_list_objects", {})
            self.assertEqual(len(objects.structuredContent["result"]["objects"]), 5)
