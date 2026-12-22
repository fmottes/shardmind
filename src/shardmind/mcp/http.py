"""Loopback Streamable HTTP and a stdio adapter for local clients."""

import asyncio
import hmac
import socket
from collections.abc import AsyncIterator, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, suppress
from functools import partial, wraps
from typing import Any

import httpx
import uvicorn
from mcp import ClientSession, types
from mcp.client.streamable_http import streamable_http_client
from mcp.server import Server
from mcp.server.fastmcp import FastMCP
from mcp.server.stdio import stdio_server
from mcp.server.transport_security import TransportSecuritySettings
from starlette.datastructures import Headers
from starlette.responses import Response
from starlette.types import ASGIApp, Receive, Scope, Send

from shardmind.bootstrap import build_runtime
from shardmind.mcp.main import SERVER_INSTRUCTIONS, register_tools, sync_vault
from shardmind.mcp.tools import KnowledgeTools

HOST = "127.0.0.1"


def http_app(
    tools: KnowledgeTools, worker: ThreadPoolExecutor, port: int, token: str | None
) -> ASGIApp:
    def dispatch(method: Callable[..., Any]) -> Callable[..., Any]:
        @wraps(method)
        async def call(**kwargs: Any) -> Any:
            return await asyncio.get_running_loop().run_in_executor(
                worker, partial(method, **kwargs)
            )

        return call

    authority = f"{HOST}:{port}"
    server = FastMCP(
        "ShardMind",
        instructions=SERVER_INSTRUCTIONS,
        host=HOST,
        port=port,
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=[authority],
            allowed_origins=[f"http://{authority}"],
        ),
    )
    app = register_tools(server, tools, wrap=dispatch).streamable_http_app()
    if token is not None:
        app.add_middleware(bearer_auth, token=token)
    return app


def bearer_auth(app: ASGIApp, token: str) -> ASGIApp:

    expected = f"Bearer {token}".encode("ascii")

    async def authorized(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            supplied = Headers(scope=scope).get("authorization", "").encode("latin-1")
            if not hmac.compare_digest(supplied, expected):
                await Response(status_code=401, headers={"WWW-Authenticate": "Bearer"})(
                    scope, receive, send
                )
                return
        await app(scope, receive, send)

    return authorized


async def serve_http(port: int, interval: int, token: str | None) -> None:
    loop = asyncio.get_running_loop()
    # Reserve the port before opening the vault, including startup migrations.
    try:
        listener = socket.create_server((HOST, port))
    except OSError as exc:
        raise SystemExit(f"Cannot listen on {HOST}:{port}: {exc}") from exc

    with listener, ThreadPoolExecutor(max_workers=1, thread_name_prefix="vault") as worker:
        building = worker.submit(build_runtime)

        def close_runtime() -> None:
            # Queued on the same worker, even if startup was cancelled mid-build.
            if not building.cancelled() and building.exception() is None:
                building.result().close()

        try:
            runtime = await asyncio.wrap_future(building)
            app = http_app(runtime.tools, worker, port, token)
            # Queue sync before any tool can run. Protocol negotiation and discovery
            # can proceed while the worker loads models or scans a large vault.
            startup = loop.run_in_executor(worker, sync_vault, runtime.tools, "Startup")

            async def sync_periodically() -> None:
                await startup
                while True:
                    await asyncio.sleep(interval)
                    await loop.run_in_executor(worker, sync_vault, runtime.tools, "Periodic")

            config = uvicorn.Config(
                app, host=HOST, port=port, proxy_headers=False, access_log=False
            )
            task = asyncio.create_task(sync_periodically()) if interval else None
            try:
                await uvicorn.Server(config).serve(sockets=[listener])
            finally:
                if task:
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
        finally:
            await loop.run_in_executor(worker, close_runtime)


def bridge_server(client: httpx.AsyncClient, port: int) -> Server:
    """Isolate connection failures to one request. Never replay a possible write."""
    server: Server = Server("ShardMind", instructions=SERVER_INSTRUCTIONS)
    url = f"http://{HOST}:{port}/mcp"

    @asynccontextmanager
    async def session() -> AsyncIterator[ClientSession]:
        try:
            async with (
                streamable_http_client(url, http_client=client) as (reader, writer, _),
                ClientSession(reader, writer) as upstream,
            ):
                async with asyncio.timeout(10):
                    await upstream.initialize()
                yield upstream
        except* (httpx.HTTPError, TimeoutError) as exc:
            raise RuntimeError(
                "Cannot reach ShardMind. Check the HTTP service, port and bearer token. "
                "Verify the current object before retrying a write."
            ) from exc

    @server.list_tools()
    async def list_tools() -> list[types.Tool]:
        async with session() as upstream:
            return (await upstream.list_tools()).tools

    @server.call_tool(validate_input=False)
    async def call_tool(name: str, arguments: dict[str, Any]) -> types.CallToolResult:
        async with session() as upstream:
            # Forward the typed result directly. ClientSession.call_tool would
            # issue another tools/list after a successful write on a fresh session.
            params = types.CallToolRequestParams(name=name, arguments=arguments)
            return await upstream.send_request(
                types.ClientRequest(types.CallToolRequest(params=params)), types.CallToolResult
            )

    return server


async def bridge(port: int, token: str | None) -> None:
    """Forward the tool surface without opening a second vault or embedding provider."""
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    async with httpx.AsyncClient(
        headers=headers, trust_env=False, timeout=httpx.Timeout(None, connect=10)
    ) as client:
        server = bridge_server(client, port)
        async with stdio_server() as (stdin, stdout):
            await server.run(stdin, stdout, server.create_initialization_options())
