"""MCP server entry points."""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
from collections.abc import Callable
from typing import Any

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from pydantic import ConfigDict

from shardmind.bootstrap import build_runtime
from shardmind.mcp.registry import iter_tool_specs
from shardmind.mcp.tools import KnowledgeTools

LOGGER = logging.getLogger(__name__)

SERVER_INSTRUCTIONS = (
    "ShardMind is a local-first research memory and citation graph backed by canonical "
    "Markdown files and a derived SQLite index. It stores typed notes (note-...) and "
    "paper cards (paper-...) and external Markdown (external-...). For external files pass "
    "the revision from shardmind_get_object as expected_revision for mutations. "
    "Use shardmind_search or shardmind_list_objects to discover "
    "IDs and check for duplicates, shardmind_get_object to read one item, "
    "shardmind_get_context to assemble token-budgeted multi-document context in one call, "
    "and shardmind_get_links to inspect citations, backlinks, and unresolved links. "
    "Connect notes and cite papers using Markdown [[wikilinks]] with returned file stems "
    "(not titles), and use shardmind_sync_index for routine refreshes after manual disk edits."
)


def _apply_strict_arg_model_config(server: FastMCP, tool_name: str) -> None:
    tool_manager = getattr(server, "_tool_manager", None)
    if tool_manager is None:
        raise RuntimeError("FastMCP internals changed: missing _tool_manager.")
    get_tool = getattr(tool_manager, "get_tool", None)
    if get_tool is None:
        raise RuntimeError("FastMCP internals changed: missing ToolManager.get_tool().")
    registered = get_tool(tool_name)
    if registered is None:
        raise RuntimeError(f"FastMCP registration failed for tool '{tool_name}'.")
    fn_metadata = getattr(registered, "fn_metadata", None)
    arg_model = getattr(fn_metadata, "arg_model", None)
    if arg_model is None:
        raise RuntimeError("FastMCP internals changed: missing fn_metadata.arg_model.")
    if not hasattr(arg_model, "model_rebuild") or not hasattr(arg_model, "model_json_schema"):
        raise RuntimeError("FastMCP internals changed: arg_model is not a Pydantic model.")
    arg_model.model_config = ConfigDict(
        extra="forbid",
        arbitrary_types_allowed=True,
    )
    arg_model.model_rebuild(force=True)
    registered.parameters = arg_model.model_json_schema(by_alias=True)


def register_tools(
    server: FastMCP, tools: KnowledgeTools, *, wrap: Callable[..., Any] | None = None
) -> FastMCP:
    """Register the current MCP tool surface onto a FastMCP server."""
    for spec in iter_tool_specs(KnowledgeTools):
        method = getattr(tools, spec.method_name)
        if wrap:
            method = wrap(method)
        annotations = ToolAnnotations(
            readOnlyHint=spec.read_only,
            destructiveHint=spec.destructive,
            idempotentHint=spec.idempotent,
            openWorldHint=spec.open_world,
        )
        server.tool(name=spec.exported_name, annotations=annotations)(method)
        _apply_strict_arg_model_config(server, spec.exported_name)
    return server


def create_server(tools: KnowledgeTools) -> FastMCP:
    """Create and configure the ShardMind FastMCP server."""
    return register_tools(
        FastMCP("ShardMind", instructions=SERVER_INSTRUCTIONS),
        tools,
    )


def sync_vault(tools: KnowledgeTools, reason: str) -> None:
    try:
        summary = tools.vault.sync_index()
        if any(
            summary.get(key)
            for key in ("added", "updated", "removed", "embedded_chunks", "embedding_errors")
        ):
            LOGGER.info(
                f"{reason} sync: added=%s updated=%s removed=%s "
                "embedded_docs=%s embedded_chunks=%s embedding_errors=%s",
                summary.get("added"),
                summary.get("updated"),
                summary.get("removed"),
                summary.get("embedded_documents"),
                summary.get("embedded_chunks"),
                summary.get("embedding_errors"),
            )
    except Exception:
        LOGGER.exception(f"{reason} index sync failed; continuing with existing index.")


def run_server(tools: KnowledgeTools) -> int:
    try:
        server = create_server(tools)
        sync_vault(tools, "Startup")
        server.run()
        return 0
    finally:
        tools.index.close()


def add_server_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--transport", choices=("stdio", "streamable-http", "stdio-bridge"), default="stdio"
    )
    parser.add_argument(
        "--port", type=int, default=38457, help="Loopback HTTP port (default %(default)s)"
    )
    parser.add_argument(
        "--sync-interval", type=int, default=60, help="Seconds between HTTP syncs (0 disables)"
    )


def serve(args: argparse.Namespace, parser: argparse.ArgumentParser) -> int:
    if args.transport == "stdio":
        return run_server(build_runtime().tools)
    if not 1 <= args.port <= 65535 or args.sync_interval < 0:
        parser.error("Expected port 1–65535 and a non-negative sync interval.")
    token = os.getenv("SHARDMIND_HTTP_TOKEN")
    if token is not None and (
        not token or not token.isascii() or not token.isprintable() or " " in token
    ):
        parser.error("SHARDMIND_HTTP_TOKEN must contain visible ASCII without spaces.")
    from shardmind.mcp.http import bridge, serve_http

    try:
        if args.transport == "stdio-bridge":
            asyncio.run(bridge(args.port, token))
        else:
            # Uvicorn replays termination after ASGI shutdown. Unwind our runtime
            # and join the vault worker before exiting a background service.
            previous = signal.signal(signal.SIGTERM, signal.default_int_handler)
            try:
                asyncio.run(serve_http(args.port, args.sync_interval, token))
            finally:
                signal.signal(signal.SIGTERM, previous)
    except KeyboardInterrupt:
        pass
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="shardmind-mcp")
    add_server_options(parser)
    return serve(parser.parse_args(argv), parser)
