"""ShardMind MCP-first local research memory system."""

from importlib.metadata import PackageNotFoundError, version

__all__ = ["__version__"]

try:
    __version__ = version("shardmind")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"
