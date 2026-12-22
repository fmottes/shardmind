"""Factory for constructing embedding providers from runtime Settings."""

from __future__ import annotations

from shardmind.config import Settings
from shardmind.embeddings.base import EmbeddingProvider
from shardmind.embeddings.fastembed_provider import (
    DEFAULT_FASTEMBED_MODEL,
    FastEmbedEmbeddingProvider,
)
from shardmind.embeddings.hash_provider import HashEmbeddingProvider
from shardmind.embeddings.openai_compat import OpenAICompatEmbeddingProvider


def create_embedding_provider(settings: Settings) -> EmbeddingProvider | None:
    """Instantiate the configured embedding backend, or return None when disabled."""
    backend = settings.embedding_backend.strip().lower()
    if backend in {"", "none", "disabled", "off", "stub"}:
        return None
    if backend == "hash":
        return HashEmbeddingProvider(
            dimensions=settings.embedding_dimensions or 128,
            model_id=settings.embedding_model or "hash-v1",
        )
    if backend == "fastembed":
        return FastEmbedEmbeddingProvider(
            model_name=settings.embedding_model or DEFAULT_FASTEMBED_MODEL,
            cache_dir=settings.embedding_cache_dir,
            idle_unload_seconds=settings.embedding_idle_seconds,
            timeout_seconds=settings.embedding_timeout_seconds,
            query_prefix=settings.embedding_query_prefix,
            document_prefix=settings.embedding_document_prefix,
            dimensions=settings.embedding_dimensions,
        )
    if backend in {"openai-compat", "openai_compat"}:
        if not settings.embedding_url.strip():
            raise ValueError(
                "SHARDMIND_EMBEDDING_URL is required when "
                "SHARDMIND_EMBEDDING_BACKEND=openai-compat."
            )
        if not settings.embedding_model.strip():
            raise ValueError(
                "SHARDMIND_EMBEDDING_MODEL is required when "
                "SHARDMIND_EMBEDDING_BACKEND=openai-compat."
            )
        return OpenAICompatEmbeddingProvider(
            base_url=settings.embedding_url,
            model=settings.embedding_model,
            api_key=settings.embedding_api_key,
            timeout_seconds=30.0
            if settings.embedding_timeout_seconds is None
            else settings.embedding_timeout_seconds,
            query_prefix=settings.embedding_query_prefix,
            document_prefix=settings.embedding_document_prefix,
            dimensions=settings.embedding_dimensions,
        )
    raise ValueError(
        f"Unsupported SHARDMIND_EMBEDDING_BACKEND '{settings.embedding_backend}'. "
        "Supported values: none, fastembed, openai-compat, hash."
    )
