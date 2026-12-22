"""Embedding provider abstraction, local backends, and vector utilities."""

from shardmind.embeddings.base import (
    EmbeddingError,
    EmbeddingProvider,
    EmbeddingUnavailableError,
    default_min_semantic_score,
    default_model_prefixes,
    dot_product,
    normalize_vector,
    normalize_vector_batch,
    pack_vector,
    unpack_vector,
)
from shardmind.embeddings.factory import create_embedding_provider
from shardmind.embeddings.fastembed_provider import (
    DEFAULT_FASTEMBED_MODEL,
    DEFAULT_IDLE_UNLOAD_SECONDS,
    FastEmbedEmbeddingProvider,
)
from shardmind.embeddings.hash_provider import HashEmbeddingProvider
from shardmind.embeddings.openai_compat import OpenAICompatEmbeddingProvider

__all__ = [
    "DEFAULT_FASTEMBED_MODEL",
    "DEFAULT_IDLE_UNLOAD_SECONDS",
    "EmbeddingError",
    "EmbeddingProvider",
    "EmbeddingUnavailableError",
    "FastEmbedEmbeddingProvider",
    "HashEmbeddingProvider",
    "OpenAICompatEmbeddingProvider",
    "create_embedding_provider",
    "default_min_semantic_score",
    "default_model_prefixes",
    "dot_product",
    "normalize_vector",
    "normalize_vector_batch",
    "pack_vector",
    "unpack_vector",
]
