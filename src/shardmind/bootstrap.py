"""Runtime assembly helpers."""

from __future__ import annotations

from dataclasses import dataclass

from shardmind.config import Settings
from shardmind.embeddings import create_embedding_provider
from shardmind.index.service import IndexService
from shardmind.mcp.tools import KnowledgeTools
from shardmind.schemas import SchemaStore
from shardmind.vault.service import VaultService


@dataclass(slots=True)
class Runtime:
    settings: Settings
    schema_store: SchemaStore
    vault: VaultService
    index: IndexService
    tools: KnowledgeTools

    def close(self) -> None:
        self.index.close()


def build_runtime() -> Runtime:
    settings = Settings.load()
    schema_store = SchemaStore(settings.shared_path)
    embedding_provider = create_embedding_provider(settings)
    index = IndexService(
        settings.sqlite_path,
        vault_path=settings.vault_path,
        embedding_provider=embedding_provider,
        min_semantic_score=settings.min_semantic_score,
    )
    try:
        vault = VaultService(
            settings.vault_path,
            schema_store,
            index=index,
            default_note_destination=settings.default_note_destination,
        )
        if index.needs_rebuild:
            records, _ = vault.list_indexable_objects_with_stats()
            index.rebuild(records, embed=False)
    except BaseException:
        index.close()
        raise
    tools = KnowledgeTools(vault=vault, index=index)
    return Runtime(
        settings=settings,
        schema_store=schema_store,
        vault=vault,
        index=index,
        tools=tools,
    )
