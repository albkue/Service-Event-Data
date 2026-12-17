from __future__ import annotations

from typing import Any

from fastapi import Request
from pymongo import AsyncMongoClient
from pymongo.asynchronous.database import AsyncDatabase


class DatabaseManager:
    def __init__(self, mongo_uri: str, database_name: str) -> None:
        self._mongo_uri = mongo_uri
        self._database_name = database_name
        self.client: AsyncMongoClient[dict[str, Any]] | None = None
        self.db: AsyncDatabase[dict[str, Any]] | None = None

    async def connect(self) -> None:
        self.client = AsyncMongoClient(
            self._mongo_uri,
            serverSelectionTimeoutMS=5000,
            tz_aware=True,
        )
        self.db = self.client[self._database_name]

    async def close(self) -> None:
        if self.client is not None:
            await self.client.close()
            self.client = None
            self.db = None

    async def ping(self) -> dict[str, Any]:
        if self.client is None:
            raise RuntimeError("MongoDB client is not initialized")
        result = await self.client.admin.command("hello")
        return {
            "ok": bool(result.get("ok")),
            "replica_set": result.get("setName"),
            "is_primary": bool(result.get("isWritablePrimary")),
        }


def get_db(request: Request) -> Any:
    db = getattr(request.app.state, "db", None)
    if db is None:
        raise RuntimeError("Database connection is not available")
    return db
