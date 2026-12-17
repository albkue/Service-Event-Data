from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pymongo.errors import DuplicateKeyError

from services.api.main import create_app


@dataclass
class _DeleteResult:
    deleted_count: int


class _FakeCursor:
    def __init__(self, docs: list[dict[str, Any]]) -> None:
        self._docs = docs

    def sort(self, key: str, direction: int) -> _FakeCursor:
        self._docs.sort(key=lambda d: d.get(key), reverse=(direction < 0))
        return self

    def skip(self, offset: int) -> _FakeCursor:
        self._docs = self._docs[offset:]
        return self

    def limit(self, count: int) -> _FakeCursor:
        self._docs = self._docs[:count]
        return self

    async def to_list(self, length: int | None = None) -> list[dict[str, Any]]:
        docs = self._docs if length is None else self._docs[:length]
        return [deepcopy(d) for d in docs]


class FakeAsyncCollection:
    """Minimal async MongoDB collection fake supporting CRUD, unique keys, and $set/$push."""

    def __init__(self, unique_fields: tuple[str, ...] = ()) -> None:
        self._docs: list[dict[str, Any]] = []
        self._unique_fields = unique_fields

    @staticmethod
    def _matches(doc: dict[str, Any], query: dict[str, Any]) -> bool:
        for key, value in query.items():
            doc_val = doc.get(key)
            if isinstance(doc_val, list) and not isinstance(value, list):
                if value not in doc_val:
                    return False
            elif doc_val != value:
                return False
        return True

    async def insert_one(self, doc: dict[str, Any]) -> None:
        for field in self._unique_fields:
            if field in doc and doc[field] is not None:
                if any(existing.get(field) == doc[field] for existing in self._docs):
                    raise DuplicateKeyError(f"Duplicate value for unique field '{field}'")
        self._docs.append(deepcopy(doc))

    async def find_one(self, query: dict[str, Any]) -> dict[str, Any] | None:
        for doc in self._docs:
            if self._matches(doc, query):
                return deepcopy(doc)
        return None

    async def count_documents(self, query: dict[str, Any]) -> int:
        return sum(1 for doc in self._docs if self._matches(doc, query))

    def find(self, query: dict[str, Any]) -> _FakeCursor:
        matched = [deepcopy(doc) for doc in self._docs if self._matches(doc, query)]
        return _FakeCursor(matched)

    async def update_one(self, query: dict[str, Any], update: dict[str, Any]) -> None:
        for doc in self._docs:
            if self._matches(doc, query):
                for key, value in update.get("$set", {}).items():
                    doc[key] = deepcopy(value)
                for key, value in update.get("$push", {}).items():
                    doc.setdefault(key, []).append(deepcopy(value))
                return

    async def delete_one(self, query: dict[str, Any]) -> _DeleteResult:
        for idx, doc in enumerate(self._docs):
            if self._matches(doc, query):
                self._docs.pop(idx)
                return _DeleteResult(deleted_count=1)
        return _DeleteResult(deleted_count=0)


class FakeAsyncDatabase:
    def __init__(self) -> None:
        self._collections: dict[str, FakeAsyncCollection] = {
            "service_requests": FakeAsyncCollection(unique_fields=("request_id",)),
            "drivers": FakeAsyncCollection(unique_fields=("driver_id",)),
            "parts": FakeAsyncCollection(unique_fields=("part_id", "sku")),
            "classes": FakeAsyncCollection(unique_fields=("class_id",)),
            "search_events": FakeAsyncCollection(unique_fields=("event_id",)),
        }

    def __getitem__(self, name: str) -> FakeAsyncCollection:
        return self._collections[name]


@pytest.fixture
def fake_db() -> FakeAsyncDatabase:
    return FakeAsyncDatabase()


@pytest.fixture
def client(fake_db: FakeAsyncDatabase) -> TestClient:
    app = create_app(db_override=fake_db)
    with TestClient(app) as test_client:
        yield test_client
