"""
DB-backed regression tests for write_updated_docs final-chunk flushing (NASA-PDS/registry-sweepers#294).

Regression: the final flush was guarded by a count computed at the top of each loop iteration, before the current
update was buffered. A run with exactly one non-skipped update therefore never wrote it, and the "remaining products"
log message under-reported the final chunk by one.

client.bulk is wrapped in a spy (not mocked), so every test also checks that the writes reached the index.
"""
import json
import logging
from typing import List

import pytest
from pds.registrysweepers.utils.db import write_updated_docs
from pds.registrysweepers.utils.db.update import Update

from tests.support.builders import build_product

DB_LOGGER = "pds.registrysweepers.utils.db"


@pytest.fixture
def bulk_calls(registry_db, monkeypatch) -> List[List[str]]:
    """Record the document ids sent in each client.bulk call, then delegate to the real client."""
    calls: List[List[str]] = []
    real_bulk = registry_db.client.bulk

    def spy(*args, **kwargs):
        body = kwargs.get("body", args[0] if args else "")
        statements = [json.loads(line) for line in body.splitlines() if line.strip()]
        calls.append([s["update"]["_id"] for s in statements if "update" in s])
        return real_bulk(*args, **kwargs)

    monkeypatch.setattr(registry_db.client, "bulk", spy)
    return calls


def _seed(registry_db, bulk_calls, ids):
    registry_db.load([build_product(i) for i in ids], index="registry")
    registry_db.refresh()
    bulk_calls.clear()  # seeding goes through client.bulk too; record only the calls under test


def _write(registry_db, updates, **kwargs):
    write_updated_docs(registry_db.client, updates, index_name=registry_db.index_names["registry"], **kwargs)
    registry_db.refresh()


def _titles(registry_db):
    return {doc["_id"]: doc["_source"]["title"] for doc in registry_db.dump("registry")}


def _update(lidvid: str, skip_write: bool = False) -> Update:
    return Update(id=lidvid, content={"title": f"updated {lidvid}"}, skip_write=skip_write)


def _lidvid(n: int) -> str:
    return f"urn:nasa:pds:i294:collection:p{n}::1.0"


def test_i294_single_update_is_written(registry_db, bulk_calls):
    """AC1: exactly one non-skipped update → bulk called once, containing it."""
    target = _lidvid(1)
    _seed(registry_db, bulk_calls, [target])

    _write(registry_db, [_update(target)])

    assert bulk_calls == [[target]]
    assert _titles(registry_db)[target] == f"updated {target}"


@pytest.mark.parametrize("skipped_count", [1, 5])
@pytest.mark.parametrize("position", ["first", "middle", "last"])
def test_i294_single_update_among_skipped_is_written(registry_db, bulk_calls, skipped_count, position):
    """AC2: one non-skipped update plus any number of skipped → bulk called once, with only the non-skipped one."""
    target = _lidvid(0)
    skipped = [_lidvid(n) for n in range(1, skipped_count + 1)]
    _seed(registry_db, bulk_calls, [target, *skipped])

    skipped_updates = [_update(lidvid, skip_write=True) for lidvid in skipped]
    insert_at = {"first": 0, "middle": len(skipped_updates) // 2, "last": len(skipped_updates)}[position]
    updates = skipped_updates[:insert_at] + [_update(target)] + skipped_updates[insert_at:]

    _write(registry_db, updates)

    assert bulk_calls == [[target]]
    titles = _titles(registry_db)
    assert titles[target] == f"updated {target}"
    assert all(titles[lidvid] == "Test Product" for lidvid in skipped)


def test_i294_all_skipped_never_calls_bulk(registry_db, bulk_calls):
    """AC3: every update skipped → bulk not called."""
    ids = [_lidvid(n) for n in range(3)]
    _seed(registry_db, bulk_calls, ids)

    _write(registry_db, [_update(lidvid, skip_write=True) for lidvid in ids])

    assert bulk_calls == []
    assert all(title == "Test Product" for title in _titles(registry_db).values())


def test_i294_chunked_writes_every_update_once(registry_db, bulk_calls):
    """AC4: three updates, bulk_chunk_max_update_count=2 → two calls (2 then 1), every update written exactly once."""
    ids = [_lidvid(n) for n in range(3)]
    _seed(registry_db, bulk_calls, ids)

    _write(registry_db, [_update(lidvid) for lidvid in ids], bulk_chunk_max_update_count=2)

    assert bulk_calls == [ids[:2], ids[2:]]
    assert _titles(registry_db) == {lidvid: f"updated {lidvid}" for lidvid in ids}


@pytest.mark.parametrize("update_count, chunk_max, expected_final_chunk", [(1, None, 1), (3, None, 3), (3, 2, 1)])
def test_i294_remaining_log_reports_final_chunk_size(
    registry_db, bulk_calls, caplog, update_count, chunk_max, expected_final_chunk
):
    """AC5: the "remaining products" message reports the number of updates in the final chunk."""
    ids = [_lidvid(n) for n in range(update_count)]
    _seed(registry_db, bulk_calls, ids)

    with caplog.at_level(logging.DEBUG, logger=DB_LOGGER):
        _write(registry_db, [_update(lidvid) for lidvid in ids], bulk_chunk_max_update_count=chunk_max)

    remaining_messages = [r.getMessage() for r in caplog.records if "remaining products" in r.getMessage()]
    assert remaining_messages == [
        f"Writing documents updates for {expected_final_chunk} remaining products to db..."
    ]
    assert len(bulk_calls[-1]) == expected_final_chunk
