from datetime import datetime
from datetime import timezone

from pds.registrysweepers.reindexer.constants import REINDEXER_FLAG_METADATA_KEY
from pds.registrysweepers.reindexer.main import generate_updates


_TS = datetime(2024, 1, 1, tzinfo=timezone.utc)


def _doc(id: str, fields: dict) -> dict:
    return {"_id": id, "_source": fields}


def test_doc_with_all_known_fields_yields_update():
    docs = [_doc("a", {"title": "foo", "size": 1})]
    updates = list(generate_updates(_TS, ["title", "size"], docs))
    assert len(updates) == 1
    assert updates[0].id == "a"
    assert updates[0].content[REINDEXER_FLAG_METADATA_KEY] == _TS.isoformat()


def test_doc_with_unmapped_field_is_skipped():
    """Docs containing fields absent from the index mapping are intentionally skipped.

    They are not flagged for reindexing because the mapping hasn't propagated yet (or
    the field is unknown). This means they remain in the pending set and are re-evaluated
    on the next run, once the mapping is in place.
    """
    docs = [_doc("b", {"title": "bar", "unknown_field": "x"})]
    updates = list(generate_updates(_TS, ["title"], docs))
    assert updates == []


def test_mixed_docs_only_known_fields_yield_updates():
    docs = [
        _doc("c", {"title": "ok"}),
        _doc("d", {"title": "bad", "mystery": True}),
        _doc("e", {"title": "also ok"}),
    ]
    updates = list(generate_updates(_TS, ["title"], docs))
    assert [u.id for u in updates] == ["c", "e"]
