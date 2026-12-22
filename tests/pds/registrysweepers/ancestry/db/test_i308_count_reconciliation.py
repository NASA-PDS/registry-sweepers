"""
DB-backed tests for NASA-PDS/registry-sweepers#308: count-based reconciliation of collection membership, run as the
separate, non-default "ancestry-reconcile" sweeper (decided 2026-12-17 so routine ancestry runs stay cheap).

For each collection, the number of products its refs list (sum of registry-refs batch_size) is compared with the number
of non-aggregate products carrying its LIDVID in ancestor_refs. Only incomplete collections (refs > registry) are read
and repaired; registry > refs is reported only. Reporting is log-only.
"""
import logging

import pytest
from pds.registrysweepers import driver
from pds.registrysweepers.ancestry import main as ancestry_main
from pds.registrysweepers.ancestry import reconcile
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION_METADATA_KEY

from tests.support.builders import build_bundle
from tests.support.builders import build_collection
from tests.support.builders import build_product
from tests.support.builders import CollectionRefsBuilder
from tests.support.bulk_spy import install_bulk_spy

NS = "urn:nasa:pds:i308"
ANCESTRY_LOGGER = "pds.registrysweepers.ancestry"


def _lid(lidvid: str) -> str:
    return lidvid.split("::")[0]


def _with_lids(*lidvids: str) -> set:
    return set(lidvids) | {_lid(lv) for lv in lidvids}


def _sources(registry_db) -> dict:
    registry_db.refresh()
    return {doc["_id"]: doc["_source"] for doc in registry_db.dump("registry")}


def _refs(source: dict) -> set:
    return set(source.get(ANCESTRY_REFS_METADATA_KEY, []))


def _linked(source: dict, collection: str) -> dict:
    """A copy of a processed product's _source with the given collection added to its ancestor refs."""
    updated = dict(source)
    updated[ANCESTRY_REFS_METADATA_KEY] = sorted(_refs(source) | _with_lids(collection))
    return updated


def _sweep(registry_db):
    ancestry_main.run(client=registry_db.client)
    return _sources(registry_db)


def _reconcile(registry_db):
    reconcile.run(client=registry_db.client)
    return _sources(registry_db)


@pytest.fixture
def reads(monkeypatch):
    """Record the collections whose refs the reconcile sweeper reads (i.e. whose member products it inspects)."""
    calls = []
    real = reconcile.query_for_collection_nonaggregate_refs

    def spy(client, collection_lidvid):
        calls.append(str(collection_lidvid))
        return real(client, collection_lidvid)

    monkeypatch.setattr(reconcile, "query_for_collection_nonaggregate_refs", spy)
    return calls


@pytest.fixture
def log_messages(monkeypatch, caplog):
    """Capture ancestry log messages (run() calls configure_logging(), which would clear caplog's handler)."""
    monkeypatch.setattr(reconcile, "configure_logging", lambda **kwargs: None)
    monkeypatch.setattr(ancestry_main, "configure_logging", lambda **kwargs: None)
    caplog.set_level(logging.INFO, logger=ANCESTRY_LOGGER)
    return lambda: [r.getMessage() for r in caplog.records if r.name.startswith(ANCESTRY_LOGGER)]


def _hierarchy(registry_db, prefix: str, product_count: int):
    """Bundle → collection → products, processed by one ancestry run. Returns (bundle, collection, products)."""
    bundle = f"{NS}:{prefix}:b::1.0"
    collection = f"{NS}:{prefix}:c::1.0"
    products = [f"{NS}:{prefix}:c:p{n:03d}::1.0" for n in range(product_count)]
    registry_db.load([build_bundle(bundle, _lid(collection)), build_collection(collection),
                      *(build_product(p) for p in products)], index="registry")
    registry_db.load([CollectionRefsBuilder(collection).with_products(products).to_seed()])
    _sweep(registry_db)
    return bundle, collection, products


def _strip_collection(registry_db, products, collection: str, keep_stamp: bool = True):
    """Simulate products which carry the current stamp but lack a link to the given collection."""
    sources = _sources(registry_db)
    docs = []
    for product in products:
        src = dict(sources[product])
        src[ANCESTRY_REFS_METADATA_KEY] = sorted(_refs(src) - _with_lids(collection))
        if not keep_stamp:
            src.pop(SWEEPERS_ANCESTRY_VERSION_METADATA_KEY, None)
        docs.append({"_id": product, "_source": src})
    registry_db.load(docs, index="registry")


def test_i308_matching_counts_read_and_write_nothing(registry_db, monkeypatch, reads):
    """AC1: a collection whose refs count equals its registry count → no product is read, nothing written."""
    _, collection, _ = _hierarchy(registry_db, "match", 3)
    before = _sources(registry_db)
    spy = install_bulk_spy(registry_db.client, monkeypatch)

    after = _reconcile(registry_db)

    assert reads == []
    assert spy.calls == []
    assert after == before


def test_i308_one_missing_of_one_hundred_is_the_only_write(registry_db, monkeypatch, reads):
    """AC2: refs list 100 products, 99 carry the collection → only the missing one is written; counts match after."""
    bundle, collection, products = _hierarchy(registry_db, "hundred", 100)
    missing = products[42]
    _strip_collection(registry_db, [missing], collection)
    before = _sources(registry_db)
    assert collection not in _refs(before[missing])
    spy = install_bulk_spy(registry_db.client, monkeypatch)

    after = _reconcile(registry_db)

    assert reads == [collection]
    assert spy.update_ids == [[missing]]
    assert _refs(after[missing]) == _with_lids(collection, bundle)
    assert {p: after[p] for p in products if p != missing} == {p: before[p] for p in products if p != missing}

    reads.clear()
    _reconcile(registry_db)
    assert reads == [], "counts should match after the repair"


def test_i308_shared_product_overwritten_by_new_collection_version(registry_db):
    """AC3 (#270 shape): P::v1 shared by C::v1 (stamped) and C::v2, overwritten when C::v2 was loaded → C::v1 appended."""
    lid = f"{NS}:i270:c"
    c_v1, c_v2 = f"{lid}::1.0", f"{lid}::2.0"
    product = f"{NS}:i270:p1::1.0"
    registry_db.load([build_collection(c_v1), build_product(product)], index="registry")
    registry_db.load([CollectionRefsBuilder(c_v1).with_product(product).to_seed()])
    _sweep(registry_db)
    registry_db.load([build_collection(c_v2), build_product(product)], index="registry")  # overwrites P::v1
    registry_db.load([CollectionRefsBuilder(c_v2).with_product(product).to_seed()])
    swept = _sweep(registry_db)
    assert _refs(swept[product]) == _with_lids(c_v2), "precondition: the ancestry run alone loses C::v1 (#270)"

    after = _reconcile(registry_db)

    assert _refs(after[product]) == _with_lids(c_v1, c_v2)


def test_i308_missing_product_is_skipped_and_reported(registry_db, monkeypatch, log_messages):
    """AC4: the missing product of an incomplete collection is not in the registry → skipped, not stamped, reported."""
    _, collection, products = _hierarchy(registry_db, "absent", 2)
    absent = f"{NS}:absent:c:p_not_loaded::1.0"
    registry_db.load([CollectionRefsBuilder(collection).with_batch_id(2).with_product(absent).to_seed()])
    spy = install_bulk_spy(registry_db.client, monkeypatch)

    after = _reconcile(registry_db)

    assert absent not in after
    assert spy.calls == []
    assert registry_db.dump("deferred-updates") == []
    assert any("not in the registry" in m and collection in m for m in log_messages()), log_messages()


def test_i308_report_lists_comparison_and_per_collection_difference(registry_db, log_messages):
    """AC5 (log-only report): compared collections, number incomplete, and each incomplete collection's difference."""
    _hierarchy(registry_db, "complete", 2)
    _, incomplete, products = _hierarchy(registry_db, "incomplete", 3)
    _strip_collection(registry_db, products[:2], incomplete)

    _reconcile(registry_db)

    messages = log_messages()
    assert any("compared 2 collections" in m and "1 complete" in m and "1 incomplete" in m for m in messages), messages
    assert any(incomplete in m and "3 refs entries" in m and "1 linked products" in m and "difference 2" in m
               for m in messages), messages


def test_i308_registry_count_above_refs_count_is_reported_not_modified(registry_db, monkeypatch, log_messages):
    """AC6: a collection whose registry count exceeds its refs count → reported, no product modified."""
    _, collection, _ = _hierarchy(registry_db, "excess", 2)
    extra = build_product(f"{NS}:excess:c:p_unlisted::1.0")
    extra["_source"][ANCESTRY_REFS_METADATA_KEY] = sorted(_with_lids(collection))
    extra["_source"][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] = SWEEPERS_ANCESTRY_VERSION
    registry_db.load([extra], index="registry")
    before = _sources(registry_db)
    spy = install_bulk_spy(registry_db.client, monkeypatch)

    after = _reconcile(registry_db)

    assert after == before
    assert spy.calls == []
    assert any("more linked products than refs entries" in m and collection in m for m in log_messages()), log_messages()


def test_i308_only_lidvid_values_are_counted(registry_db, reads, log_messages):
    """AC7: ancestor_refs holds bare LIDs and LIDVIDs → only LIDVIDs (collections) are compared."""
    _, collection, _ = _hierarchy(registry_db, "lids", 2)

    _reconcile(registry_db)

    assert reads == []
    messages = log_messages()
    assert any("compared 1 collections" in m for m in messages), messages
    assert not any(f"{_lid(collection)} " in m for m in messages)


def test_i308_is_a_separate_non_default_sweeper():
    """AC8 (as decided): reconciliation runs as its own sweeper, selectable with --only, not in the default set."""
    assert driver.SWEEPER_REGISTRY["ancestry-reconcile"] is reconcile.run
    assert "ancestry-reconcile" not in driver.DEFAULT_SWEEPERS


def test_i308_second_run_after_repair_writes_nothing(registry_db, monkeypatch):
    """AC9: once the repair has written its links, a second run writes nothing."""
    _, collection, products = _hierarchy(registry_db, "idem", 3)
    _strip_collection(registry_db, products[:1], collection)
    repaired = _reconcile(registry_db)

    spy = install_bulk_spy(registry_db.client, monkeypatch)
    again = _reconcile(registry_db)

    assert again == repaired
    assert spy.calls == []


def test_i308_duplicate_refs_entries_are_reported_and_write_nothing(registry_db, monkeypatch, reads, log_messages):
    """V1: duplicate refs entries inflate the refs count; the collection is read, nothing is written, and it is reported."""
    _, collection, products = _hierarchy(registry_db, "dupes", 2)
    registry_db.load([CollectionRefsBuilder(collection).with_batch_id(2).with_product(products[0]).to_seed()])
    before = _sources(registry_db)
    spy = install_bulk_spy(registry_db.client, monkeypatch)

    after = _reconcile(registry_db)

    assert reads == [collection]
    assert spy.calls == []
    assert after == before
    assert any("duplicate refs entries" in m and collection in m for m in log_messages()), log_messages()


def test_i308_refs_without_batch_size_are_checked_by_reading(registry_db, reads, log_messages):
    """Refs docs lacking batch_size can't be counted cheaply → the collection is checked by reading its refs, with a warning."""
    bundle, collection, products = _hierarchy(registry_db, "nosize", 2)
    _strip_collection(registry_db, products[:1], collection)
    doc = CollectionRefsBuilder(collection).with_products(products).build()
    del doc["_source"]["batch_size"]
    registry_db.load([doc], index="registry-refs")

    after = _reconcile(registry_db)

    assert reads == [collection]
    assert _refs(after[products[0]]) == _with_lids(collection, bundle)
    assert any("batch_size" in m and collection in m for m in log_messages()), log_messages()
