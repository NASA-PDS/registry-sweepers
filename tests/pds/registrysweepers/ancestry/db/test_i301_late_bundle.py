"""
DB-backed tests for NASA-PDS/registry-sweepers#301: a collection gets every bundle that references it in
ancestor_refs, whichever of the two was loaded last and whichever carries the current ancestry stamp.

Each run reconciles the bundle refs of every collection (stamped or not) against all bundles in the registry. A
collection missing any of them is reprocessed, together with its non-aggregate products (#271 AC5).
"""
import logging

from pds.registrysweepers.ancestry import main as ancestry_main
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION_METADATA_KEY

from tests.support.builders import build_bundle
from tests.support.builders import build_collection
from tests.support.builders import build_product
from tests.support.builders import CollectionRefsBuilder
from tests.support.bulk_spy import install_bulk_spy

NS = "urn:nasa:pds:i301"
GENERATION_LOGGER = "pds.registrysweepers.ancestry.generation"


def _lid(lidvid: str) -> str:
    return lidvid.split("::")[0]


def _with_lids(*lidvids: str) -> set:
    return set(lidvids) | {_lid(lv) for lv in lidvids}


def _sources(registry_db) -> dict:
    registry_db.refresh()
    return {doc["_id"]: doc["_source"] for doc in registry_db.dump("registry")}


def _refs(source: dict) -> set:
    return set(source.get(ANCESTRY_REFS_METADATA_KEY, []))


def _run(registry_db):
    ancestry_main.run(client=registry_db.client)
    return _sources(registry_db)


def _load_collection_with_products(registry_db, collection: str, products: list) -> None:
    registry_db.load([build_collection(collection), *(build_product(p) for p in products)], index="registry")
    registry_db.load([CollectionRefsBuilder(collection).with_products(products).to_seed()])


def test_i301_bundle_loaded_after_stamped_collection_is_linked(registry_db):
    """AC1 + #271 AC5: a bundle loaded after its collection (and products) were processed is linked to both."""
    collection = f"{NS}:late:c::1.0"
    products = [f"{NS}:late:c:p{n}::1.0" for n in range(2)]
    bundle = f"{NS}:late:b::1.0"

    _load_collection_with_products(registry_db, collection, products)
    first = _run(registry_db)
    assert first[collection][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION
    assert _refs(first[collection]) == set()

    registry_db.load([build_bundle(bundle, _lid(collection))], index="registry")
    second = _run(registry_db)

    assert _refs(second[collection]) == _with_lids(bundle)
    for product in products:
        assert _refs(second[product]) == _with_lids(collection, bundle)


def test_i301_reharvested_bundle_now_listing_stamped_collection_links_it(registry_db):
    """AC2: a bundle re-harvested (same LIDVID, stamp wiped) so that it now lists an already-stamped collection."""
    bundle = f"{NS}:reharvest:b::1.0"
    c_listed = f"{NS}:reharvest:c1::1.0"
    c_added = f"{NS}:reharvest:c2::1.0"
    product = f"{NS}:reharvest:c2:p1::1.0"

    registry_db.load([build_bundle(bundle, _lid(c_listed)), build_collection(c_listed)], index="registry")
    _load_collection_with_products(registry_db, c_added, [product])
    first = _run(registry_db)
    assert _refs(first[c_added]) == set()

    # Harvest overwrites the bundle document: new member list, no ancestry stamp.
    reharvested = build_bundle(bundle, _lid(c_listed))
    reharvested["_source"]["ref_lid_collection"].append(_lid(c_added))
    registry_db.load([reharvested], index="registry")
    second = _run(registry_db)

    assert _refs(second[c_listed]) == _with_lids(bundle)
    assert _refs(second[c_added]) == _with_lids(bundle)
    assert _refs(second[product]) == _with_lids(c_added, bundle)
    assert second[bundle][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION


def test_i301_reharvested_bundle_with_unchanged_members_writes_nothing(registry_db, monkeypatch):
    """AC2 (no-op case): a bundle re-harvested with the same member list needs only its own stamp restored."""
    bundle = f"{NS}:same:b::1.0"
    collection = f"{NS}:same:c::1.0"
    product = f"{NS}:same:c:p1::1.0"

    registry_db.load([build_bundle(bundle, _lid(collection))], index="registry")
    _load_collection_with_products(registry_db, collection, [product])
    first = _run(registry_db)

    registry_db.load([build_bundle(bundle, _lid(collection))], index="registry")  # stamp wiped by Harvest
    spy = install_bulk_spy(registry_db.client, monkeypatch)
    second = _run(registry_db)

    assert second == first
    written = {doc_id for ids in spy.update_ids for doc_id in ids}
    assert written == {bundle}, "only the re-harvested bundle should need its stamp restored"


def test_i301_lid_reference_links_every_collection_version(registry_db):
    """AC3: a bundle referencing a collection by LID is linked to every version present, stamped or not."""
    c_v1, c_v2, c_v3 = (f"{NS}:versions:c::{v}" for v in ("1.0", "2.0", "3.0"))
    bundle = f"{NS}:versions:b::1.0"

    registry_db.load([build_collection(c_v1), build_collection(c_v2)], index="registry")
    _run(registry_db)  # v1 and v2 are now stamped

    registry_db.load([build_collection(c_v3), build_bundle(bundle, _lid(c_v1))], index="registry")
    sources = _run(registry_db)

    for collection in (c_v1, c_v2, c_v3):
        assert _refs(sources[collection]) == _with_lids(bundle), collection


def test_i301_collection_loaded_after_bundle_is_linked(registry_db):
    """AC4: a collection loaded after its bundle is linked (#284 behaviour unchanged)."""
    bundle = f"{NS}:early:b::1.0"
    collection = f"{NS}:early:c::1.0"
    product = f"{NS}:early:c:p1::1.0"

    registry_db.load([build_bundle(bundle, _lid(collection))], index="registry")
    _run(registry_db)

    _load_collection_with_products(registry_db, collection, [product])
    sources = _run(registry_db)

    assert _refs(sources[collection]) == _with_lids(bundle)
    assert _refs(sources[product]) == _with_lids(collection, bundle)


def test_i301_reference_to_missing_collection_is_logged_and_not_written(registry_db, monkeypatch, caplog):
    """AC5: a bundle referencing a collection not in the registry → skipped with a log message, nothing written."""
    bundle = f"{NS}:missing:b::1.0"
    missing_lid = f"{NS}:missing:absent"
    missing_lidvid = f"{NS}:missing:absent_pinned::1.0"

    doc = build_bundle(bundle, missing_lid)
    doc["_source"]["ref_lid_collection"].append(missing_lidvid)
    registry_db.load([doc], index="registry")
    spy = install_bulk_spy(registry_db.client, monkeypatch)
    # run() calls configure_logging(), which clears the root handlers (including caplog's)
    monkeypatch.setattr(ancestry_main, "configure_logging", lambda **kwargs: None)

    with caplog.at_level(logging.WARNING, logger=GENERATION_LOGGER):
        sources = _run(registry_db)

    messages = [r.getMessage() for r in caplog.records if r.name == GENERATION_LOGGER]
    assert any(missing_lid in m and bundle in m for m in messages), messages
    assert any(missing_lidvid in m and bundle in m for m in messages), messages

    written = {doc_id for ids in spy.update_ids for doc_id in ids}
    assert written == {bundle}
    assert set(sources) == {bundle}
    assert registry_db.dump("deferred-updates") == []


def test_i301_second_run_writes_nothing(registry_db, monkeypatch):
    """AC6: once the bundle link has been written, a second run writes nothing for that collection and bundle."""
    collection = f"{NS}:idem:c::1.0"
    product = f"{NS}:idem:c:p1::1.0"
    bundle = f"{NS}:idem:b::1.0"

    _load_collection_with_products(registry_db, collection, [product])
    _run(registry_db)
    registry_db.load([build_bundle(bundle, _lid(collection))], index="registry")
    linked = _run(registry_db)
    assert _refs(linked[collection]) == _with_lids(bundle)

    spy = install_bulk_spy(registry_db.client, monkeypatch)
    again = _run(registry_db)

    assert again == linked
    spy.assert_no_writes()


def test_i301_thirty_stamped_collections_linked_by_late_lid_bundle(registry_db):
    """AC7 local stand-in: 30 stamped collections, then a bundle referencing them all by LID → all 30 linked."""
    collections = [f"{NS}:lroc:c{n:02d}::1.0" for n in range(30)]
    products = {c: f"{_lid(c)}:p1::1.0" for c in collections}
    bundle = f"{NS}:lroc:b::1.0"

    registry_db.load([*(build_collection(c) for c in collections), *(build_product(p) for p in products.values())],
                     index="registry")
    registry_db.load([CollectionRefsBuilder(c).with_product(products[c]).to_seed() for c in collections])
    first = _run(registry_db)
    assert all(_refs(first[c]) == set() for c in collections)

    bundle_doc = build_bundle(bundle, _lid(collections[0]))
    bundle_doc["_source"]["ref_lid_collection"] = [_lid(c) for c in collections]
    registry_db.load([bundle_doc], index="registry")
    second = _run(registry_db)

    unlinked = [c for c in collections if _refs(second[c]) != _with_lids(bundle)]
    assert unlinked == []
    unlinked_products = [p for c, p in products.items() if _refs(second[p]) != _with_lids(c, bundle)]
    assert unlinked_products == []
