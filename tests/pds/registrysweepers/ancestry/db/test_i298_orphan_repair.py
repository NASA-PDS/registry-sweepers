"""
DB-backed tests for NASA-PDS/registry-sweepers#298: the ancestry sweeper processes any non-aggregate product that is
listed in a collection's registry-refs, whenever it was loaded, overwritten or last processed, even if its collection
was already processed. No re-harvest and no --force.

After the collection pass and the deferred-update merge, an orphan-repair pass selects non-aggregate products not at
the current ancestry version, finds every collection whose refs list them, and links them to those collections (and
their bundles). Products listed by no collection in the registry are left unprocessed and counted in the log.
"""
import logging

import pytest
from pds.registrysweepers.ancestry import main as ancestry_main
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION_METADATA_KEY

from tests.support.builders import build_bundle
from tests.support.builders import build_collection
from tests.support.builders import build_product
from tests.support.builders import CollectionRefsBuilder
from tests.support.bulk_spy import install_bulk_spy

NS = "urn:nasa:pds:i298"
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


def _stamp(source: dict):
    return source.get(SWEEPERS_ANCESTRY_VERSION_METADATA_KEY)


def _run(registry_db):
    ancestry_main.run(client=registry_db.client)
    return _sources(registry_db)


def _processed_hierarchy(registry_db, prefix: str, products: list):
    """Bundle → collection → products, already processed by one sweeper run. Returns (bundle, collection)."""
    bundle = f"{NS}:{prefix}:b::1.0"
    collection = f"{NS}:{prefix}:c::1.0"
    registry_db.load([build_bundle(bundle, _lid(collection)), build_collection(collection),
                      *(build_product(p) for p in products)], index="registry")
    registry_db.load([CollectionRefsBuilder(collection).with_products(products).to_seed()])
    sources = _run(registry_db)
    assert _stamp(sources[collection]) == SWEEPERS_ANCESTRY_VERSION
    return bundle, collection


def test_i298_product_listed_by_refs_written_after_collection_stamp_is_linked(registry_db):
    """AC1: a product listed in a stamped collection's refs, loaded (and listed) after the stamp → linked in one run."""
    early = f"{NS}:late:c:p0::1.0"
    late = f"{NS}:late:c:p1::1.0"
    bundle, collection = _processed_hierarchy(registry_db, "late", [early])

    # Harvest keeps loading: a new product and a new refs batch listing it, after the collection was stamped.
    registry_db.load([build_product(late)], index="registry")
    registry_db.load([CollectionRefsBuilder(collection).with_batch_id(2).with_product(late).to_seed()])
    sources = _run(registry_db)

    assert _refs(sources[late]) == _with_lids(collection, bundle)
    assert _stamp(sources[late]) == SWEEPERS_ANCESTRY_VERSION


def test_i298_product_overwritten_after_collection_stamp_is_relinked(registry_db):
    """AC2: a product overwritten by Harvest after its collection was stamped (no ancestor_refs) → relinked."""
    product = f"{NS}:overwrite:c:p1::1.0"
    bundle, collection = _processed_hierarchy(registry_db, "overwrite", [product])

    registry_db.load([build_product(product)], index="registry")  # Harvest overwrite: no refs, no stamp
    assert _refs(_sources(registry_db)[product]) == set()
    sources = _run(registry_db)

    assert _refs(sources[product]) == _with_lids(collection, bundle)
    assert _stamp(sources[product]) == SWEEPERS_ANCESTRY_VERSION


def test_i298_stale_stamped_product_in_stamped_collection_gets_current_stamp(registry_db):
    """AC3: a product with a stamp below the current version, listed by a stamped collection → current stamp."""
    product = f"{NS}:stale:c:p1::1.0"
    bundle, collection = _processed_hierarchy(registry_db, "stale", [product])

    stale = build_product(product)
    stale["_source"][ANCESTRY_REFS_METADATA_KEY] = sorted(_with_lids(collection))
    stale["_source"][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] = SWEEPERS_ANCESTRY_VERSION - 1
    registry_db.load([stale], index="registry")
    sources = _run(registry_db)

    assert _stamp(sources[product]) == SWEEPERS_ANCESTRY_VERSION
    assert _refs(sources[product]) == _with_lids(collection, bundle)


def test_i298_product_listed_by_several_stamped_collections_gets_all(registry_db):
    """An orphan listed by two stamped collections (each with its own bundle) is linked to both, and both bundles."""
    shared = f"{NS}:shared:p1::1.0"
    b1, c1 = _processed_hierarchy(registry_db, "shared1", [f"{NS}:shared1:c:p0::1.0"])
    b2, c2 = _processed_hierarchy(registry_db, "shared2", [f"{NS}:shared2:c:p0::1.0"])

    registry_db.load([build_product(shared)], index="registry")
    registry_db.load([CollectionRefsBuilder(c1).with_batch_id(2).with_product(shared).to_seed(),
                      CollectionRefsBuilder(c2).with_batch_id(2).with_product(shared).to_seed()])
    sources = _run(registry_db)

    assert _refs(sources[shared]) == _with_lids(c1, c2, b1, b2)


def test_i298_second_run_after_repair_writes_nothing(registry_db, monkeypatch):
    """AC5: once nothing is left to repair, a second run writes nothing."""
    product = f"{NS}:idem:c:p1::1.0"
    _processed_hierarchy(registry_db, "idem", [product])
    registry_db.load([build_product(product)], index="registry")
    repaired = _run(registry_db)
    assert _stamp(repaired[product]) == SWEEPERS_ANCESTRY_VERSION

    spy = install_bulk_spy(registry_db.client, monkeypatch)
    again = _run(registry_db)

    assert again == repaired
    spy.assert_no_writes()


def test_i298_unlisted_products_are_left_unprocessed_and_counted(registry_db, monkeypatch, caplog):
    """
    A product listed by no refs document, and one listed only under a collection that is not in the registry, are not
    linked or stamped, and are counted in the log (assumption noted on #298: refs are not written for a collection
    before it is loaded).
    """
    unlisted = f"{NS}:unlisted:p1::1.0"
    missing_collection = f"{NS}:unlisted:absent_c::1.0"
    listed_under_missing = f"{NS}:unlisted:absent_c:p1::1.0"
    registry_db.load([build_product(unlisted), build_product(listed_under_missing)], index="registry")
    registry_db.load([CollectionRefsBuilder(missing_collection).with_product(listed_under_missing).to_seed()])
    # run() calls configure_logging(), which clears the root handlers (including caplog's)
    monkeypatch.setattr(ancestry_main, "configure_logging", lambda **kwargs: None)

    with caplog.at_level(logging.INFO, logger=ANCESTRY_LOGGER):
        sources = _run(registry_db)

    for product in (unlisted, listed_under_missing):
        assert _refs(sources[product]) == set()
        assert _stamp(sources[product]) is None
    assert registry_db.dump("deferred-updates") == []

    messages = [r.getMessage() for r in caplog.records if r.name.startswith(ANCESTRY_LOGGER)]
    assert any("orphan repair" in m.lower() and "2 not listed" in m for m in messages), messages


@pytest.mark.xfail(
    reason="#270 single-run case: the collection pass stamps P::v1 via the unstamped C::v2, so the orphan pass skips "
           "it and C::v1 is lost. Covered by the #308 count reconciliation (Stage 7); un-xfail in the #270 stage.",
    strict=True,
)
def test_i298_shared_product_overwritten_by_new_collection_version_in_same_run(registry_db):
    """#270 (single run): C::v2 loaded, overwriting P::v1 → P::v1 should hold both C::v1 and C::v2."""
    product = f"{NS}:i270:p1::1.0"
    lid = f"{NS}:i270:c"
    c_v1, c_v2 = f"{lid}::1.0", f"{lid}::2.0"
    registry_db.load([build_collection(c_v1), build_product(product)], index="registry")
    registry_db.load([CollectionRefsBuilder(c_v1).with_product(product).to_seed()])
    _run(registry_db)

    registry_db.load([build_collection(c_v2), build_product(product)], index="registry")  # overwrites P::v1
    registry_db.load([CollectionRefsBuilder(c_v2).with_product(product).to_seed()])
    sources = _run(registry_db)

    assert _refs(sources[product]) == _with_lids(c_v1, c_v2)
