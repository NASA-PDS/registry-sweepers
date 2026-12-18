"""
DB-backed ancestry sweeper tests.

Each test follows: arrange (load seed docs) → act (ancestry.main.run) → refresh → assert.
Assertions are targeted checks for the behaviour under test, plus a whole-state
snapshot (syrupy JSON) for regression. Regenerate snapshots with
`pytest -m db -n 0 --snapshot-update` (syrupy cannot update reliably under xdist).
"""
import pytest
from pds.registrysweepers.ancestry import main as ancestry_main
from pds.registrysweepers.ancestry import queries as ancestry_queries
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY
from pds.registrysweepers.ancestry.queries import get_orphaned_documents
from pds.registrysweepers.ancestry.queries import query_for_collection_nonaggregate_refs
from pds.registrysweepers.ancestry.queries import query_for_pending_bundles
from pds.registrysweepers.ancestry.queries import query_for_pending_collections
from pds.registrysweepers.ancestry.runtimeconstants import AncestryRuntimeConstants
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION_METADATA_KEY
from pds.registrysweepers.utils.productidentifiers.pdslidvid import PdsLidVid

from tests.support.builders import build_bundle
from tests.support.builders import build_collection
from tests.support.builders import build_product
from tests.support.builders import CollectionRefsBuilder
from tests.support.builders import ProductDocumentBuilder


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _source_by_id(docs: list, doc_id: str) -> dict:
    for d in docs:
        if d["_id"] == doc_id:
            return d["_source"]
    raise KeyError(f"doc {doc_id!r} not found in dump")


def _refs(source: dict) -> set:
    return set(source.get(ANCESTRY_REFS_METADATA_KEY, []))


# ---------------------------------------------------------------------------
# Scenario 1: basic hierarchy
# ---------------------------------------------------------------------------

def test_basic_hierarchy(registry_db, snapshot):
    """Bundle → Collection → 2 Products — verify ancestry is set on all docs."""
    bundle_lidvid = "urn:nasa:pds:basic:bundle::1.0"
    collection_lid = "urn:nasa:pds:basic:collection"
    collection_lidvid = f"{collection_lid}::1.0"
    product_1 = f"{collection_lid}:p1::1.0"
    product_2 = f"{collection_lid}:p2::1.0"

    registry_db.load(
        [build_bundle(bundle_lidvid, collection_lid),
         build_collection(collection_lidvid),
         build_product(product_1),
         build_product(product_2)],
        index="registry",
    )
    registry_db.load([
        CollectionRefsBuilder(collection_lidvid)
            .with_product(product_1)
            .with_product(product_2)
            .to_seed(),
    ])

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()

    reg_docs = registry_db.dump("registry")

    bundle_src = _source_by_id(reg_docs, bundle_lidvid)
    assert bundle_src[SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION

    collection_src = _source_by_id(reg_docs, collection_lidvid)
    assert collection_src[SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION
    assert "urn:nasa:pds:basic:bundle" in _refs(collection_src)
    assert bundle_lidvid in _refs(collection_src)

    for prod_id in (product_1, product_2):
        prod_refs = _refs(_source_by_id(reg_docs, prod_id))
        assert collection_lid in prod_refs
        assert collection_lidvid in prod_refs

    assert reg_docs == snapshot


# ---------------------------------------------------------------------------
# Scenario 2: LID reference resolves to all collection versions
# ---------------------------------------------------------------------------

def test_lid_ref_resolves_to_all_collection_versions(registry_db, snapshot):
    """Bundle with a LID-only collection ref gets ancestry written to both v1.0 and v2.0."""
    registry_db.load_json("ancestry/lid_ref_hierarchy.json")

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()

    reg_docs = registry_db.dump("registry")

    for version in ("1.0", "2.0"):
        coll_id = f"urn:nasa:pds:lid_ref_collection::{version}"
        coll_refs = _refs(_source_by_id(reg_docs, coll_id))
        assert "urn:nasa:pds:lid_ref_bundle" in coll_refs, f"v{version} missing bundle LID"
        assert "urn:nasa:pds:lid_ref_bundle::1.0" in coll_refs, f"v{version} missing bundle LIDVID"

    prod_a_refs = _refs(_source_by_id(reg_docs, "urn:nasa:pds:lid_ref_collection:product_a::1.0"))
    assert "urn:nasa:pds:lid_ref_collection" in prod_a_refs
    assert "urn:nasa:pds:lid_ref_collection::1.0" in prod_a_refs

    prod_b_refs = _refs(_source_by_id(reg_docs, "urn:nasa:pds:lid_ref_collection:product_b::1.0"))
    assert "urn:nasa:pds:lid_ref_collection" in prod_b_refs
    assert "urn:nasa:pds:lid_ref_collection::2.0" in prod_b_refs

    assert reg_docs == snapshot


# ---------------------------------------------------------------------------
# Scenario 3: multiple collection versions
# ---------------------------------------------------------------------------

def test_multiple_collection_versions(registry_db, snapshot):
    """Two collection versions with separate products each get correct ancestry."""
    bundle_lidvid = "urn:nasa:pds:multi_version:bundle::1.0"
    collection_lid = "urn:nasa:pds:multi_version:collection"
    coll_v1 = f"{collection_lid}::1.0"
    coll_v2 = f"{collection_lid}::2.0"
    prod_v1 = f"{collection_lid}:p1::1.0"
    prod_v2 = f"{collection_lid}:p1::2.0"

    registry_db.load(
        [build_bundle(bundle_lidvid, collection_lid),
         build_collection(coll_v1),
         build_collection(coll_v2),
         build_product(prod_v1),
         build_product(prod_v2)],
        index="registry",
    )
    registry_db.load([
        CollectionRefsBuilder(coll_v1).with_product(prod_v1).to_seed(),
        CollectionRefsBuilder(coll_v2).with_product(prod_v2).to_seed(),
    ])

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()

    reg_docs = registry_db.dump("registry")

    for coll_id in (coll_v1, coll_v2):
        coll_refs = _refs(_source_by_id(reg_docs, coll_id))
        assert bundle_lidvid in coll_refs
        assert "urn:nasa:pds:multi_version:bundle" in coll_refs

    p1_refs = _refs(_source_by_id(reg_docs, prod_v1))
    assert coll_v1 in p1_refs and collection_lid in p1_refs

    p2_refs = _refs(_source_by_id(reg_docs, prod_v2))
    assert coll_v2 in p2_refs and collection_lid in p2_refs

    assert reg_docs == snapshot


# ---------------------------------------------------------------------------
# Scenario 4: refs pagination
# ---------------------------------------------------------------------------

def test_refs_pagination(registry_db, monkeypatch, snapshot):
    """With page_size=1, multiple ref-query pages are needed; all products still get ancestry."""
    monkeypatch.setattr(AncestryRuntimeConstants, "nonaggregate_ancestry_records_query_page_size", 1)

    registry_db.load_json("ancestry/paginated_refs.json")

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()

    reg_docs = registry_db.dump("registry")
    collection_lid = "urn:nasa:pds:paginated_collection"
    collection_lidvid = f"{collection_lid}::1.0"

    for i in range(1, 4):
        prod_id = f"{collection_lid}:product_{i}::1.0"
        prod_refs = _refs(_source_by_id(reg_docs, prod_id))
        assert collection_lidvid in prod_refs, f"product_{i} missing collection LIDVID ref"
        assert collection_lid in prod_refs, f"product_{i} missing collection LID ref"

    assert reg_docs == snapshot


# ---------------------------------------------------------------------------
# Scenario 5: idempotency
# ---------------------------------------------------------------------------

def test_idempotency(registry_db, snapshot):
    """Running the sweeper twice produces the same result as running it once."""
    bundle_lidvid = "urn:nasa:pds:idem:bundle::1.0"
    collection_lid = "urn:nasa:pds:idem:collection"
    collection_lidvid = f"{collection_lid}::1.0"
    product_id = f"{collection_lid}:p1::1.0"

    registry_db.load(
        [build_bundle(bundle_lidvid, collection_lid),
         build_collection(collection_lidvid),
         build_product(product_id)],
        index="registry",
    )
    registry_db.load([CollectionRefsBuilder(collection_lidvid).with_product(product_id).to_seed()])

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    after_first_run = registry_db.dump("registry")

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    reg_docs = registry_db.dump("registry")

    assert reg_docs == after_first_run, "second run changed registry state"

    prod_refs = _refs(_source_by_id(reg_docs, product_id))
    assert prod_refs == {collection_lid, collection_lidvid, "urn:nasa:pds:idem:bundle", bundle_lidvid}

    coll_refs = _refs(_source_by_id(reg_docs, collection_lidvid))
    assert coll_refs == {"urn:nasa:pds:idem:bundle", bundle_lidvid}

    assert _source_by_id(reg_docs, bundle_lidvid)[SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION

    assert reg_docs == snapshot


# ---------------------------------------------------------------------------
# Scenario 6: deferred updates (orphan processing)
# ---------------------------------------------------------------------------

def test_deferred_updates(registry_db, snapshot):
    """
    Product exists in registry-refs but NOT in registry during first run.
    Its update is deferred.  After the product is added to registry, a second
    run applies the deferred ancestry.
    """
    collection_lid = "urn:nasa:pds:deferred:collection"
    collection_lidvid = f"{collection_lid}::1.0"
    bundle_lidvid = "urn:nasa:pds:deferred:bundle::1.0"
    orphan_product_id = f"{collection_lid}:orphan::1.0"

    registry_db.load(
        [build_bundle(bundle_lidvid, collection_lid),
         build_collection(collection_lidvid)],
        index="registry",
    )
    registry_db.load([
        CollectionRefsBuilder(collection_lidvid).with_product(orphan_product_id).to_seed(),
    ])
    # orphan_product_id intentionally NOT in registry yet

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()

    deferred_docs = registry_db.dump("deferred-updates")
    deferred_ids = {d["_id"] for d in deferred_docs}
    assert orphan_product_id in deferred_ids
    assert deferred_docs == snapshot(name="deferred_after_first_run")

    # Add the product to registry and re-run
    registry_db.load([build_product(orphan_product_id)], index="registry", validate=False)
    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()

    reg_docs = registry_db.dump("registry")
    prod_refs = _refs(_source_by_id(reg_docs, orphan_product_id))
    assert collection_lidvid in prod_refs
    assert collection_lid in prod_refs

    assert reg_docs == snapshot(name="registry_after_second_run")


# ---------------------------------------------------------------------------
# Scenario 7: empty database
# ---------------------------------------------------------------------------

def test_empty_database(registry_db):
    """Sweeper completes without error on an empty registry."""
    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()

    assert registry_db.dump("registry") == []
    assert registry_db.dump("registry-refs") == []


# ---------------------------------------------------------------------------
# Linking, stamping and query behaviour across varied hierarchies
# ---------------------------------------------------------------------------

def _bundle(lidvid: str, *collection_lids: str) -> dict:
    builder = ProductDocumentBuilder(lidvid=lidvid, product_class="Product_Bundle")
    for lid in collection_lids:
        builder = builder.with_collection_lid_reference(lid)
    return builder.build()


def _lid(lidvid: str) -> str:
    return lidvid.split("::")[0]


# Scenario 8: version filtering ---------------------------------------------

def test_version_filtering(registry_db, snapshot):
    """
    Collections not at the current ancestry version are processed. A collection is skipped
    entirely only if it is at the current version AND already holds every bundle reference
    the current bundles require (a stamped collection missing one is reprocessed, #301).
    Its members are left alone too, provided they are themselves consistent: an unstamped
    member of a consistent collection would be repaired by the orphan pass (#298).
    """
    unversioned = "urn:nasa:pds:vf:unversioned::1.0"
    old_version = "urn:nasa:pds:vf:old::1.0"
    current = "urn:nasa:pds:vf:current::1.0"
    bundle = "urn:nasa:pds:vf:bundle::1.0"

    # Consistent: stamped with the current version and already linked to the bundle which references it.
    current_collection = build_collection(current, ancestry_version=SWEEPERS_ANCESTRY_VERSION)
    current_collection["_source"][ANCESTRY_REFS_METADATA_KEY] = [_lid(bundle), bundle]
    current_member = build_product(f"{_lid(current)}:p1::1.0")
    current_member["_source"][ANCESTRY_REFS_METADATA_KEY] = [_lid(bundle), bundle, _lid(current), current]
    current_member["_source"][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] = SWEEPERS_ANCESTRY_VERSION

    registry_db.load(
        [_bundle(bundle, _lid(unversioned), _lid(old_version), _lid(current)),
         build_collection(unversioned),
         build_collection(old_version, ancestry_version=SWEEPERS_ANCESTRY_VERSION - 1),
         current_collection,
         current_member],
        index="registry",
    )
    registry_db.load([CollectionRefsBuilder(current).with_product(f"{_lid(current)}:p1::1.0").to_seed()])

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    reg_docs = registry_db.dump("registry")

    for coll_id in (unversioned, old_version):
        src = _source_by_id(reg_docs, coll_id)
        assert src[SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION
        assert _refs(src) == {bundle, _lid(bundle)}, f"{coll_id} should have been processed"

    # Consistent collection and its consistent member are skipped entirely: both left
    # exactly as seeded.
    assert _source_by_id(reg_docs, current) == current_collection["_source"]
    assert _source_by_id(reg_docs, f"{_lid(current)}:p1::1.0") == current_member["_source"]

    assert reg_docs == snapshot


# Scenario 9: Painless deduplication script ---------------------------------

def test_deduplication_script(registry_db, snapshot):
    """
    Duplicate refs within a run, and refs already present from an earlier run, are not
    duplicated in the stored ancestor_refs. Deduplication happens in a Painless script
    executed by OpenSearch.
    """
    collection_lid = "urn:nasa:pds:dedup_collection"
    product = f"{collection_lid}:product::1.0"

    registry_db.load_json("ancestry/duplicate_refs.json")  # refs list the product 3 times
    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()

    bundle_lid = "urn:nasa:pds:dedup_bundle"  # lists the collection by LID (#271: propagated to products)
    bundle_refs = [bundle_lid, f"{bundle_lid}::1.0"]

    refs_after_run_1 = _source_by_id(registry_db.dump("registry"), product)[ANCESTRY_REFS_METADATA_KEY]
    assert sorted(refs_after_run_1) == sorted([collection_lid, f"{collection_lid}::1.0", *bundle_refs])

    # A new collection version also lists the product. Its LID ref is already present.
    registry_db.load([build_collection(f"{collection_lid}::2.0")], index="registry")
    registry_db.load([CollectionRefsBuilder(f"{collection_lid}::2.0").with_products([product, product]).to_seed()])
    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    reg_docs = registry_db.dump("registry")

    refs_after_run_2 = _source_by_id(reg_docs, product)[ANCESTRY_REFS_METADATA_KEY]
    assert sorted(refs_after_run_2) == sorted(
        [collection_lid, f"{collection_lid}::1.0", f"{collection_lid}::2.0", *bundle_refs]
    )

    assert reg_docs == snapshot


# Scenario 10: several updates to one document ------------------------------

def test_multiple_updates_merge_into_one_document(registry_db, snapshot):
    """
    Two bundles referencing one collection, and one bundle referencing two collections:
    every link survives the bulk script updates into the stored document.
    """
    shared = "urn:nasa:pds:merge:shared::1.0"
    coll_x = "urn:nasa:pds:merge:x::1.0"
    coll_y = "urn:nasa:pds:merge:y::1.0"
    bundle_1 = "urn:nasa:pds:merge:bundle1::1.0"
    bundle_2 = "urn:nasa:pds:merge:bundle2::1.0"
    bundle_xy = "urn:nasa:pds:merge:bundle_xy::1.0"

    registry_db.load(
        [_bundle(bundle_1, _lid(shared)),
         _bundle(bundle_2, _lid(shared)),
         _bundle(bundle_xy, _lid(coll_x), _lid(coll_y)),
         build_collection(shared),
         build_collection(coll_x),
         build_collection(coll_y)],
        index="registry",
    )

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    reg_docs = registry_db.dump("registry")

    assert _refs(_source_by_id(reg_docs, shared)) == {bundle_1, _lid(bundle_1), bundle_2, _lid(bundle_2)}
    for coll_id in (coll_x, coll_y):
        assert _refs(_source_by_id(reg_docs, coll_id)) == {bundle_xy, _lid(bundle_xy)}

    assert reg_docs == snapshot


# Scenario 11: unlinked aggregates are still stamped ------------------------

def test_unlinked_aggregates_are_stamped(registry_db, snapshot):
    """
    Bundles and collections with nothing to link to still get the ancestry version written,
    so the next run no longer treats them as pending. Covers a bundle with no collection
    refs, a bundle referencing a nonexistent collection, a collection with no bundle, and
    a collection with no members.
    """
    bundle_alone = "urn:nasa:pds:unlinked:bundle_alone::1.0"
    bundle_dangling = "urn:nasa:pds:unlinked:bundle_dangling::1.0"
    bundle_parent = "urn:nasa:pds:unlinked:bundle_parent::1.0"
    coll_no_bundle = "urn:nasa:pds:unlinked:coll_no_bundle::1.0"
    coll_no_members = "urn:nasa:pds:unlinked:coll_no_members::1.0"
    member = f"{_lid(coll_no_bundle)}:p1::1.0"

    registry_db.load(
        [_bundle(bundle_alone),
         _bundle(bundle_dangling, "urn:nasa:pds:unlinked:does_not_exist"),
         _bundle(bundle_parent, _lid(coll_no_members)),
         build_collection(coll_no_bundle),
         build_collection(coll_no_members),
         build_product(member)],
        index="registry",
    )
    registry_db.load([CollectionRefsBuilder(coll_no_bundle).with_product(member).to_seed()])

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    reg_docs = registry_db.dump("registry")

    for agg_id in (bundle_alone, bundle_dangling, bundle_parent, coll_no_bundle, coll_no_members):
        assert _source_by_id(reg_docs, agg_id).get(SWEEPERS_ANCESTRY_VERSION_METADATA_KEY) == SWEEPERS_ANCESTRY_VERSION, (
            f"{agg_id} was not stamped with the ancestry version"
        )
    assert _refs(_source_by_id(reg_docs, coll_no_bundle)) == set()
    assert _refs(_source_by_id(reg_docs, member)) == {_lid(coll_no_bundle), coll_no_bundle}

    # The sweeper's own "not at current version" query. (query_for_pending_bundles is not
    # used here: it deliberately returns every bundle and skips up-to-date ones in Python.)
    assert [d["_id"] for d in get_orphaned_documents(registry_db.client, registry_db.index_names["registry"])] == []
    assert list(query_for_pending_collections(registry_db.client)) == []
    assert registry_db.dump("deferred-updates") == [], "nothing should be deferred: every target exists"

    assert reg_docs == snapshot


# Scenario 12: malformed documents ------------------------------------------

def test_malformed_documents(registry_db, snapshot):
    """
    A product with no product_class and a bundle whose ref_lid_collection is not a valid
    identifier do not stop the run; the valid hierarchy alongside them is processed.
    """
    registry_db.load_json("ancestry/malformed_docs.json")

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    reg_docs = registry_db.dump("registry")

    collection = "urn:nasa:pds:malformed:collection::1.0"
    bundle = "urn:nasa:pds:malformed:bundle::1.0"
    assert _refs(_source_by_id(reg_docs, collection)) == {bundle, _lid(bundle)}
    assert _refs(_source_by_id(reg_docs, "urn:nasa:pds:malformed:collection:product::1.0")) == {
        _lid(collection), collection, bundle, _lid(bundle),
    }

    bad_ref_bundle = _source_by_id(reg_docs, "urn:nasa:pds:malformed:bad_ref_bundle::1.0")
    assert bad_ref_bundle.get(SWEEPERS_ANCESTRY_VERSION_METADATA_KEY) == SWEEPERS_ANCESTRY_VERSION

    # Unreferenced and unclassified: nothing should touch it.
    assert ANCESTRY_REFS_METADATA_KEY not in _source_by_id(reg_docs, "urn:nasa:pds:malformed:no_class::1.0")

    assert reg_docs == snapshot


# Scenario 13: refs split across several batch documents -------------------

def test_refs_split_across_batches(registry_db, snapshot):
    """
    A collection whose member refs span several registry-refs batch documents: every
    member from every batch gets the collection's ancestry, and none is deferred.
    """
    bundle_lidvid = "urn:nasa:pds:batched:bundle::1.0"
    collection_lid = "urn:nasa:pds:batched:collection"
    collection_lidvid = f"{collection_lid}::1.0"
    batch_count, per_batch = 3, 10
    products_by_batch = {
        batch_id: [f"{collection_lid}:p{batch_id}_{n:02d}::1.0" for n in range(per_batch)]
        for batch_id in range(1, batch_count + 1)
    }
    all_products = [p for batch in products_by_batch.values() for p in batch]

    registry_db.load(
        [build_bundle(bundle_lidvid, collection_lid),
         build_collection(collection_lidvid),
         *(build_product(p) for p in all_products)],
        index="registry",
    )
    registry_db.load([
        CollectionRefsBuilder(collection_lidvid).with_batch_id(batch_id).with_products(products).to_seed()
        for batch_id, products in products_by_batch.items()
    ])

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    reg_docs = registry_db.dump("registry")

    expected_refs = {collection_lid, collection_lidvid, _lid(bundle_lidvid), bundle_lidvid}
    missing = [p for p in all_products if _refs(_source_by_id(reg_docs, p)) != expected_refs]
    assert missing == [], f"{len(missing)} of {len(all_products)} members lack the collection's and bundle's ancestry"
    assert registry_db.dump("deferred-updates") == []

    assert reg_docs == snapshot


# Scenario 14: several distinct collections ---------------------------------

def test_multiple_collections_each_link_their_own_members(registry_db, snapshot):
    """Several collections processed in one run each link only their own members."""
    collections = [f"urn:nasa:pds:multi_coll:c{i}::1.0" for i in range(1, 4)]
    members = {coll: [f"{_lid(coll)}:p{n}::1.0" for n in range(1, 3)] for coll in collections}

    registry_db.load(
        [*(build_collection(c) for c in collections),
         *(build_product(p) for products in members.values() for p in products)],
        index="registry",
    )
    registry_db.load([CollectionRefsBuilder(c).with_products(members[c]).to_seed() for c in collections])

    ancestry_main.run(client=registry_db.client)
    registry_db.refresh()
    reg_docs = registry_db.dump("registry")

    for coll, products in members.items():
        for product in products:
            assert _refs(_source_by_id(reg_docs, product)) == {_lid(coll), coll}, product

    assert reg_docs == snapshot


# Scenario 15: pending-aggregate queries ------------------------------------

def _pending_query_seed(registry_db) -> dict:
    ids = {
        "bundle": "urn:nasa:pds:pq:bundle::1.0",
        "unversioned": "urn:nasa:pds:pq:unversioned::1.0",
        "old": "urn:nasa:pds:pq:old::1.0",
        "current": "urn:nasa:pds:pq:current::1.0",
        "product": "urn:nasa:pds:pq:unversioned:p1::1.0",
    }
    registry_db.load(
        [build_bundle(ids["bundle"], _lid(ids["unversioned"])),
         build_collection(ids["unversioned"]),
         build_collection(ids["old"], ancestry_version=SWEEPERS_ANCESTRY_VERSION - 1),
         build_collection(ids["current"], ancestry_version=SWEEPERS_ANCESTRY_VERSION),
         build_product(ids["product"])],
        index="registry",
    )
    registry_db.refresh()
    return ids


def test_pending_bundles_query(registry_db):
    """query_for_pending_bundles returns only bundles, with the fields bundle processing reads."""
    ids = _pending_query_seed(registry_db)

    docs = list(query_for_pending_bundles(registry_db.client))

    assert [d["_id"] for d in docs] == [ids["bundle"]]
    source = docs[0]["_source"]
    assert source["lidvid"] == ids["bundle"]
    assert source["ref_lid_collection"] == [_lid(ids["unversioned"])]
    assert "title" not in source, "_source should be limited to the fields bundle processing needs"


def test_pending_collections_query(registry_db):
    """
    query_for_pending_collections returns only collections not at the current ancestry
    version, with lidvid and (where stamped) the version field.
    """
    ids = _pending_query_seed(registry_db)

    docs = {d["_id"]: d["_source"] for d in query_for_pending_collections(registry_db.client)}

    assert set(docs) == {ids["unversioned"], ids["old"]}
    assert docs[ids["unversioned"]] == {"lidvid": ids["unversioned"]}
    assert docs[ids["old"]] == {
        "lidvid": ids["old"],
        SWEEPERS_ANCESTRY_VERSION_METADATA_KEY: SWEEPERS_ANCESTRY_VERSION - 1,
    }


# ---------------------------------------------------------------------------
# Scenario 16: version comparison on the keyword-typed version field
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("current_version", [8, 9, 10])
def test_pending_queries_compare_versions_numerically(registry_db, monkeypatch, current_version):
    """
    Regression: the ancestry version field is mapped as keyword (ancestry/main.py), so a range
    query compared versions as strings ("9" >= "10"). Once SWEEPERS_ANCESTRY_VERSION reached 10,
    every doc stamped 2-9 would have been treated as up to date and silently skipped.

    The pending/orphan queries must treat a doc as pending iff its version is not exactly the
    current one (so docs from a newer sweeper are reprocessed after a downgrade).
    """
    monkeypatch.setattr(ancestry_queries, "SWEEPERS_ANCESTRY_VERSION", current_version)

    stored_versions = [None, 7, 8, 9, 10, 11]
    lidvid = {v: f"urn:nasa:pds:vcmp:coll_{v if v is not None else 'none'}::1.0" for v in stored_versions}
    registry_db.load(
        [build_collection(lidvid[v], ancestry_version=v) for v in stored_versions],
        index="registry",
    )

    # One collection whose refs batches carry different versions.
    refs_collection = "urn:nasa:pds:vcmp:refs_coll::1.0"
    refs_docs = []
    for batch_id, v in enumerate(stored_versions, start=1):
        doc = CollectionRefsBuilder(refs_collection).with_batch_id(batch_id).with_product(
            f"urn:nasa:pds:vcmp:refs_coll:p_{v if v is not None else 'none'}::1.0"
        ).build()
        if v is not None:
            doc["_source"][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] = v
        refs_docs.append(doc)
    registry_db.load(refs_docs, index="registry-refs")

    expected_pending = {v for v in stored_versions if v != current_version}

    pending_collections = {d["_id"] for d in ancestry_queries.query_for_pending_collections(registry_db.client)}
    assert pending_collections == {lidvid[v] for v in expected_pending}

    orphans = {d["_id"] for d in get_orphaned_documents(registry_db.client, registry_db.index_names["registry"])}
    assert orphans == {lidvid[v] for v in expected_pending}

    # Refs documents are never filtered on ancestry version: every batch is returned whatever stamp it carries,
    # including one equal to the current version (e.g. a legacy stamp left by an older sweeper).
    refs = {
        str(p) for p in query_for_collection_nonaggregate_refs(registry_db.client, PdsLidVid.from_string(refs_collection))
    }
    assert refs == {
        f"urn:nasa:pds:vcmp:refs_coll:p_{v if v is not None else 'none'}::1.0" for v in stored_versions
    }


# ---------------------------------------------------------------------------
# Deferred-updates query pagination
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("shards", [1, 3])
def test_deferred_update_query_returns_all_pages(registry_db, monkeypatch, shards):
    """
    Regression: the deferred-updates query must return every deferred update
    across pages. Past one page, a search_after cursor built from _source (which
    never holds the sort field) failed the second page request. Sorting on _doc
    also lost documents on multi-shard indices, because _doc values are
    shard-local and tie across shards.
    """
    from functools import partial

    from opensearchpy.helpers import bulk
    from pds.registrysweepers.utils.db import query_registry_db_with_search_after

    monkeypatch.setattr(
        ancestry_queries,
        "query_registry_db_with_search_after",
        partial(query_registry_db_with_search_after, page_size=2),
    )

    deferred_index = registry_db.index_names["deferred-updates"]
    registry_db.client.indices.delete(index=deferred_index)
    registry_db.client.indices.create(
        index=deferred_index, body={"settings": {"number_of_shards": shards, "number_of_replicas": 0}}
    )
    ids = [f"urn:nasa:pds:deferred:collection:product{n}::1.0" for n in range(30)]
    bulk(registry_db.client, [{"_index": deferred_index, "_id": i, "_source": {}} for i in ids])
    registry_db.refresh()

    docs = list(
        ancestry_queries.get_deferred_update_documents_without_content(
            registry_db.client, registry_db.index_names["registry"]
        )
    )

    assert sorted(d["_id"] for d in docs) == sorted(ids)
    assert len(docs) == len(ids), "pages must not overlap"


def test_deferred_update_query_on_never_written_index(registry_db):
    """
    Regression: sorting on _id fails ("No mapping found for [_id] in order to
    sort on") on an index created without mappings and never written to. The
    harness creates the deferred-updates index that way.
    """
    deferred_index = registry_db.index_names["deferred-updates"]
    assert registry_db.client.indices.get_mapping(index=deferred_index)[deferred_index]["mappings"] == {}

    docs = ancestry_queries.get_deferred_update_documents_without_content(
        registry_db.client, registry_db.index_names["registry"]
    )

    assert list(docs) == []


def test_ensure_index_has_mapping_writes_only_when_unmapped(registry_db, monkeypatch):
    """
    ensure_index_has_mapping() must issue put_mapping only while the index lacks
    mapping metadata, so steady-state runs need no mapping-write permission and
    queue no master-node task.
    """
    from pds.registrysweepers.utils.db.indexing import ensure_index_has_mapping

    client = registry_db.client
    deferred_index = registry_db.index_names["deferred-updates"]
    put_calls = []
    real_put_mapping = client.indices.put_mapping

    def recording_put_mapping(*args, **kwargs):
        put_calls.append(kwargs)
        return real_put_mapping(*args, **kwargs)

    monkeypatch.setattr(client.indices, "put_mapping", recording_put_mapping)

    ensure_index_has_mapping(client, deferred_index)
    assert len(put_calls) == 1
    assert "_id" in client.indices.get_field_mapping(fields="_id", index=deferred_index)[deferred_index]["mappings"]

    ensure_index_has_mapping(client, deferred_index)
    assert len(put_calls) == 1, "put_mapping must not be issued once the index has mapping metadata"


def test_ensure_index_has_mapping_retries_transient_failures(registry_db, monkeypatch):
    """A transient failure must be retried, as the query that depends on the mapping is."""
    from opensearchpy.exceptions import ConnectionTimeout
    from pds.registrysweepers.utils.db.indexing import ensure_index_has_mapping

    monkeypatch.setattr("retry.api.time.sleep", lambda _seconds: None)

    client = registry_db.client
    deferred_index = registry_db.index_names["deferred-updates"]
    failures_remaining = [2]
    real_put_mapping = client.indices.put_mapping

    def flaky_put_mapping(*args, **kwargs):
        if failures_remaining[0] > 0:
            failures_remaining[0] -= 1
            raise ConnectionTimeout("TIMEOUT", "simulated timeout", None)
        return real_put_mapping(*args, **kwargs)

    monkeypatch.setattr(client.indices, "put_mapping", flaky_put_mapping)

    ensure_index_has_mapping(client, deferred_index)

    assert failures_remaining[0] == 0
    assert "_id" in client.indices.get_field_mapping(fields="_id", index=deferred_index)[deferred_index]["mappings"]
