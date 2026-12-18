"""
DB-backed tests for NASA-PDS/registry-sweepers#271: non-aggregate products carry the bundles that list their
collection(s) in ancestor_refs, in addition to the collection(s).

AC5 (bundle loaded after its collection's products were processed) depends on the per-run reconciliation of #301 and
is tested with that stage.
"""
from pds.registrysweepers.ancestry import main as ancestry_main
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION_METADATA_KEY

from tests.support.builders import build_bundle
from tests.support.builders import build_collection
from tests.support.builders import build_product
from tests.support.builders import CollectionRefsBuilder
from tests.support.bulk_spy import install_bulk_spy

NS = "urn:nasa:pds:i271"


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


def test_i271_product_has_collection_and_bundle(registry_db):
    """AC1: bundle B lists collection C, product P is listed by C → P.ancestor_refs contains C and B."""
    bundle = f"{NS}:b::1.0"
    collection = f"{NS}:c::1.0"
    product = f"{NS}:c:p1::1.0"

    registry_db.load([build_bundle(bundle, _lid(collection)), build_collection(collection), build_product(product)],
                     index="registry")
    registry_db.load([CollectionRefsBuilder(collection).with_product(product).to_seed()])

    sources = _run(registry_db)

    assert _refs(sources[product]) == _with_lids(collection, bundle)
    assert sources[product][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION


def test_i271_product_in_two_collections_has_all_collections_and_bundles(registry_db):
    """AC2: P listed by C1 and C2, which are listed by B1 and B2 → P has C1, C2, B1 and B2."""
    b1, b2 = f"{NS}:b1::1.0", f"{NS}:b2::1.0"
    c1, c2 = f"{NS}:c1::1.0", f"{NS}:c2::1.0"
    product = f"{NS}:shared:p1::1.0"

    registry_db.load([build_bundle(b1, _lid(c1)), build_bundle(b2, _lid(c2)),
                      build_collection(c1), build_collection(c2), build_product(product)],
                     index="registry")
    registry_db.load([CollectionRefsBuilder(c1).with_product(product).to_seed(),
                      CollectionRefsBuilder(c2).with_product(product).to_seed()])

    sources = _run(registry_db)

    assert _refs(sources[product]) == _with_lids(c1, c2, b1, b2)


def test_i271_collection_without_bundle_links_collection_only(registry_db):
    """AC3: a collection not listed by any bundle → its products list the collection only, with no error."""
    collection = f"{NS}:lonely::1.0"
    product = f"{NS}:lonely:p1::1.0"

    registry_db.load([build_collection(collection), build_product(product)], index="registry")
    registry_db.load([CollectionRefsBuilder(collection).with_product(product).to_seed()])

    sources = _run(registry_db)

    assert _refs(sources[product]) == _with_lids(collection)
    assert sources[collection][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION


def test_i271_products_processed_by_earlier_version_gain_bundles(registry_db):
    """AC4: products processed by an earlier ancestry version (collection only) gain the bundle after the bump."""
    previous_version = SWEEPERS_ANCESTRY_VERSION - 1
    bundle = f"{NS}:legacy:b::1.0"
    collection = f"{NS}:legacy:c::1.0"
    products = [f"{NS}:legacy:c:p{n}::1.0" for n in range(3)]

    stamped_bundle = build_bundle(bundle, _lid(collection))
    stamped_bundle["_source"][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] = previous_version
    stamped_collection = build_collection(collection, ancestry_version=previous_version)
    stamped_collection["_source"][ANCESTRY_REFS_METADATA_KEY] = sorted(_with_lids(bundle))
    stamped_products = []
    for lidvid in products:
        doc = build_product(lidvid)
        doc["_source"][ANCESTRY_REFS_METADATA_KEY] = sorted(_with_lids(collection))
        doc["_source"][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] = previous_version
        stamped_products.append(doc)

    registry_db.load([stamped_bundle, stamped_collection, *stamped_products], index="registry")
    registry_db.load([CollectionRefsBuilder(collection).with_products(products).to_seed()])

    sources = _run(registry_db)

    for lidvid in products:
        assert _refs(sources[lidvid]) == _with_lids(collection, bundle)
        assert sources[lidvid][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] == SWEEPERS_ANCESTRY_VERSION


def test_i271_second_run_writes_nothing(registry_db, monkeypatch):
    """AC6: once all links are in place, a second run leaves the registry unchanged and writes nothing."""
    b1, b2 = f"{NS}:idem:b1::1.0", f"{NS}:idem:b2::1.0"
    c1, c2 = f"{NS}:idem:c1::1.0", f"{NS}:idem:c2::1.0"
    shared = f"{NS}:idem:shared:p1::1.0"
    only_c1 = f"{NS}:idem:c1:p2::1.0"

    registry_db.load([build_bundle(b1, _lid(c1)), build_bundle(b2, _lid(c2)),
                      build_collection(c1), build_collection(c2), build_product(shared), build_product(only_c1)],
                     index="registry")
    registry_db.load([CollectionRefsBuilder(c1).with_products([shared, only_c1]).to_seed(),
                      CollectionRefsBuilder(c2).with_product(shared).to_seed()])

    after_first_run = _run(registry_db)
    assert _refs(after_first_run[shared]) == _with_lids(c1, c2, b1, b2)
    assert _refs(after_first_run[only_c1]) == _with_lids(c1, b1)

    spy = install_bulk_spy(registry_db.client, monkeypatch)
    after_second_run = _run(registry_db)

    assert after_second_run == after_first_run
    spy.assert_no_writes()
