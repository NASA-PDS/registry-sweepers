"""
DB-backed tests for NASA-PDS/registry-sweepers#270: a product shared by several collection versions, and overwritten by
Harvest (which wipes its ancestry), is relinked to every collection version whose refs list it, including versions the
sweeper already processed.

Two paths close the gap, depending on how the product was overwritten:
  - re-harvested alone: the ancestry sweeper's orphan repair (#298) relinks every listing collection in one run;
  - overwritten by loading a new collection version: the ancestry run links the new version only (its collection pass
    stamps the product, so the orphan repair skips it), and the separate ancestry-reconcile sweeper (#308) restores the
    older versions. Running the reconciliation separately keeps routine ancestry runs cheap (decided 2026-12-17).
"""
from pds.registrysweepers.ancestry import main as ancestry_main
from pds.registrysweepers.ancestry import reconcile
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY

from tests.support.builders import build_collection
from tests.support.builders import build_product
from tests.support.builders import CollectionRefsBuilder
from tests.support.bulk_spy import install_bulk_spy

NS = "urn:nasa:pds:i270"


def _lid(lidvid: str) -> str:
    return lidvid.split("::")[0]


def _with_lids(*lidvids: str) -> set:
    return set(lidvids) | {_lid(lv) for lv in lidvids}


def _sources(registry_db) -> dict:
    registry_db.refresh()
    return {doc["_id"]: doc["_source"] for doc in registry_db.dump("registry")}


def _refs(source: dict) -> set:
    return set(source.get(ANCESTRY_REFS_METADATA_KEY, []))


def _sweep(registry_db):
    ancestry_main.run(client=registry_db.client)
    return _sources(registry_db)


def _reconcile(registry_db):
    reconcile.run(client=registry_db.client)
    return _sources(registry_db)


def _load_collection_version(registry_db, collection: str, product: str) -> None:
    """Harvest a collection version listing the product, (re)loading the product too - which overwrites it."""
    registry_db.load([build_collection(collection), build_product(product)], index="registry")
    registry_db.load([CollectionRefsBuilder(collection).with_product(product).to_seed()])


def test_i270_new_collection_version_overwriting_shared_product(registry_db):
    """AC1: C::v1 processed with P::v1, then C::v2 loaded overwriting P::v1 → P::v1 holds C::v1 and C::v2."""
    lid = f"{NS}:two:c"
    c_v1, c_v2 = f"{lid}::1.0", f"{lid}::2.0"
    product = f"{NS}:two:p1::1.0"
    _load_collection_version(registry_db, c_v1, product)
    assert _refs(_sweep(registry_db)[product]) == _with_lids(c_v1)

    _load_collection_version(registry_db, c_v2, product)
    swept = _sweep(registry_db)
    assert _refs(swept[product]) == _with_lids(c_v2), "precondition: the ancestry run alone links only C::v2"

    reconciled = _reconcile(registry_db)

    assert _refs(reconciled[product]) == _with_lids(c_v1, c_v2)


def test_i270_three_versions_overwritten_by_new_version(registry_db):
    """AC2a: P shared by C::v1 and C::v2 (processed), overwritten by loading C::v3 → all three after reconciliation."""
    lid = f"{NS}:three_new:c"
    versions = [f"{lid}::{v}" for v in ("1.0", "2.0", "3.0")]
    product = f"{NS}:three_new:p1::1.0"
    for collection in versions[:2]:
        _load_collection_version(registry_db, collection, product)
    assert _refs(_sweep(registry_db)[product]) == _with_lids(*versions[:2])

    _load_collection_version(registry_db, versions[2], product)
    swept = _sweep(registry_db)
    assert _refs(swept[product]) == _with_lids(versions[2])

    reconciled = _reconcile(registry_db)

    assert _refs(reconciled[product]) == _with_lids(*versions)


def test_i270_three_versions_product_reharvested_alone(registry_db):
    """AC2b: P shared by three processed collection versions, re-harvested alone → one ancestry run relinks all three."""
    lid = f"{NS}:three_alone:c"
    versions = [f"{lid}::{v}" for v in ("1.0", "2.0", "3.0")]
    product = f"{NS}:three_alone:p1::1.0"
    for collection in versions:
        _load_collection_version(registry_db, collection, product)
    assert _refs(_sweep(registry_db)[product]) == _with_lids(*versions)

    registry_db.load([build_product(product)], index="registry")  # Harvest overwrite: no refs, no stamp
    swept = _sweep(registry_db)

    assert _refs(swept[product]) == _with_lids(*versions)


def test_i270_second_runs_after_relink_write_nothing(registry_db, monkeypatch):
    """AC3: once relinked, a second ancestry run and a second reconcile run write nothing."""
    lid = f"{NS}:idem:c"
    c_v1, c_v2 = f"{lid}::1.0", f"{lid}::2.0"
    product = f"{NS}:idem:p1::1.0"
    _load_collection_version(registry_db, c_v1, product)
    _sweep(registry_db)
    _load_collection_version(registry_db, c_v2, product)
    _sweep(registry_db)
    relinked = _reconcile(registry_db)
    assert _refs(relinked[product]) == _with_lids(c_v1, c_v2)

    spy = install_bulk_spy(registry_db.client, monkeypatch)
    after_sweep = _sweep(registry_db)
    assert after_sweep == relinked
    spy.assert_no_writes()

    spy.clear()
    after_reconcile = _reconcile(registry_db)
    assert after_reconcile == relinked
    assert spy.calls == [], "reconcile should not send any bulk request once counts match"
