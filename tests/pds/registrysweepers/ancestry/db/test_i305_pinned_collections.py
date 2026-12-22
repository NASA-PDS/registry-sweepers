"""
DB-backed tests for NASA-PDS/registry-sweepers#305: a bundle that lists a collection by lidvid_reference (pinned
LIDVID) is linked only to that collection version. A collection listed by LID only, with no pin on that LID in the same
bundle, is linked in every version present (the existing LID rule).

Legacy wrong links (a bundle on a version it does not pin) are removed operationally, by nulling out ancestry refs and
stamps before the updated sweeper first runs; updates remain append-only.
"""
import logging

from pds.registrysweepers.ancestry import main as ancestry_main
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION_METADATA_KEY

from tests.support.builders import build_collection
from tests.support.builders import build_product
from tests.support.builders import CollectionRefsBuilder
from tests.support.builders import ProductDocumentBuilder
from tests.support.bulk_spy import install_bulk_spy

NS = "urn:nasa:pds:i305"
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


def _bundle(lidvid: str, pinned=(), by_lid=()) -> dict:
    """A bundle as Harvest writes it: pinned LIDVIDs in ref_lidvid_collection (LID derived), LID-only in ref_lid_collection."""
    builder = ProductDocumentBuilder(lidvid=lidvid, product_class="Product_Bundle")
    for collection_lidvid in pinned:
        builder.with_collection_lidvid_reference(collection_lidvid)
    for collection_lid in by_lid:
        builder.with_collection_lid_reference(collection_lid)
    return builder.build()


def _load_versions(registry_db, lid: str, versions=("1.0", "2.0")) -> dict:
    """Load collection versions, each with one member product. Returns {collection_lidvid: product_lidvid}."""
    members = {f"{lid}::{v}": f"{lid}:p1::{v}" for v in versions}
    registry_db.load([*(build_collection(c) for c in members), *(build_product(p) for p in members.values())],
                     index="registry")
    registry_db.load([CollectionRefsBuilder(c).with_product(p).to_seed() for c, p in members.items()])
    return members


def test_i305_pinned_version_only(registry_db):
    """AC1: a bundle pinning c::2.0 by LIDVID only → linked to ::2.0 (and its products), not to ::1.0."""
    lid = f"{NS}:pin:c"
    bundle = f"{NS}:pin:b::1.0"
    members = _load_versions(registry_db, lid)
    registry_db.load([_bundle(bundle, pinned=[f"{lid}::2.0"])], index="registry")

    sources = _run(registry_db)

    assert _refs(sources[f"{lid}::2.0"]) == _with_lids(bundle)
    assert _refs(sources[members[f"{lid}::2.0"]]) == _with_lids(f"{lid}::2.0", bundle)
    assert _refs(sources[f"{lid}::1.0"]) == set()
    assert _refs(sources[members[f"{lid}::1.0"]]) == _with_lids(f"{lid}::1.0")


def test_i305_lid_only_reference_links_every_version(registry_db):
    """AC2: a bundle referencing the collection by LID only → every version present, unchanged from before."""
    lid = f"{NS}:lidonly:c"
    bundle = f"{NS}:lidonly:b::1.0"
    members = _load_versions(registry_db, lid)
    registry_db.load([_bundle(bundle, by_lid=[lid])], index="registry")

    sources = _run(registry_db)

    for collection, product in members.items():
        assert _refs(sources[collection]) == _with_lids(bundle)
        assert _refs(sources[product]) == _with_lids(collection, bundle)


def test_i305_pin_takes_precedence_over_derived_lid(registry_db):
    """AC3: both ref_lidvid_collection and ref_lid_collection for one collection → pin used, LID rule not applied."""
    lid = f"{NS}:both:c"
    bundle = f"{NS}:both:b::1.0"
    _load_versions(registry_db, lid, versions=("1.0", "2.0", "3.0"))
    doc = _bundle(bundle, pinned=[f"{lid}::2.0"])
    assert doc["_source"]["ref_lid_collection"] == [lid], "seed must carry the Harvest-derived LID as well"
    registry_db.load([doc], index="registry")

    sources = _run(registry_db)

    assert _refs(sources[f"{lid}::2.0"]) == _with_lids(bundle)
    assert _refs(sources[f"{lid}::1.0"]) == set()
    assert _refs(sources[f"{lid}::3.0"]) == set()


def test_i305_mixed_entries_each_follow_their_own_rule(registry_db):
    """AC4: one collection entry pinned, another by LID → each linked by its own rule."""
    pinned_lid, lid_ref_lid = f"{NS}:mixed:pinned", f"{NS}:mixed:byLid"
    bundle = f"{NS}:mixed:b::1.0"
    _load_versions(registry_db, pinned_lid)
    _load_versions(registry_db, lid_ref_lid)
    registry_db.load([_bundle(bundle, pinned=[f"{pinned_lid}::1.0"], by_lid=[lid_ref_lid])], index="registry")

    sources = _run(registry_db)

    assert _refs(sources[f"{pinned_lid}::1.0"]) == _with_lids(bundle)
    assert _refs(sources[f"{pinned_lid}::2.0"]) == set()
    assert _refs(sources[f"{lid_ref_lid}::1.0"]) == _with_lids(bundle)
    assert _refs(sources[f"{lid_ref_lid}::2.0"]) == _with_lids(bundle)


def test_i305_missing_pinned_version_is_logged_and_not_linked_elsewhere(registry_db, monkeypatch, caplog):
    """AC5: a pinned version not in the registry → skipped with a log message; other versions are not linked."""
    lid = f"{NS}:absent:c"
    bundle = f"{NS}:absent:b::1.0"
    missing = f"{lid}::9.0"
    _load_versions(registry_db, lid)
    registry_db.load([_bundle(bundle, pinned=[missing])], index="registry")
    # run() calls configure_logging(), which clears the root handlers (including caplog's)
    monkeypatch.setattr(ancestry_main, "configure_logging", lambda **kwargs: None)

    with caplog.at_level(logging.WARNING, logger=GENERATION_LOGGER):
        sources = _run(registry_db)

    messages = [r.getMessage() for r in caplog.records if r.name == GENERATION_LOGGER]
    assert any(missing in m and bundle in m for m in messages), messages
    assert _refs(sources[f"{lid}::1.0"]) == set()
    assert _refs(sources[f"{lid}::2.0"]) == set()
    assert missing not in sources


def _stale_legacy_state(registry_db):
    """c::1.0 and c::2.0, bundle pins ::2.0, but an earlier sweeper version linked the bundle to both."""
    lid = f"{NS}:stale:c"
    bundle = f"{NS}:stale:b::1.0"
    previous_version = SWEEPERS_ANCESTRY_VERSION - 1
    docs = []
    for v in ("1.0", "2.0"):
        collection = build_collection(f"{lid}::{v}", ancestry_version=previous_version)
        collection["_source"][ANCESTRY_REFS_METADATA_KEY] = sorted(_with_lids(bundle))
        docs.append(collection)
    stale_bundle = _bundle(bundle, pinned=[f"{lid}::2.0"])
    stale_bundle["_source"][SWEEPERS_ANCESTRY_VERSION_METADATA_KEY] = previous_version
    registry_db.load([*docs, stale_bundle], index="registry")
    return lid, bundle


def _null_out_ancestry(registry_db):
    """The operational pre-deployment step: clear ancestry refs and stamps on every registry document."""
    registry_db.client.update_by_query(
        index=registry_db.index_names["registry"],
        body={
            "script": {
                "lang": "painless",
                "source": "ctx._source.remove(params.refs); ctx._source.remove(params.version);",
                "params": {"refs": ANCESTRY_REFS_METADATA_KEY, "version": SWEEPERS_ANCESTRY_VERSION_METADATA_KEY},
            }
        },
        refresh=True,
        conflicts="proceed",
    )


def test_i305_stale_link_removed_after_null_out(registry_db):
    """AC6: a legacy wrong link is gone after the operational null-out and one run."""
    lid, bundle = _stale_legacy_state(registry_db)

    _null_out_ancestry(registry_db)
    sources = _run(registry_db)

    assert _refs(sources[f"{lid}::2.0"]) == _with_lids(bundle)
    assert _refs(sources[f"{lid}::1.0"]) == set()


def test_i305_stale_link_is_retained_without_null_out(registry_db):
    """Documents the limitation (#305 N.B.2): updates are append-only, so without the null-out the wrong link stays."""
    lid, bundle = _stale_legacy_state(registry_db)

    sources = _run(registry_db)

    assert _refs(sources[f"{lid}::2.0"]) == _with_lids(bundle)
    assert _refs(sources[f"{lid}::1.0"]) == _with_lids(bundle), "append-only: stale refs are not removed by a run"


def test_i305_pin_in_one_bundle_does_not_restrict_another_bundles_lid_reference(registry_db):
    """F5: pins are per bundle. B1 pins L::2.0; B2 lists L by LID only → B2 links every version, B1 only ::2.0."""
    lid = f"{NS}:perbundle:c"
    b1, b2 = f"{NS}:perbundle:b1::1.0", f"{NS}:perbundle:b2::1.0"
    _load_versions(registry_db, lid)
    registry_db.load([_bundle(b1, pinned=[f"{lid}::2.0"]), _bundle(b2, by_lid=[lid])], index="registry")

    sources = _run(registry_db)

    assert _refs(sources[f"{lid}::1.0"]) == _with_lids(b2)
    assert _refs(sources[f"{lid}::2.0"]) == _with_lids(b1, b2)


def test_i305_lidvid_in_ref_lid_collection_is_treated_as_pin(registry_db):
    """F3: a LIDVID found in ref_lid_collection (not written by Harvest) is treated as a pin, as before."""
    lid = f"{NS}:legacypin:c"
    bundle = f"{NS}:legacypin:b::1.0"
    _load_versions(registry_db, lid)
    doc = _bundle(bundle)
    doc["_source"]["ref_lid_collection"] = [f"{lid}::1.0"]
    registry_db.load([doc], index="registry")

    sources = _run(registry_db)

    assert _refs(sources[f"{lid}::1.0"]) == _with_lids(bundle)
    assert _refs(sources[f"{lid}::2.0"]) == set()


def test_i305_second_run_writes_nothing(registry_db, monkeypatch):
    """AC8: once the links are correct, a second run writes nothing."""
    lid, lid_ref_lid = f"{NS}:idem:pinned", f"{NS}:idem:byLid"
    bundle = f"{NS}:idem:b::1.0"
    _load_versions(registry_db, lid)
    _load_versions(registry_db, lid_ref_lid)
    registry_db.load([_bundle(bundle, pinned=[f"{lid}::2.0"], by_lid=[lid_ref_lid])], index="registry")
    first = _run(registry_db)

    spy = install_bulk_spy(registry_db.client, monkeypatch)
    second = _run(registry_db)

    assert second == first
    spy.assert_no_writes()
