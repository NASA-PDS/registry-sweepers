import logging
from collections import namedtuple
from collections.abc import Iterator
from itertools import batched
from itertools import chain
from typing import Dict
from typing import Generator
from typing import Iterable
from typing import List
from typing import Mapping
from typing import Set
from typing import Tuple

import psutil  # type: ignore
from opensearchpy import OpenSearch
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY
from pds.registrysweepers.ancestry.productupdaterecord import ProductUpdateRecord
from pds.registrysweepers.ancestry.queries import query_for_collection_nonaggregate_refs
from pds.registrysweepers.ancestry.queries import query_for_pending_bundles
from pds.registrysweepers.ancestry.queries import query_for_all_collections
from pds.registrysweepers.ancestry.queries import query_for_collections_listing_products
from pds.registrysweepers.ancestry.queries import query_for_unprocessed_nonaggregates
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION_METADATA_KEY
from pds.registrysweepers.utils.misc import coerce_list_type
from pds.registrysweepers.utils.misc import limit_log_length
from pds.registrysweepers.utils.productidentifiers.factory import PdsProductIdentifierFactory
from pds.registrysweepers.utils.productidentifiers.pdslid import PdsLid
from pds.registrysweepers.utils.productidentifiers.pdslidvid import PdsLidVid
from pds.registrysweepers.utils.productidentifiers.pdsproductidentifier import PdsProductIdentifier

log = logging.getLogger(__name__)

# It's necessary to track which registry-refs documents have been processed during this run.  This cannot be derived
# by repeating the query, as the sweeper may be running concurrently with harvest, and document content may change.
# RefDocBookkeepingEntry is used to ensure that only those documents which have been processed and have not been
# externally modified during sweeper execution will be marked as processed with the current sweeper version.
RefDocBookkeepingEntry = namedtuple("RefDocBookkeepingEntry", ["id", "primary_term", "seq_no"])


def get_ancestry_by_collection_lidvid(collections_docs: Iterable[Dict]) -> Mapping[PdsLidVid, ProductUpdateRecord]:
    # Instantiate the collections' ProductUpdateRecords, keyed by collection LIDVID for fast access

    ancestry_by_collection_lidvid = {}
    for doc in collections_docs:
        try:
            collection_lidvid = PdsLidVid.from_string(doc["_source"]["lidvid"])
            ancestry_by_collection_lidvid[collection_lidvid] = ProductUpdateRecord(product=collection_lidvid)
        except (ValueError, KeyError) as err:
            log.warning(
                limit_log_length(
                    f'Failed to instantiate ProductUpdateRecord from document in index "{doc.get("_index")}" with id "{doc.get("_id")}" due to {type(err)}: {err}'
                )
            )
            continue

    return ancestry_by_collection_lidvid


def get_ancestry_by_collection_lid(
    ancestry_by_collection_lidvid: Mapping[PdsLidVid, ProductUpdateRecord]
) -> Mapping[PdsLid, Set[ProductUpdateRecord]]:
    # Create a dict of pointer-sets to the newly-instantiated records, binned/keyed by LID for fast access when a bundle
    #  only refers to a LID rather than a specific LIDVID
    ancestry_by_collection_lid: Dict[PdsLid, Set[ProductUpdateRecord]] = {}
    for record in ancestry_by_collection_lidvid.values():
        if record.product.lid not in ancestry_by_collection_lid:
            ancestry_by_collection_lid[record.product.lid] = set()
        ancestry_by_collection_lid[record.product.lid].add(record)

    return ancestry_by_collection_lid


def process_collection_bundle_ancestry(
        client: OpenSearch
) -> Tuple[Iterable[ProductUpdateRecord], Mapping[PdsLidVid, Set[PdsLidVid]], Mapping[PdsLidVid, Set[PdsLidVid]]]:
    """
    Because the number of bundles and collections is relatively small, we can process all bundle-ancestries at once to
    leverage the existing code.

    Every collection's bundle ancestry is reconciled against all bundles in the registry on every run
    (NASA-PDS/registry-sweepers#301). A collection is pending, and is processed together with its non-aggregate
    products, if it is not stamped with the current ancestry version, or if it lacks any bundle reference which the
    current bundles require. Updates are append-only: bundle references which are no longer justified are not removed.

    :param client: OpenSearch client
    :return: the pending collections' and all bundles' ProductUpdateRecords; the LIDVIDs of the bundles referencing
        each pending collection (keyed by collection LIDVID), for propagation to the collections' non-aggregate
        products; and the same mapping for every collection in the registry, for the orphan repair (#298)
    """

    log.info(limit_log_length("Generating ProductUpdateRecords for collections' bundle-ancestries..."))
    bundles_docs = list(query_for_pending_bundles(client))
    collections_docs = list(query_for_all_collections(client))

    collection_update_records_by_collection_lidvid, bundle_update_records_by_bundle_lidvid = link_bundles_to_collections(
        bundles_docs, collections_docs
    )

    pending_collection_update_records = select_pending_collection_records(
        collections_docs, collection_update_records_by_collection_lidvid
    )

    bundle_lidvids_by_any_collection_lidvid: Mapping[PdsLidVid, Set[PdsLidVid]] = {
        collection_lidvid: set(record.direct_ancestor_lidvid_refs)
        for collection_lidvid, record in collection_update_records_by_collection_lidvid.items()
    }
    bundle_lidvids_by_pending_collection_lidvid: Mapping[PdsLidVid, Set[PdsLidVid]] = {
        record.product: bundle_lidvids_by_any_collection_lidvid[record.product]
        for record in pending_collection_update_records
    }

    collection_and_bundle_update_records = chain(pending_collection_update_records, bundle_update_records_by_bundle_lidvid.values())
    return (
        collection_and_bundle_update_records,
        bundle_lidvids_by_pending_collection_lidvid,
        bundle_lidvids_by_any_collection_lidvid,
    )


def link_bundles_to_collections(
        bundles_docs: List[Dict], collections_docs: List[Dict]
) -> Tuple[Mapping[PdsLidVid, ProductUpdateRecord], Mapping[PdsLidVid, ProductUpdateRecord]]:
    """
    Create a ProductUpdateRecord for each collection and bundle, and add each bundle to the record of every collection
    version it references (see get_referenced_collection_identifiers()).

    :return: the collection records keyed by collection LIDVID, and the bundle records keyed by bundle LIDVID
    """
    # Prepare empty ancestry records for collections, with fast access by LID or LIDVID
    collection_update_records_by_collection_lidvid: Mapping[PdsLidVid, ProductUpdateRecord] = get_ancestry_by_collection_lidvid(
        collections_docs
    )
    collection_update_records_by_collection_lid: Mapping[PdsLid, Set[ProductUpdateRecord]] = get_ancestry_by_collection_lid(
        collection_update_records_by_collection_lidvid
    )

    bundle_update_records_by_bundle_lidvid: Mapping[PdsLidVid, ProductUpdateRecord] = {record.product: record for record in bundle_update_records_from_docs(bundles_docs)}

    # For each bundle, add it to the bundle-ancestry of every collection it references
    for bundle_doc in bundles_docs:
        try:
            bundle_lidvid = PdsLidVid.from_string(bundle_doc["_source"]["lidvid"])
            bundle_update_record = bundle_update_records_by_bundle_lidvid[bundle_lidvid]
            referenced_collection_identifiers = get_referenced_collection_identifiers(bundle_doc["_source"])
        except (ValueError, KeyError) as err:
            log.warning(
                limit_log_length(
                    f'Failed to parse LIDVID and/or collection reference identifiers from document in index "{bundle_doc.get("_index")}" with id "{bundle_doc.get("_id")}" due to {type(err)}: {err}'
                )
            )
            continue

        # For each collection identifier
        #   - if a LIDVID is specified, add bundle to that LIDVID's record
        #   - else if a LID is specified, add bundle to the record of every LIDVID with that LID
        for identifier in referenced_collection_identifiers:
            if isinstance(identifier, PdsLidVid):
                try:
                    collection_record = collection_update_records_by_collection_lidvid[identifier]
                    collection_record.add_direct_ancestor_ref(bundle_lidvid)
                except KeyError:
                    log.warning(
                        limit_log_length(
                            f"Collection {identifier} referenced by bundle {bundle_lidvid} "
                            f"does not exist in registry - skipping"
                        )
                        # TODO: need to defer this update per https://github.com/NASA-PDS/registry-sweepers/issues/188
                    )
            elif isinstance(identifier, PdsLid):
                try:
                    for collection_record in collection_update_records_by_collection_lid[identifier.lid]:
                        collection_record.add_direct_ancestor_ref(bundle_lidvid)
                except KeyError:
                    log.warning(
                        limit_log_length(
                            f"No versions of collection {identifier} referenced by bundle {bundle_lidvid} "
                            f"exist in registry - skipping"
                        )
                    )
                    #     TODO: need to defer this update per https://github.com/NASA-PDS/registry-sweepers/issues/188
                    #      This is tricky, as we don't know how to handle future versions yet to be created.
            else:
                raise RuntimeError(
                    f"Encountered product identifier of unknown type {identifier.__class__} "
                    f"(should be PdsLidVid or PdsLid)"
                )
        bundle_update_record.mark_processed()

    return collection_update_records_by_collection_lidvid, bundle_update_records_by_bundle_lidvid


def get_bundle_lidvids_by_collection_lidvid(client: OpenSearch) -> Mapping[PdsLidVid, Set[PdsLidVid]]:
    """Map every collection in the registry onto the LIDVIDs of the bundles currently referencing it."""
    collection_records, _ = link_bundles_to_collections(
        list(query_for_pending_bundles(client)), list(query_for_all_collections(client))
    )
    return {lidvid: set(record.direct_ancestor_lidvid_refs) for lidvid, record in collection_records.items()}


def get_referenced_collection_identifiers(bundle_source: Dict) -> List[PdsProductIdentifier]:
    """
    Return the collection identifiers a bundle references, each to be linked by its own rule
    (NASA-PDS/registry-sweepers#305):
      - a pinned LIDVID (from ref_lidvid_collection, or a LIDVID found in ref_lid_collection) links only that version
      - a LID from ref_lid_collection links every version of the collection, unless this bundle also pins a version of
        that collection - Harvest derives the bare LID of each lidvid_reference into ref_lid_collection, so a pinned
        collection is always also listed there by LID

    Raises ValueError for an unparseable identifier, and KeyError if the bundle lists no collections at all.
    """
    lid_field_values = coerce_list_type(bundle_source["ref_lid_collection"]) if "ref_lid_collection" in bundle_source else None
    lidvid_field_values = coerce_list_type(bundle_source.get("ref_lidvid_collection", []))
    if lid_field_values is None and not lidvid_field_values:
        raise KeyError("ref_lid_collection")

    identifiers = [PdsProductIdentifierFactory.from_string(value) for value in [*(lid_field_values or []), *lidvid_field_values]]
    pinned_lidvids = {identifier for identifier in identifiers if isinstance(identifier, PdsLidVid)}
    pinned_lids = {lidvid.lid for lidvid in pinned_lidvids}
    unpinned_lids = {
        identifier for identifier in identifiers if isinstance(identifier, PdsLid) and identifier not in pinned_lids
    }

    return [*sorted(pinned_lidvids, key=str), *sorted(unpinned_lids, key=str)]


def select_pending_collection_records(
    collections_docs: Iterable[Dict], records_by_collection_lidvid: Mapping[PdsLidVid, ProductUpdateRecord]
) -> List[ProductUpdateRecord]:
    """
    Return the records of collections which require processing: those not stamped with the current ancestry version,
    and those whose existing ancestry refs lack any of the bundle references in their (freshly-populated) record.
    """
    unstamped_count = 0
    missing_bundle_refs_count = 0
    pending: List[ProductUpdateRecord] = []
    for doc in collections_docs:
        try:
            record = records_by_collection_lidvid[PdsLidVid.from_string(doc["_source"]["lidvid"])]
        except (ValueError, KeyError):
            continue  # already logged when the records were instantiated

        stamped = str(doc["_source"].get(SWEEPERS_ANCESTRY_VERSION_METADATA_KEY)) == str(SWEEPERS_ANCESTRY_VERSION)
        existing_refs = set(coerce_list_type(doc["_source"].get(ANCESTRY_REFS_METADATA_KEY, [])))
        desired_refs = {str(ref) for ref in record.direct_ancestor_refs}

        if not stamped:
            unstamped_count += 1
            pending.append(record)
        elif not desired_refs.issubset(existing_refs):
            missing_bundle_refs_count += 1
            log.info(
                limit_log_length(
                    f"Collection {record.product} is missing bundle references "
                    f"{sorted(desired_refs - existing_refs)} - it and its non-aggregate products will be reprocessed"
                )
            )
            pending.append(record)

    log.info(
        limit_log_length(
            f"{len(pending)} collections require ancestry processing ({unstamped_count} not at current version, "
            f"{missing_bundle_refs_count} missing bundle references)"
        )
    )
    return pending


def bundle_update_records_from_docs(docs: Iterable[dict]) -> Iterable[ProductUpdateRecord]:
    """
    Generate ProductUpdateRecords from bundle docs, marking each as skippable if it has already been processed with the
    current version of the ancestry sweeper software.
    """
    for doc in docs:
        try:
            sweeper_version_in_doc = doc["_source"].get(SWEEPERS_ANCESTRY_VERSION_METADATA_KEY, 0)
            skip_write = sweeper_version_in_doc == SWEEPERS_ANCESTRY_VERSION
            yield ProductUpdateRecord(product=PdsLidVid.from_string(doc["_source"]["lidvid"]),
                                      skip_write=skip_write)
        except (ValueError, KeyError) as err:
            log.warning(
                limit_log_length(
                    f'Failed to instantiate ProductUpdateRecord from document in index "{doc.get("_index")}" with id "{doc.get("_id")}" due to {type(err)}: {err}'
                )
            )


def process_collection_ancestries_for_nonaggregates(
        client: OpenSearch,
        bundle_lidvids_by_collection_lidvid: Mapping[PdsLidVid, Set[PdsLidVid]],
) -> Iterator[ProductUpdateRecord]:
    """
    Process each non-up-to-date collection, yielding updates for its descendant nonaggregate products, then an update for the collection itself to mark it as up-to-date.

    Each nonaggregate product is linked to the collection and to every bundle which references that collection
    (NASA-PDS/registry-sweepers#271).

    :param bundle_lidvids_by_collection_lidvid: the collections to process, mapped onto the LIDVIDs of the bundles
        which reference them, as produced by process_collection_bundle_ancestry()
    """

    # iterate over collections (and their member nonaggregate products) which require ancestry updates
    # TODO: add orphan processing step. not sure if it belongs here or as a separate step after ancestry has completed - edunn 20251112

    for collection_lidvid, bundle_lidvids in bundle_lidvids_by_collection_lidvid.items():
        collection_nonaggregate_refs = query_for_collection_nonaggregate_refs(client, collection_lidvid)
        nonaggregate_ancestor_refs = [collection_lidvid, *bundle_lidvids]

        for nonaggregate_lidvid in collection_nonaggregate_refs:
            nonagg_update_record = ProductUpdateRecord(product=nonaggregate_lidvid,
                                                       direct_ancestor_refs=nonaggregate_ancestor_refs)
            yield nonagg_update_record

        # finally, collection can be updated to mark it as complete
        collection_complete_update_record = ProductUpdateRecord(collection_lidvid)
        collection_complete_update_record.mark_processed()
        yield collection_complete_update_record


def process_orphaned_nonaggregates(
        client: OpenSearch,
        bundle_lidvids_by_collection_lidvid: Mapping[PdsLidVid, Set[PdsLidVid]],
        batch_size: int = 1000,
) -> Iterator[ProductUpdateRecord]:
    """
    Yield updates linking each non-aggregate product not at the current ancestry version to every collection in the
    registry whose refs list it, and to those collections' bundles (NASA-PDS/registry-sweepers#298).

    This reaches products which the collection pass cannot: those loaded, listed or overwritten after their collection
    was processed. Products listed by no collection in the registry are left unprocessed (no update is yielded), and
    counted in the log.

    N.B. a refs document listing a product under a collection which is not in the registry is ignored. This relies on
    Harvest never writing refs for a collection before loading the collection itself (assumption noted on #298).

    :param bundle_lidvids_by_collection_lidvid: every collection in the registry, mapped onto the LIDVIDs of the bundles
        which reference it, as produced by process_collection_bundle_ancestry()
    """
    known_collections_by_str = {str(lidvid): lidvid for lidvid in bundle_lidvids_by_collection_lidvid}
    found_count = 0
    repaired_count = 0
    unlisted_count = 0

    orphan_lidvids = (doc["_source"]["lidvid"] for doc in query_for_unprocessed_nonaggregates(client))
    for batch in batched(orphan_lidvids, batch_size):
        found_count += len(batch)
        collections_by_product = query_for_collections_listing_products(client, batch)

        for product_lidvid_str in batch:
            collection_lidvids = [
                known_collections_by_str[c]
                for c in sorted(collections_by_product.get(product_lidvid_str, set()))
                if c in known_collections_by_str
            ]
            if not collection_lidvids:
                unlisted_count += 1
                continue

            try:
                product_lidvid = PdsLidVid.from_string(product_lidvid_str)
            except ValueError as err:
                log.warning(limit_log_length(f"Skipping orphan with unparseable LIDVID {product_lidvid_str!r}: {err}"))
                continue

            ancestor_refs: Set[PdsProductIdentifier] = set(collection_lidvids)
            for collection_lidvid in collection_lidvids:
                ancestor_refs.update(bundle_lidvids_by_collection_lidvid[collection_lidvid])

            repaired_count += 1
            yield ProductUpdateRecord(product=product_lidvid, direct_ancestor_refs=ancestor_refs)

    log.info(
        limit_log_length(
            f"Orphan repair: {found_count} non-aggregate products not at the current ancestry version, "
            f"{repaired_count} linked to the collections whose refs list them, "
            f"{unlisted_count} not listed by any collection in the registry (left unprocessed)"
        )
    )
