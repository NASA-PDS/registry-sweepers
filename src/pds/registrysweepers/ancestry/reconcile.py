"""
Count-based reconciliation of collection membership (NASA-PDS/registry-sweepers#308).

A separate, non-default sweeper ("ancestry-reconcile"), intended for a slower cadence than the ancestry sweeper: its
comparison step costs a pass over every collection whatever the amount of work, so it is kept off the routine run.

For each collection in the registry, the number of products its registry-refs documents list (the sum of their
batch_size) is compared with the number of non-aggregate products carrying its LIDVID in ancestor_refs (one term count
per collection - only non-aggregate products carry collection LIDVIDs):
  - refs count > registry count: incomplete - the collection's refs are read, and each listed product which exists but
    lacks the collection is linked to it and to its bundles. Listed products which are not in the registry are skipped
    and never stamped.
  - equal: complete - nothing is read.
  - registry count > refs count: reported, not modified.

This catches products which the ancestry sweeper's collection pass and orphan repair cannot: those carrying the current
ancestry stamp but missing one of the collections listing them, e.g. a product shared by collection versions and
overwritten by Harvest when the newer version was loaded (#270), or refs batches written after their collection was
processed. Reporting is log-only.
"""
import logging
from itertools import batched
from typing import Dict
from typing import Iterable
from typing import Iterator
from typing import List
from typing import Mapping
from typing import Optional
from typing import Set
from typing import Union

from opensearchpy import OpenSearch
from pds.registrysweepers.ancestry.constants import ANCESTRY_REFS_METADATA_KEY
from pds.registrysweepers.ancestry.generation import get_bundle_lidvids_by_collection_lidvid
from pds.registrysweepers.ancestry.productupdaterecord import ProductUpdateRecord
from pds.registrysweepers.ancestry.queries import query_for_collection_nonaggregate_refs
from pds.registrysweepers.ancestry.utils import update_from_record
from pds.registrysweepers.ancestry.versioning import SWEEPERS_ANCESTRY_VERSION_METADATA_KEY
from pds.registrysweepers.utils import configure_logging
from pds.registrysweepers.utils import parse_args
from pds.registrysweepers.utils.db import write_updated_docs
from pds.registrysweepers.utils.db.client import get_userpass_opensearch_client
from pds.registrysweepers.utils.db.indexing import ensure_index_mapping
from pds.registrysweepers.utils.db.multitenancy import resolve_multitenant_index_name
from pds.registrysweepers.utils.misc import limit_log_length
from pds.registrysweepers.utils.productidentifiers.pdslidvid import PdsLidVid
from pds.registrysweepers.utils.productidentifiers.pdsproductidentifier import PdsProductIdentifier
from retry import retry

log = logging.getLogger(__name__)

COMPOSITE_PAGE_SIZE = 1000
MSEARCH_BATCH_SIZE = 500
PRODUCT_BATCH_SIZE = 1000


def run(
        client: OpenSearch,
        log_filepath: Union[str, None] = None,
        log_level: int = logging.INFO,
):
    configure_logging(filepath=log_filepath, log_level=log_level)
    log.info("Starting ancestry reconciliation (collection membership counts)...")

    registry_index_name = resolve_multitenant_index_name(client, "registry")
    refs_index_name = resolve_multitenant_index_name(client, "registry-refs")
    for metadata_key in [ANCESTRY_REFS_METADATA_KEY, SWEEPERS_ANCESTRY_VERSION_METADATA_KEY]:
        ensure_index_mapping(client, registry_index_name, metadata_key, "keyword")

    bundle_lidvids_by_collection_lidvid = get_bundle_lidvids_by_collection_lidvid(client)
    collections_by_str = {str(lidvid): lidvid for lidvid in bundle_lidvids_by_collection_lidvid}

    refs_counts, collections_without_batch_size = get_refs_counts_by_collection(client, refs_index_name)
    absent_from_registry = sorted(c for c in refs_counts if c not in collections_by_str)
    compared = sorted(c for c in refs_counts if c in collections_by_str)
    registry_counts = get_registry_counts_by_collection(client, registry_index_name, compared)

    incomplete: List[str] = []
    registry_exceeds: List[str] = []
    complete_count = 0
    for collection in compared:
        refs_count, registry_count = refs_counts[collection], registry_counts[collection]
        if collection in collections_without_batch_size:
            log.warning(
                limit_log_length(
                    f"Collection {collection} has registry-refs documents without batch_size - its membership will be "
                    f"checked by reading its refs"
                )
            )
            incomplete.append(collection)
        elif refs_count > registry_count:
            log.info(
                limit_log_length(
                    f"Collection {collection} is incomplete: {refs_count} refs entries, {registry_count} linked "
                    f"products (difference {refs_count - registry_count})"
                )
            )
            incomplete.append(collection)
        elif registry_count > refs_count:
            registry_exceeds.append(collection)
        else:
            complete_count += 1

    log.info(
        limit_log_length(
            f"Ancestry reconciliation: compared {len(compared)} collections - {complete_count} complete, "
            f"{len(incomplete)} incomplete, {len(registry_exceeds)} with more linked products than refs entries"
        )
    )
    if registry_exceeds:
        log.info(
            limit_log_length(
                f"{len(registry_exceeds)} collections have more linked products than refs entries (not modified): "
                + ", ".join(f"{c} (refs {refs_counts[c]}, registry {registry_counts[c]})" for c in registry_exceeds)
            )
        )
    if absent_from_registry:
        log.info(
            limit_log_length(
                f"{len(absent_from_registry)} collections are listed in registry-refs but not in the registry "
                f"(skipped): {', '.join(absent_from_registry)}"
            )
        )

    unresolved: Dict[str, int] = {}
    records = repair_incomplete_collections(
        client,
        registry_index_name,
        [collections_by_str[c] for c in incomplete],
        bundle_lidvids_by_collection_lidvid,
        unresolved,
    )
    write_updated_docs(
        client,
        (update_from_record(record) for record in records),
        index_name=registry_index_name,
        defer_on_missing_document=False,
    )
    client.indices.refresh(index=registry_index_name)

    if unresolved:
        log.info(
            limit_log_length(
                f"{len(unresolved)} collections list products which are not in the registry (unresolved refs): "
                + ", ".join(f"{c} ({n} products)" for c, n in sorted(unresolved.items()))
            )
        )

    log.info("Ancestry reconciliation complete!")


@retry(tries=6, delay=15, backoff=2, logger=log)
def _search(client: OpenSearch, index_name: str, body: Dict) -> Dict:
    return client.search(index=index_name, body=body, request_timeout=60)


def get_refs_counts_by_collection(client: OpenSearch, refs_index_name: str) -> tuple[Dict[str, int], Set[str]]:
    """
    Return the number of products listed by each collection's registry-refs documents (the sum of their batch_size,
    which Harvest sets to the number of products in each batch), and the set of collections with any refs document
    lacking batch_size.

    Reads one value per refs document, rather than one per listed product.
    """
    counts: Dict[str, int] = {}
    without_batch_size: Set[str] = set()
    after_key: Optional[Dict] = None
    while True:
        composite: Dict = {
            "size": COMPOSITE_PAGE_SIZE,
            "sources": [{"collection": {"terms": {"field": "collection_lidvid"}}}],
        }
        if after_key is not None:
            composite["after"] = after_key
        body = {
            "size": 0,
            "aggs": {
                "by_collection": {
                    "composite": composite,
                    "aggs": {
                        "listed": {"sum": {"field": "batch_size"}},
                        "without_batch_size": {"missing": {"field": "batch_size"}},
                    },
                }
            },
        }
        agg = _search(client, refs_index_name, body)["aggregations"]["by_collection"]
        for bucket in agg["buckets"]:
            collection = bucket["key"]["collection"]
            counts[collection] = int(bucket["listed"]["value"])
            if bucket["without_batch_size"]["doc_count"] > 0:
                without_batch_size.add(collection)

        after_key = agg.get("after_key")
        if not agg["buckets"] or after_key is None:
            break

    return counts, without_batch_size


@retry(tries=6, delay=15, backoff=2, logger=log)
def _msearch(client: OpenSearch, body: List[Dict]) -> Dict:
    return client.msearch(body=body, request_timeout=120)


def get_registry_counts_by_collection(
        client: OpenSearch, registry_index_name: str, collection_lidvids: Iterable[str]
) -> Dict[str, int]:
    """
    Return, for each collection LIDVID, the number of registry documents carrying it in ancestor_refs. Only
    non-aggregate products carry collection LIDVIDs, so no product_class filter is needed: each count is a single term
    lookup rather than a scan.
    """
    counts: Dict[str, int] = {}
    for batch in batched(collection_lidvids, MSEARCH_BATCH_SIZE):
        body: List[Dict] = []
        for collection in batch:
            body.append({"index": registry_index_name})
            body.append({"size": 0, "track_total_hits": True,
                         "query": {"term": {ANCESTRY_REFS_METADATA_KEY: collection}}})
        responses = _msearch(client, body)["responses"]
        for collection, response in zip(batch, responses):
            if "error" in response:
                raise RuntimeError(f"Failed to count products linked to collection {collection}: {response['error']}")
            counts[collection] = response["hits"]["total"]["value"]

    return counts


@retry(tries=6, delay=15, backoff=2, logger=log)
def _mget(client: OpenSearch, index_name: str, ids: List[str]) -> List[Dict]:
    response = client.mget(index=index_name, body={"ids": ids}, _source_includes=[ANCESTRY_REFS_METADATA_KEY])
    return response["docs"]


def repair_incomplete_collections(
        client: OpenSearch,
        registry_index_name: str,
        collection_lidvids: List[PdsLidVid],
        bundle_lidvids_by_collection_lidvid: Mapping[PdsLidVid, Set[PdsLidVid]],
        unresolved_counts_by_collection: Dict[str, int],
) -> Iterator[ProductUpdateRecord]:
    """
    For each incomplete collection, read its refs and yield an update linking each listed product which exists but lacks
    the collection to it and to its bundles. Records each collection's count of listed products absent from the
    registry in unresolved_counts_by_collection, and logs a per-collection summary.
    """
    for collection_lidvid in collection_lidvids:
        collection = str(collection_lidvid)
        ancestor_refs: Set[PdsProductIdentifier] = {collection_lidvid,
                                                    *bundle_lidvids_by_collection_lidvid[collection_lidvid]}
        listed_entries = 0
        distinct_products: Dict[str, None] = {}  # insertion-ordered set
        for product in query_for_collection_nonaggregate_refs(client, collection_lidvid):
            listed_entries += 1
            distinct_products[str(product)] = None

        linked_count = 0
        absent_count = 0
        for batch in batched(distinct_products, PRODUCT_BATCH_SIZE):
            for doc in _mget(client, registry_index_name, list(batch)):
                if not doc.get("found"):
                    absent_count += 1
                    continue
                if collection in doc.get("_source", {}).get(ANCESTRY_REFS_METADATA_KEY, []):
                    continue
                linked_count += 1
                yield ProductUpdateRecord(product=PdsLidVid.from_string(doc["_id"]), direct_ancestor_refs=ancestor_refs)

        duplicate_entries = listed_entries - len(distinct_products)
        details = [f"linked {linked_count} products"]
        if absent_count:
            details.append(f"{absent_count} listed products not in the registry")
            unresolved_counts_by_collection[collection] = absent_count
        if duplicate_entries:
            details.append(f"{duplicate_entries} duplicate refs entries")
        log.info(limit_log_length(f"Collection {collection}: {'; '.join(details)}"))


if __name__ == "__main__":
    cli_description = """
    Reconcile collection membership by count: link products listed in a collection's registry-refs which lack the
    collection in their ancestry metadata. Intended to run on a slower cadence than the ancestry sweeper.
    """

    args = parse_args(description=cli_description)
    client = get_userpass_opensearch_client(
        endpoint_url=args.base_URL, username=args.username, password=args.password, verify_certs=not args.insecure
    )

    run(
        client=client,
        log_level=args.log_level,
        log_filepath=args.log_file,
    )
