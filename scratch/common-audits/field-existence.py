#!/usr/bin/env python3
"""
Find every document in an OpenSearch Serverless (AOSS) index whose _source
contains a given attribute, whether or not that attribute is indexed.

Two passes over a single Point-in-Time snapshot:

  1. exists(<field>) == true   -> attribute is indexed. Only IDs are fetched
                                  (no _source), unless --verify-indexed.
  2. exists(<field>) == false  -> _source is fetched and inspected by hand.

Categories written to the JSONL report:

  indexed                 - exists query matches
  present_with_value      - real value in _source but NOT indexed
  present_without_value   - key in _source but null / [] / {} / only nulls
                            (excluded with --require-value)
  indexed_not_in_source   - only with --verify-indexed: exists matches but the
                            key is not in _source (e.g. populated via copy_to).
                            Reported, but not counted as having the attribute.

Requirements:  pip install opensearch-py boto3
Usage:         find_docs_with_field.py --endpoint https://abc123.us-east-1.aoss.amazonaws.com
                                       --field alternate_ids [--region us-east-1]
IAM / data access policy needs: aoss:APIAccessAll (IAM) plus
               aoss:ReadDocument and aoss:DescribeIndex on the index.

Exit codes: 0 = completed, 2 = could not be completed reliably.
"""
import argparse
import json
import sys
from urllib.parse import urlparse

import boto3
from opensearchpy import AWSV4SignerAuth, OpenSearch, RequestsHttpConnection
from opensearchpy.exceptions import TransportError

MISSING = object()


# --------------------------------------------------------------------------- #
# _source inspection
# --------------------------------------------------------------------------- #
def get_path(source, path):
    """Value at a dotted path, handling nested objects, literal dotted keys
    ("a.b": ...) and arrays of objects. Returns MISSING if the key is absent."""
    parts = path.split(".")

    def walk(node, i):
        if i == len(parts):
            return node
        if isinstance(node, list):
            found = [r for r in (walk(n, i) for n in node) if r is not MISSING]
            return found if found else MISSING
        if not isinstance(node, dict):
            return MISSING
        for j in range(len(parts), i, -1):  # longest literal key first
            key = ".".join(parts[i:j])
            if key in node:
                r = walk(node[key], j)
                if r is not MISSING:
                    return r
        return MISSING

    return walk(source, 0)


def has_concrete_value(v):
    if v is None:
        return False
    if isinstance(v, list):
        return any(has_concrete_value(x) for x in v)
    if isinstance(v, dict):
        return any(has_concrete_value(x) for x in v.values())
    return True


def classify(value):
    if value is MISSING:
        return "absent"
    return "present_with_value" if has_concrete_value(value) else "present_without_value"


def safe_filename_part(text, max_len=120):
    """Reduce an arbitrary field name to a portable filename fragment:
    only ASCII letters, digits, '-' and '_' survive; every other run of
    characters (/, :, ., spaces, \\, *, ?, etc.) becomes a single '_'.
    Over-long names are truncated and suffixed with a short hash so that
    distinct fields still map to distinct files."""
    import hashlib
    import re
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", text).strip("_-") or "field"
    if len(cleaned) > max_len:
        digest = hashlib.sha1(text.encode("utf-8")).hexdigest()[:8]
        cleaned = f"{cleaned[:max_len - 9]}_{digest}"
    return cleaned


def find_field_mapping(mappings, path):
    node = mappings
    for part in path.split("."):
        props = node.get("properties", {})
        if part not in props:
            return None
        node = props[part]
    return node


# --------------------------------------------------------------------------- #
# Client
# --------------------------------------------------------------------------- #
def build_client(endpoint, region, timeout):
    if "://" not in endpoint:
        endpoint = "https://" + endpoint
    host = urlparse(endpoint).hostname
    if not host:
        sys.exit(f"Could not parse a hostname from --endpoint {endpoint!r}")
    if not region:
        # <collection-id>.<region>.aoss.amazonaws.com
        labels = host.split(".")
        if len(labels) < 4 or labels[2] != "aoss":
            sys.exit(f"Cannot infer region from {host!r}; pass --region")
        region = labels[1]
    creds = boto3.Session().get_credentials()
    if creds is None:
        sys.exit("No AWS credentials found (is the instance profile attached?)")
    return OpenSearch(
        hosts=[{"host": host, "port": 443}],
        http_auth=AWSV4SignerAuth(creds, region, "aoss"),
        use_ssl=True,
        verify_certs=True,
        connection_class=RequestsHttpConnection,
        timeout=timeout,
        max_retries=5,
        retry_on_timeout=True,
        retry_on_status=(429, 502, 503, 504),
        pool_maxsize=4,
    )


def req(client, method, path, body=None, params=None):
    return client.transport.perform_request(method, path, body=body, params=params)


# --------------------------------------------------------------------------- #
# Paging (PIT + search_after, falling back to plain search_after)
# --------------------------------------------------------------------------- #
class Pager:
    def __init__(self, client, index, sort_field, page_size, use_pit):
        self.client, self.index = client, index
        self.sort_field, self.page_size = sort_field, page_size
        self.pit_id = None
        if use_pit:
            try:
                self.pit_id = req(client, "POST", f"/{index}/_search/point_in_time",
                                  params={"keep_alive": "5m"})["pit_id"]
            except TransportError as e:
                print(f"WARNING: PIT unavailable ({e.status_code}); paging without a "
                      "consistent snapshot. Concurrent writes may skew results.\n")

    def scan(self, query, fetch_source, stats):
        """Yield hits for `query`. Sets stats['total'] to the exact hit count
        reported on the first page (consistent with the PIT, if one is used)."""
        search_after = None
        first = True
        while True:
            body = {
                "size": self.page_size,
                "query": query,
                "sort": [{self.sort_field: "asc"}],
                "_source": fetch_source,
                "track_total_hits": first,
            }
            if search_after is not None:
                body["search_after"] = search_after
            if self.pit_id:
                body["pit"] = {"id": self.pit_id, "keep_alive": "5m"}
                resp = req(self.client, "POST", "/_search", body=body)
                self.pit_id = resp.get("pit_id", self.pit_id)
            else:
                resp = req(self.client, "POST", f"/{self.index}/_search", body=body)
            if first:
                stats["total"] = resp["hits"]["total"]["value"]
                first = False
            hits = resp["hits"]["hits"]
            if not hits:
                return
            yield from hits
            search_after = hits[-1]["sort"]

    def close(self):
        if self.pit_id:
            try:
                req(self.client, "DELETE", "/_search/point_in_time",
                    body={"pit_id": [self.pit_id]})
            except TransportError:
                pass


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--endpoint", required=True,
                    help="AOSS collection endpoint, e.g. https://abc123.us-east-1.aoss.amazonaws.com")
    ap.add_argument("--region", default=None,
                    help="AWS region for SigV4 signing (default: parsed from --endpoint)")
    ap.add_argument("--index", default="atm-registry")
    ap.add_argument("--field", required=True, help="Attribute to look for (dotted path ok)")
    ap.add_argument("--require-value", action="store_true",
                    help="Do not count keys whose value is null / [] / {} as having the attribute")
    ap.add_argument("--verify-indexed", action="store_true",
                    help="Also fetch _source for indexed docs to confirm the key is really "
                         "in _source (catches copy_to targets; much more data transferred)")
    ap.add_argument("--page-size", type=int, default=500)
    ap.add_argument("--sort-field", default="_id",
                    help="Unique, sortable field for search_after paging (default _id). "
                         "If AOSS rejects sorting on _id, pass a unique keyword field.")
    ap.add_argument("--output", default=None,
                    help="JSONL report path (default: docs_with_<field>.jsonl)")
    ap.add_argument("--no-pit", action="store_true", help="Skip Point-in-Time")
    ap.add_argument("--timeout", type=int, default=60)
    args = ap.parse_args()
    output = args.output or f"docs_with_{safe_filename_part(args.field)}.jsonl"

    client = build_client(args.endpoint, args.region, args.timeout)

    # ---- mapping report ---------------------------------------------------
    mresp = req(client, "GET", f"/{args.index}/_mapping")
    mappings = next(iter(mresp.values()))["mappings"]
    source_enabled = mappings.get("_source", {}).get("enabled", True) is not False
    field_map = find_field_mapping(mappings, args.field)
    print(f"Index:            {args.index}")
    print(f"Root dynamic:     {mappings.get('dynamic', 'true (default)')}")
    print(f"Mapping of field: {json.dumps(field_map) if field_map else 'NOT MAPPED'}")
    if not source_enabled:
        print("ABORT: _source is disabled; unindexed attributes cannot be detected.")
        return 2

    exists_q = {"exists": {"field": args.field}}
    not_exists_q = {"bool": {"must_not": [exists_q]}}

    counts = {"indexed": 0, "indexed_not_in_source": 0,
              "present_with_value": 0, "present_without_value": 0, "absent": 0}
    seen = set()
    s1, s2 = {}, {}
    pager = Pager(client, args.index, args.sort_field, args.page_size, not args.no_pit)
    try:
        with open(output, "w") as out:
            # ---- pass 1: indexed ------------------------------------------
            for h in pager.scan(exists_q, args.verify_indexed, s1):
                if h["_id"] in seen:
                    continue
                seen.add(h["_id"])
                rec = {"_id": h["_id"], "category": "indexed"}
                if args.verify_indexed and \
                        get_path(h.get("_source", {}), args.field) is MISSING:
                    # Written to the report for visibility, but not counted as
                    # "having the attribute": the key is not in the document.
                    rec["category"] = "indexed_not_in_source"
                counts[rec["category"]] += 1
                out.write(json.dumps(rec) + "\n")
                print(f"\rPass 1 (indexed): {len(seen)}/{s1.get('total', '?')}",
                      end="", file=sys.stderr)
            print(file=sys.stderr)

            # ---- pass 2: not indexed, inspect _source ---------------------
            n1 = len(seen)
            for h in pager.scan(not_exists_q, True, s2):
                if h["_id"] in seen:
                    continue
                seen.add(h["_id"])
                if "_source" not in h:
                    print(f"\nABORT: no _source returned for {h['_id']}")
                    return 2
                value = get_path(h["_source"], args.field)
                cat = classify(value)
                counts[cat] += 1
                if cat == "absent":
                    continue
                if cat == "present_without_value" and args.require_value:
                    continue
                out.write(json.dumps({"_id": h["_id"], "category": cat,
                                      "value": json.dumps(value)[:500]}) + "\n")
                print(f"\rPass 2 (not indexed): {len(seen) - n1}/{s2.get('total', '?')}",
                      end="", file=sys.stderr)
            print(file=sys.stderr)
    finally:
        pager.close()

    # ---- summary ----------------------------------------------------------
    found = (counts["indexed"] + counts["present_with_value"]
             + counts["present_without_value"] * (not args.require_value))
    print(f"\nDocuments with attribute '{args.field}': {found}")
    print(f"  indexed:                            {counts['indexed']}")
    if args.verify_indexed:
        print(f"  (not counted) indexed_not_in_source: {counts['indexed_not_in_source']}")
    print(f"  present_with_value (UNINDEXED):     {counts['present_with_value']}")
    label = "excluded" if args.require_value else "included"
    print(f"  present_without_value ({label}):    {counts['present_without_value']}")
    print(f"Documents without it:                 {counts['absent']}")
    print(f"Details written to {output}")

    expected = s1.get("total", 0) + s2.get("total", 0)
    if len(seen) != expected:
        print(f"\nWARNING: scanned {len(seen)} docs but the queries reported {expected}. "
              "The index changed during the scan or paging was incomplete; re-run.")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
