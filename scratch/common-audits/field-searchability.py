#!/usr/bin/env python3
"""
Audit an OpenSearch Serverless (AOSS) index for documents that the `exists`
query reports as lacking a field, but whose _source actually contains it.

For every document matching  bool.must_not.exists(<field>)  the script fetches
_source and classifies the document as:

  absent                 - field truly not in _source              (OK)
  present_without_value  - field in _source but null / [] / {} /
                           only nulls; `exists` is correctly false   (REVIEW)
  present_with_value     - field holds a real value that was NOT
                           indexed (e.g. written before the field
                           was mapped, ignore_above, malformed)      (PROBLEM)

Requirements:  pip install opensearch-py boto3
Usage:         audit_alternate_ids.py --endpoint https://abc123.us-east-1.aoss.amazonaws.com
                                      [--region us-east-1]
               (--region is parsed from the endpoint hostname if omitted)
IAM / data access policy needs: aoss:APIAccessAll (IAM) plus
               aoss:ReadDocument and aoss:DescribeIndex on the index.

Exit codes: 0 = no unindexed values found, 1 = problems found,
            2 = audit could not be completed reliably.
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


def iter_strings(v):
    if isinstance(v, str):
        yield v
    elif isinstance(v, list):
        for x in v:
            yield from iter_strings(x)
    elif isinstance(v, dict):
        for x in v.values():
            yield from iter_strings(x)


# --------------------------------------------------------------------------- #
# Mapping inspection
# --------------------------------------------------------------------------- #
def find_field_mapping(mappings, path):
    node = mappings
    for part in path.split("."):
        props = node.get("properties", {})
        if part not in props:
            return None
        node = props[part]
    return node


def likely_cause(field_map, value):
    if field_map is None:
        return "field not in mapping (dynamic:false or dynamic mapping disabled)"
    if field_map.get("index") is False:
        return "mapping has index:false"
    limit = field_map.get("ignore_above")
    if limit is None:
        kw = field_map.get("fields", {}).get("keyword", {})
        limit = kw.get("ignore_above") if field_map.get("type") == "keyword" else None
    if limit is not None and any(len(s) > limit for s in iter_strings(value)):
        return f"value longer than ignore_above={limit}"
    if field_map.get("ignore_malformed"):
        return "possibly malformed for type (ignore_malformed=true)"
    return "likely indexed before the field was mapped (needs re-index)"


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
    ap.add_argument("--field", default="alternate_ids")
    ap.add_argument("--page-size", type=int, default=500)
    ap.add_argument("--sort-field", default="_id",
                    help="Unique, sortable field for search_after paging (default _id). "
                         "If AOSS rejects sorting on _id, pass a unique keyword field.")
    ap.add_argument("--output", default="alternate_ids_audit.jsonl",
                    help="JSONL report of every non-'absent' document")
    ap.add_argument("--no-pit", action="store_true", help="Skip Point-in-Time")
    ap.add_argument("--timeout", type=int, default=60)
    args = ap.parse_args()

    client = build_client(args.endpoint, args.region, args.timeout)

    # ---- mapping report ---------------------------------------------------
    mresp = req(client, "GET", f"/{args.index}/_mapping")
    mappings = next(iter(mresp.values()))["mappings"]
    if mappings.get("_source", {}).get("enabled", True) is False:
        print("ABORT: _source is disabled; unindexed values cannot be recovered.")
        return 2
    field_map = find_field_mapping(mappings, args.field)
    print(f"Index:            {args.index}")
    print(f"Root dynamic:     {mappings.get('dynamic', 'true (default)')}")
    print(f"Mapping of field: {json.dumps(field_map) if field_map else 'NOT MAPPED'}")

    query = {"bool": {"must_not": [{"exists": {"field": args.field}}]}}
    expected = req(client, "POST", f"/{args.index}/_count", body={"query": query})["count"]
    total = req(client, "POST", f"/{args.index}/_count", body={"query": {"match_all": {}}})["count"]
    print(f"Docs total:       {total}")
    print(f"Docs where exists({args.field}) is false: {expected}\n")

    # ---- paging -----------------------------------------------------------
    pit_id = None
    if not args.no_pit:
        try:
            pit_id = req(client, "POST", f"/{args.index}/_search/point_in_time",
                         params={"keep_alive": "5m"})["pit_id"]
        except TransportError as e:
            print(f"WARNING: PIT unavailable ({e.status_code}); paging without a "
                  "consistent snapshot. Concurrent writes may skew results.\n")

    counts = {"absent": 0, "present_without_value": 0, "present_with_value": 0}
    causes = {}
    seen = set()
    search_after = None
    try:
        with open(args.output, "w") as out:
            while True:
                body = {
                    "size": args.page_size,
                    "query": query,
                    "sort": [{args.sort_field: "asc"}],
                    "track_total_hits": False,
                }
                if search_after is not None:
                    body["search_after"] = search_after
                if pit_id:
                    body["pit"] = {"id": pit_id, "keep_alive": "5m"}
                    resp = req(client, "POST", "/_search", body=body)
                    pit_id = resp.get("pit_id", pit_id)
                else:
                    resp = req(client, "POST", f"/{args.index}/_search", body=body)

                hits = resp["hits"]["hits"]
                if not hits:
                    break
                for h in hits:
                    if h["_id"] in seen:
                        continue
                    seen.add(h["_id"])
                    if "_source" not in h:
                        print(f"ABORT: no _source returned for {h['_id']}")
                        return 2
                    value = get_path(h["_source"], args.field)
                    cat = classify(value)
                    counts[cat] += 1
                    if cat == "absent":
                        continue
                    rec = {"_id": h["_id"], "category": cat,
                           "value": json.dumps(value)[:500]}
                    if cat == "present_with_value":
                        rec["likely_cause"] = likely_cause(field_map, value)
                        causes[rec["likely_cause"]] = causes.get(rec["likely_cause"], 0) + 1
                    out.write(json.dumps(rec) + "\n")
                search_after = hits[-1]["sort"]
                print(f"\rScanned {len(seen)}/{expected}", end="", file=sys.stderr)
    finally:
        if pit_id:
            try:
                req(client, "DELETE", "/_search/point_in_time", body={"pit_id": [pit_id]})
            except TransportError:
                pass
    print(file=sys.stderr)

    # ---- summary ----------------------------------------------------------
    print("Results")
    print(f"  absent (truly lacks field):           {counts['absent']}")
    print(f"  present_without_value (null/[]/{{}}):   {counts['present_without_value']}")
    print(f"  present_with_value (UNINDEXED):       {counts['present_with_value']}")
    for cause, n in sorted(causes.items(), key=lambda x: -x[1]):
        print(f"      {n:>8}  {cause}")
    print(f"  Details written to {args.output}")

    if len(seen) != expected:
        print(f"\nWARNING: scanned {len(seen)} docs but _count reported {expected}. "
              "The index changed during the audit or paging was incomplete; re-run.")
        return 2
    return 1 if counts["present_with_value"] else 0


if __name__ == "__main__":
    sys.exit(main())
