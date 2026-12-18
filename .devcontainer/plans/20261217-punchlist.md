# Plan: registry-sweepers punch-list (#312) on `sweepers-punch-list`

## Context

Issue #312 groups the sweeper changes needed so that membership and ancestry are correct for every product, collection and bundle, whatever order Harvest loads or overwrites them in. About 3% of products have broken membership today, which makes the API's `/members` and `/membership` endpoints unpredictable. The work targets `develop` (the structured registry). This branch sits on top of the db-backed test harness (#313/#327).

The draft PRs #302, #303, #304 and #307 are **ignored completely**. Each ticket's acceptance criteria (ACs) are the specification, as interpreted below.

In scope: #294, #271, #301, #305, #298, #270, #308 (code), and #287 (action item only).
Out of scope: #243, #232, #233, #306.

## Decisions already confirmed (round 1–3 Q&A)

- **"A second run writes zero documents"** is checked as: the registry state is unchanged and the bulk items come back as `noop`. The current design is kept: no-op painless updates are sent, with no pre-check of the form "is this already linked?". If I find strong evidence that this is much slower than pre-checking, I raise it with you; I don't change it on my own.
- **No dry-run mode.** It goes to the Deferred list.
- **Field names:** where the tickets say `ops:Provenance/ops:ancestor_refs` and `ops:Provenance/ops:registry_sweepers_ancestry_version`, read the develop keys `ops:Registry_Sweepers.ops:ancestor_refs` (`ANCESTRY_REFS_METADATA_KEY`) and `SWEEPERS_ANCESTRY_VERSION_METADATA_KEY`.
- **Version bump:** one bump only, 8→9, in the first stage that changes output (Stage 2). No further bumps on this branch.
- **#271:** implement as written, including the rewrite of products when a bundle arrives late. Post a cost warning on #271 (draft below).
- **#301 / #305 reconciliation:** every run computes the desired bundle refs for **all** collections from **all** bundles, whatever their stamp. A collection whose existing `ancestor_refs` lack any desired ref ("missing refs only", a subset test) is reprocessed: the collection and all of its non-aggregates get Updates. Updates stay append-only.
- **#305:** planned now, using the interpretation in your issue comment:
  - A collection pinned by LIDVID links only that version.
  - A LID with no matching LIDVID pin links all versions.
  - Wrong legacy refs are removed by a one-time null-out, which is an operational action item, not code.
  - The N.B.2 case (a collection *losing* a bundle ref) is not supported.
- **#298 / #270:** add a new orphan-repair pass after the deferred-update merge (details in Stage 5).
- **Production-only ACs** go in a manual verification checklist. Local functional stand-ins (real DB, no API mocks) are added wherever an AC can be reproduced locally.

## Per-stage protocol (applies to every stage below)

1. **Confirm the interpretation.** Restate the stage's ACs as I read them, plus any vague points, and wait for your **explicit approval** before writing code.
2. **Pre-stage regression run:**
   ```
   TEST_OPENSEARCH_URL=http://opensearch:9200 pytest -m db
   pytest -m "not db"
   ```
   Any failure is raised with you and resolved before the stage starts.
3. **Write tests first.** Add db-backed tests in `tests/pds/registrysweepers/ancestry/db/`, one or more per AC, named after the issue (e.g. `test_i271_*`). Build them with `tests/support/builders.py` (`ProductDocumentBuilder`, `CollectionRefsBuilder`) and seed `_source` with dotted top-level keys.
4. Implement the change.
5. **Post-stage regression run** (same commands as step 2). Failures, **including syrupy snapshot diffs**, are reviewed with you. I never run `--snapshot-update` without your approval of the diff.
6. Offer a commit for the stage. I commit only when you say so.

## Stages

### Stage 0: Baseline
Run both test suites on a clean HEAD and record the result. Any failure is raised before Stage 1.

### Stage 1: #294 (single buffered update not flushed)
- **Finding:** the fix is already on this branch, from the harness work. `write_updated_docs` in `src/pds/registrysweepers/utils/db/__init__.py` now guards the final flush with `if bulk_updates_buffer:` and logs `len(bulk_updates_buffer) // 2`.
- **Remaining work:** regression tests for all five ACs. They run against the real DB, with a spy that wraps `client.bulk` to count calls and their contents:
  - one update;
  - one update plus N skipped updates;
  - all updates skipped → no `bulk` call;
  - 3 updates with `bulk_chunk_max_update_count=2` → 2 calls, of 2 then 1;
  - the "remaining" log count, checked with `caplog`.
- **Flag:** the ACs say "client.bulk called" (mock-style). I'll spy on a real client rather than mock it, consistent with the harness direction.

### Stage 2: #271 (bundles propagated to non-aggregates) + version bump 8→9
- `generation.py`: during the collection pass, each non-aggregate's `ProductUpdateRecord` gets the collection LIDVID **plus** the collection's bundle refs (LIDVIDs; LIDs are implied by `direct_ancestor_refs`). Today `process_collection_ancestries_for_nonaggregates` builds `direct_ancestor_refs=[collection_lidvid]` and nothing more.
- The bundle mapping is computed once per run and shared by both phases. Stage 3 grows it into the all-collections reconciliation map.
- Set `SWEEPERS_ANCESTRY_VERSION = 9` in `ancestry/versioning.py`.
- **Check:** `query_for_collection_nonaggregate_refs` filters refs docs with `must_not current version`. Confirm that refs docs are never stamped. The TODO in `main.py` says it "appears not". If they are stamped, reprocessing a stamped collection (Stages 3 and 4) would read no refs. Report what I find before relying on it.
- **Post to #271** (after your approval of the text): a warning that the late-bundle rewrite makes some bundle harvests very expensive. For example, a "universal" bundle that references its collections by LID: each new version of it writes every non-aggregate in every version of every collection, every time.
- **Expected snapshot changes:** products now carry bundle refs. Each changed snapshot is reviewed with you.

### Stage 3: #301 (bundle loaded after its collection) via per-run reconciliation
- **Restructure `process_collection_bundle_ancestry`:**
  - Query **all** collections, with their current `ancestor_refs`.
  - Query all bundles.
  - Build `desired_bundle_refs[collection_lidvid]` from every bundle.
- **Pending collections** = those not at the current stamp, plus those whose existing refs are not a superset of their desired refs. Every pending collection gets a collection Update, and its non-aggregates get Updates through the Stage 2 path (collection LIDVID plus desired bundle refs).
- `query_for_pending_collections` / `process_collection_ancestries_for_nonaggregates` take this computed set, so they stop querying stamp-only.
- A bundle that references a collection missing from the registry is skipped with a log message, and nothing is written for the missing collection.
- **Required extra step (you asked for it):** compare the ticket assumptions with current code and tests. Examples:
  - Bundles are already queried without a stamp filter.
  - The "No versions of collection … skipping" path.
  - `test_lid_ref_resolves_to_all_collection_versions` / `test_multiple_collection_versions` semantics.
  - Whether the #284 behaviour still holds.

  Report mismatches before implementing.
- **Local stand-in:** a fixture with 30 collections and a LID-referencing bundle loaded after them. All 30 collections, and their products, get the bundle.

### Stage 4: #305 (LIDVID-pinned collection refs)
- Bundle queries also read `ref_lidvid_collection` (`queries.py` `_source`). When the mapping is computed:
  - A pinned LIDVID links only that version.
  - A `ref_lid_collection` entry links all versions **only if** no `ref_lidvid_collection` entry pins that LID.
  - A pinned version not in the registry is skipped with a log message, with no fallback to other versions.
- **Pre-code check (you asked for it):** compare with the current `PdsProductIdentifierFactory` handling, since `ref_lid_collection` can already parse a LIDVID. Also compare with `ProductDocumentBuilder` in the existing tests (it doesn't derive the LID into `ref_lid_collection` the way Harvest does). Flag mismatches.
- **Out of code scope:** the AC "remove a stale bundle from a non-pinned version". It is met by the operational null-out (action item), followed by a fresh run. The test reproduces that flow: clear the refs and stamps, run, assert.

### Stage 5: #298 (products listed by an already-processed collection)
- **New orphan-repair pass** in `ancestry/main.py`, extracted into its own function. It runs after the deferred-update merge.
  - Select non-aggregate products whose stamp is not current. Paged `search_after`; the query is reused or adapted from `_orphaned_docs_query`, restricted to `ProductClass.NON_AGGREGATE`.
  - For each batch, run a `terms` query on registry-refs `product_lidvid` to find every listing collection.
  - Emit `ProductUpdateRecord`s that carry those collection LIDVIDs plus their desired bundle refs (from the Stage 3 map), and write them with `convert_records_to_updates` → `write_updated_docs`.
  - Products listed in no refs doc are left unstamped, and their count is logged.
- Check the mapping in `tests/resources/mappings/registry-refs.json`: `product_lidvid` must be keyword-searchable.
- **Dry-run AC:** deferred (see Deferred items).

### Stage 6: #270 (shared product overwritten by Harvest)
- Expected to be covered by Stage 5: an overwritten P::v1 has no stamp, so the reverse lookup finds C::v1, C::v2 and C::v3.
- This stage adds AC-specific tests: two- and three-version shared products, and a second run that is a no-op. If any test fails, it is fixed here.

### Stage 7: #308 (partial ancestry, count-based reconciliation, "phase 2")
Runs after Stage 5's pass and always writes, since there is no dry run.

- **Refs side:** a paged composite aggregation over registry-refs, grouped by `collection_lidvid`, counting products.
- **Registry side:** a paged composite aggregation over `ANCESTRY_REFS_METADATA_KEY` on non-aggregates. Only buckets containing `::` are kept; bundle-LIDVID buckets are ignored because they are absent from the refs side.
- **Comparison:**
  - refs count > registry count → incomplete, repair.
  - equal → nothing is read.
  - registry count > refs count → logged/reported only.
- **Repair:** read the incomplete collection's refs. Run batched `terms` on product LIDVIDs with `must_not` on the collection LIDVID. Append the collection plus its bundle refs through the existing path, with **`defer_on_missing_document=False`**, so missing products are neither deferred nor stamped. Collections with unresolved refs are listed in the log.
- **Vague points, raised at the stage start:**
  - Duplicate `product_lidvid` across refs batch docs would inflate a value count and leave a collection "incomplete" forever. Should the count be distinct, and how? Cardinality is approximate.
  - "Report" here means log output.
- **AOSS parity AC:** manual verification only.

### Stage 8: #287 (no code; action item)
See Action items.

## Action items for you (outside the code stages)

1. **#287:** run release tag **v1.7.4** (2026-11-03; the last release before commit 01e3f30 deprecated repairkit; repairkit v4, with the `archive_status` exclusion removed) against PSA from the deploy EC2, **repairkit only**.
   - v1.7.4's driver does not offer repairkit through `--only`. Use the module entry point: `python -m pds.registrysweepers.repairkit -b <URL> [-u/-p] [--insecure] -L INFO`.
   - That entry point uses username/password auth; confirm it suits PSA.
   - Each run processes at most 20,000 docs (`limit=update_max_chunk_size`), so repeat until no v<4 docs remain.
   - v1.7.4 still has the #294 bug: a run with exactly **one** remaining doc never writes it. If one doc remains, handle it by hand.
   - Then record the cause and schedule on #287, as its AC requires.
2. **Null-out before deployment** (#305 removal): clear `ancestor_refs` and the ancestry stamp across each registry before the v9 sweeper first runs. This is an operational step, for example `update_by_query`.
3. **#305:** follow up with @jordanpadams on questions 1 and 2 of your comment. The plan proceeds on your interpretation.
4. Approve and post the #271 cost warning (drafted in Stage 2).

## Deferred items (after the punch-list)
- Dry-run / report-only mode for the repair passes (#298, #308).
- #305 N.B.2: removing a bundle ref when a collection loses a bundle (not supported; the fallback is a full null-out).
- Whether refs docs should carry or be filtered on an ancestry stamp (the TODO in `ancestry/main.py`; depends on the Stage 2 check).
- Out-of-scope tickets: #243, #232, #233, #306.

## Manual verification checklist (production / registry copy)
- `audit_unprocessed_products.py --check` (NASA-PDS/registry#613) reports nothing under `reloaded_after_collection` / `stale_stamp` on IMG, SBNUMD and SBNPSI.
- `/members` and `/membership` are complete and correct for sampled products, collections and bundles. This includes the #305 bundles (`urn:nasa:pds:mess-rs-raw::1.0`, etc.) and the 30 IMG `lro-l-lroc-2-edr` collections once their bundle is loaded.
- #308 comparison results match between AOSS and standard OpenSearch.
- The PSA product from #287 returns HTTP 200 for PDS4 XML and JSON. A query for non-array `archive_status` returns 0 on every registry/tenant.

## Critical files
- `src/pds/registrysweepers/ancestry/generation.py`: bundle mapping, reconciliation, non-aggregate records
- `src/pds/registrysweepers/ancestry/queries.py`: all-collections query, `ref_lidvid_collection`, orphan/refs reverse lookup, composite aggregations
- `src/pds/registrysweepers/ancestry/main.py`: orphan-repair pass, phase 2, pass ordering
- `src/pds/registrysweepers/ancestry/versioning.py`: 8→9
- Reused as-is: `ProductUpdateRecord`, `update_from_record` (`ancestry/utils.py`), `write_updated_docs`, `query_registry_db_with_search_after`, `ensure_index_has_mapping`
- Tests: `tests/pds/registrysweepers/ancestry/db/test_ancestry.py` (or new `test_i<NNN>.py` files alongside), `tests/support/builders.py`

## Verification
- After every stage, `pytest -m db` (against `TEST_OPENSEARCH_URL=http://opensearch:9200`, or testcontainers) and `pytest -m "not db"` pass, and snapshot diffs are approved.
- Every locally reproducible AC has at least one named db-backed test.
- The driver smoke test (`tests/pds/registrysweepers/test_driver_smoke.py`) runs the default sweepers end to end.
- Production ACs: the manual checklist above.
