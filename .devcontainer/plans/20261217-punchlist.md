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


### Stage 7: #308 (partial ancestry, count-based reconciliation, "phase 2")
**Revised 2026-12-17 (options C + A):** the aggregation approach below costs full scans of every non-aggregate on every run, whatever the amount of work. #308 is instead a separate, non-default sweeper `ancestry-reconcile` (`ancestry/reconcile.py`, `--only ancestry-reconcile`), scheduled on a slower cadence. Refs side = composite sum of `batch_size` per `collection_lidvid` (confirmed in production that `batch_size` is each doc's actual size). Registry side = one term count per collection on `ancestor_refs`, batched via `_msearch`, no `product_class` filter. Refs docs without `batch_size` → the collection is checked by reading its refs (warning). Consequence: #270's single-run case is fixed by the next reconcile run, not the next ancestry run. The original design notes follow for reference.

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

### Stage 7b: #270 (shared product overwritten by Harvest), moved after #308 (decided 2026-12-17)
**Superseded 2026-12-22 by Revision R (below):** #270 is to be closed within one ancestry run, not by `ancestry-reconcile`.
- Stage 5 covers #270 only when the new collection version was processed in an earlier run. In #270's single-run scenario, the main pass stamps P::v1 via the unstamped C::v2, so the orphan pass skips it and C::v1 is lost. #308's count reconciliation catches this (its AC3 is exactly this case).
- Stage 5 adds the single-run test as `xfail` (pointing to #308). This stage removes the `xfail` and adds the three-version case and the second-run no-op.

### Stage 8: #287 (no code; action item)
See Action items.

## Revision R (2026-12-22): #270 and late refs, after review of #328

### Why
@jordanpadams requested changes on #328 (#270 only): #270 is closed by the slow-cadence `ancestry-reconcile` sweeper rather than by the ancestry run. His proposed fix was to run the #298 repair before the collection pass. Assessed 2026-12-22: it fixes #270 in one run, but it leaks deferred updates unless the deferred merge moves too, and it puts every new product through the reverse lookup and a second write. That would roughly double the version-bump run, which can take about a week on a 100M-product node. A prototype was built on branch `i270-orphan-repair-first` to check this; it was discarded on 2026-12-22, along with that branch.

How the gap got through: the reorder was raised during Stage 5 and dismissed in one sentence, on two premises. One was that #308 would catch the case cheaply on every run; the other was that the version-bump cost is a one-off. The #308 premise was disproved about 30 minutes later, when #308 became a separate sweeper, and the dismissal was not reopened. Stage 7b then read #270's AC "one ancestry sweeper run" as "one ancestry run plus one reconcile run", and its tests assert the bug as a precondition. See the decision log below.

### Requirements (edunn, 2026-12-22)
- Correctness first.
- Next: keep the work of a nothing-to-do (**idle**) run low, so the sweepers can run every 30 to 120 minutes.
- The version-bump run is **not** a cheap one-off; its cost must not grow.
- Every assumption about Harvest ordering or behaviour is stated, with whether, when and by whom it was confirmed.

### Gaps addressed
- **G1 (#270):** a product overwritten by Harvest while a new collection version is loaded gets only the new version. The collection pass stamps it, so the #298 repair skips it.
- **G2:** a refs document written after its collection was stamped, listing products that are already stamped. No marker shows the work, so only `ancestry-reconcile` finds it.
- **G3:** products that no refs document of a collection in the registry lists (true orphans, see the glossary) are looked up again on every run.

### Rejected alternatives (2026-12-22)
- **Reorder (Jordan's proposal):** about doubles the version-bump run, and doubles the writes for every new product.
- **Collection pass leaves overwritten products unstamped for the repair:** an extra write per new product, plus a second scan.
- **Group pending collections by LID:** misses products shared across LIDs, reads every version of a LID for each new version, and needs a lot of memory.
- **Status quo:** G1 is fixed only on the reconcile cadence.
- **Harvest preserving sweeper fields (registry-loader#181):** worth pursuing upstream, but it does not close G2.

### Stage R0 (preliminary): glossary and upstream-assumptions register, committed
Goal: give every session in this repository the same vocabulary and the same list of assumptions. The files are loaded automatically.
- **Files (proposed; confirm at stage start):**
  - `docs/glossary.md`: domain terms.
  - `docs/upstream-assumptions.md`: the assumptions register.
  - `.claude/CLAUDE.md` (location decided by edunn 2026-12-22), importing both files (`@../docs/glossary.md`, `@../docs/upstream-assumptions.md`), so Claude Code loads them on every session. It states that the glossary is binding for code, comments, logs, tests, commit messages, PR text and plans.
- **Glossary entry format:**
  - term and its synonyms (preferred vs deprecated);
  - definition;
  - code identifiers and fields that embody it;
  - known confusions;
  - status: agreed (by whom, date) or proposed.
- **Terms named by edunn:** stamped / stamp, orphan, product, non-aggregate, collection, bundle, identifier, LID, LIDVID, versioned X, unversioned X.
- **Other candidates found (to be kept, merged or dropped at the stage):**
  - aggregate product; product class (`product_class`); VID;
  - "version", which has three meanings: the PDS VID, the ancestry software version (stamp value), and "collection version" meaning one LIDVID of a collection LID;
  - current version; version bump; null-out; reprocess;
  - ancestry; ancestor refs (`ops:Registry_Sweepers.ops:ancestor_refs`); direct vs implied (LID) refs;
  - registry index; multitenant / node index names; registry-refs index; refs document; batch (`batch_id`, `batch_size`);
  - lists / listing collection; member / membership; primary vs secondary member;
  - LID reference (`ref_lid_collection`) vs pinned LIDVID reference (`ref_lidvid_collection`);
  - known collection (in the registry index);
  - pending (bundle / collection / refs document); collection pass (main pass); late-member repair (the #298 pass, renamed); deferred update; late-arriving member;
  - unlisted product; incompletely linked product; orphan-checked; processed marker (refs document); full mode;
  - run; idle run; append-only update; no-op update; `skip_write`;
  - overwrite (Harvest) and overwrite mode; reconcile / audit;
  - `ops:` metadata and the `ops:Registry_Sweepers` namespace;
  - "consistent" collection or hierarchy (test wording).
- **Agreed already:** **orphan** = a non-aggregate product for which the collection pass could not or would not build ancestry, because no collection document listing it exists in the registry at query time, for any reason (edunn, 2026-12-22). The **proxy** for it is a product still unstamped after the main pass and the late-member repair have run to completion. The proxy is only valid at that point in a run.
- **Assumptions register:**
  - Format: ID; statement; relied on by (code or stage); status (confirmed / unconfirmed / disproved), with the source and date; consequence if false.
  - Seed entries:

  | ID | Assumption | Status as of 2026-12-22 |
  |---|---|---|
  | U1 | A Harvest overwrite replaces the whole product document, wiping all `ops:Registry_Sweepers.*` fields | Confirmed by edunn 2026-12-22. Observed in the #270 reproduction (comment 2026-09-28) |
  | U2 | registry-refs documents are created wholesale, never updated incrementally | Confirmed by edunn 2026-12-22 |
  | U3 | Refs document ids are deterministic from collection LID, VID and batch number; re-harvest replaces them | Confirmed by edunn 2026-12-22 |
  | U4 | Harvest can run concurrently with the sweepers | Confirmed by edunn 2026-12-22 |
  | U5 | Harvest never writes registry-refs for a collection before the collection document | **Unconfirmed.** Assumed since 2026-12-17 (noted on #298) |
  | U6 | Harvest writes a collection document after all of its non-aggregate documents | **Unconfirmed.** Stated by edunn 2026-12-22, believed to exist to avoid orphaned non-aggregates |
  | U7 | `batch_size` is the number of products in that refs document | Partly verified 2026-12-17: production `en-registry-refs` has 253 documents with values other than 500. No spot check of a document against its listed count is recorded |
  | U8 | Harvest never writes `ops:Registry_Sweepers.*` fields itself | Unverified |
  | U9 | A registry document's `_id` is its LIDVID | Unverified in production; the code and test builders rely on it |
  | U10 | Production `_source` uses literal dotted top-level keys, never nested objects | Verified 2026-11-23 (reindexer bug work) |
  | U11 | Harvest fills `ref_lid_collection` for collections that are also referenced by LIDVID | Unverified (flagged in Stage 4; the test builder does not do this) |
  | U12 | The current sweeper never stamps refs documents; legacy refs carry stamp 1 on SBNPSI | Verified in code 2026-12-18 (Stage 2); the legacy stamp was reported on #298 |
  | U13 | The sweeper may write a marker field to registry-refs | Permitted by edunn 2026-12-22 |
  | U14 | AOSS supports `if_seq_no`/`if_primary_term` conditional updates on registry-refs | Unverified |
  | U15 | Products are listed as collection members only through registry-refs. Secondary members (`*_secondary` fields) are not in refs | Unverified |
  | U16 | Harvest assigns a collection's products to refs batches in an order that lines up with LIDVID order (for example a sorted inventory) | **Probable, not verified:** a quick inspection by edunn on 2026-12-22 suggests it holds. Affects only the late-member repair's lookup cost |
  | U17 | A collection's refs documents become visible no later than the collection document | **Unknown; to be checked** (edunn 2026-12-22). Refs documents carry no timestamp (only `_package_id`), so check the Harvest source or poll during a test harvest. U5 says refs are never earlier; if they are later, a concurrent run can stamp a collection with only part of its refs (G2 on every large concurrent harvest until R4) |

- Gather any further entries from the issues, the code comments and the earlier plans.
- Protocol: present both files for approval, then commit them (with pre-commit run first) as their own commit.

### Stage R1: jargon audit against the agreed glossary
- **Scope:**
  - this plan (all stages and revisions);
  - commit messages and diffs of every punch-list commit (`cc79160`..`c193acb`, and any later ones);
  - identifiers, docstrings, comments, log messages and test names in the files those commits touched;
  - PR #328's description;
  - the comments posted on #270, #271 and #298.
- **Output:** a findings table (location, term, the meaning used, the agreed meaning, the correction), reviewed with edunn.
- **Applying corrections:**
  - Code and test corrections become Stage R2 (renames).
  - Plan and PR text are edited directly.
  - Posted issue comments are corrected only with approval.
  - Commit history is not rewritten unless edunn decides to: the PR is rebase-and-merge, so rewriting would need a force-push.
- **Known findings to start from (2026-12-22):**
  - "orphan" used for the #298 pass, which repairs non-orphans and leaves the true orphans;
  - "orphan" used for deferred-update targets (`main.py`, `test_ancestry.py` Scenario 6, `orphan_product_id`);
  - `get_orphaned_documents` used as a pending query in the version-filter test;
  - "version" used for both the VID and the stamp;
  - "consistent" in test docstrings;
  - Stage 7b's reading of "one ancestry sweeper run".

### Stage R2: renames (no behaviour change)
- Proposed names, final ones taken from the R0 glossary:
  - `_orphaned_docs_query` → `_unstamped_docs_query`
  - `get_orphaned_documents[_count]` → `get_unstamped_documents[_count]`
  - `repair_orphaned_nonaggregates` → `repair_late_members`
  - `process_orphaned_nonaggregates` → `process_late_members`
  - `query_for_unprocessed_nonaggregates` → `query_for_unstamped_nonaggregates`
  - log wording to match the new names
  - `test_i298_orphan_repair.py` → `test_i298_late_member_repair.py`
  - Scenario 6 and `orphan_product_id` → late-arriving member wording
- The final "N orphaned documents remain" log counts unstamped **non-aggregates** only.
- These are test changes, so they need approval under the per-stage protocol. No snapshot change is expected.

### Stage R3: option 3, the collection pass completes overwritten members (closes G1 in one run)
For each pending collection C and each refs batch B:
1. **Members needing full linking:** query the registry for ids in B that are not stamped at the current version. Return ids only, with no `_source`.
   - Stamped members skip the lookup in step 2: if they were not overwritten, their other links are intact.
2. **Their other listings:** query registry-refs with `product_lidvid` ∈ those members, restricted to collections that are **not pending** this run. Pending collections append themselves during the run.
   - Build the restriction from whichever set is smaller: `must_not` the pending set, or `filter` the stamped set.
   - If both exceed the terms limit (`index.max_terms_count`, 65,536 by default), drop the restriction and filter in Python.
   - Only refs of known collections are used (U5).
3. **Write** each member once, with C, C's bundles, and the extra collections and their bundles, then stamp it. The writes stay blind append updates, as decided earlier.
4. **Full mode:** if no collection is stamped at the current version when the run starts, skip steps 1 and 2. The version-bump run then costs what it does today. A resumed, interrupted bump falls back to steps 1 and 2, whose lookups return only collections already finished.
5. The late-member repair stays after the collection pass. It covers products re-harvested alone, and new products listed by a late refs batch.
6. A product written earlier in the run but not yet visible to search may be looked up again. The result is still correct; only the cost repeats.
- **Tests:**
  - The precondition asserts in `test_i270_shared_product.py` (AC1, AC2a) and `test_i308_count_reconciliation.py` (AC3) change to the single-run outcome; this needs approval.
  - New tests:
    - a cross-LID shared product;
    - an accumulating collection whose stamped members trigger no sibling refs reads (spy);
    - full mode issues no lookups (spy);
    - a resumed bump;
    - the terms-limit fallback.
  - The #270 docstring stops relying on `ancestry-reconcile`.

### Stage R4: option 4, processed markers on refs documents (closes G2; makes U5 unnecessary for correctness)
- **New fields on refs documents** (names proposed, fixed in R0):
  - `ops:Registry_Sweepers.ops:ancestry_refs_processed_version`
  - `ops:Registry_Sweepers.ops:ancestry_refs_processed_run`
  - Their mappings are ensured on registry-refs at the start of the run.
- **The unit of membership work becomes the refs document.** Pending refs documents are:
  - unmarked (or marked at an older version) documents of known collections;
  - plus every refs document of a collection that gained a bundle reference (#301).
  - Refs documents of unknown collections stay unmarked until the collection arrives, so U5 no longer matters for correctness.
- **Per pending document:** run R3's steps 1–3, with step 2 restricted to refs documents marked at the current version by an **earlier** run. That replaces "not pending collections" and removes repeated lookups within a run.
- **After the batch's writes are flushed:** mark the document with a conditional update, using the `seq_no` and `primary_term` read with it. If Harvest replaced it in between, the conflict leaves it unmarked and it is reprocessed next run (U2, U3, U4).
- **Collection stamp:** written after all of the collection's pending documents, as today. It is still needed for linking bundles to collections.
- **Full mode:** no refs document marked at the current version when the run starts.
- **Idle run:** one count/search for pending refs documents. It matches nothing, so it touches only term lists.
- **Version bump:** markers at the old version are pending, so the run is in full mode. The extra cost is about one marker write per 500 products.
- **`ancestry-reconcile`** becomes an occasional audit and leaves the deployment critical path.
- **Tests:**
  - a late refs batch on a stamped collection is linked in one ancestry run (G2);
  - a refs document replaced between read and mark is not marked and is reprocessed;
  - refs written before their collection are processed once the collection arrives;
  - an idle run issues only the fixed queries (spy);
  - a marker at an older version puts the run in full mode;
  - conditional-write behaviour, checked on AOSS manually (U14).

### Stage R5: `orphan_checked_version` (closes G3 without stamping orphans)
- **Field and selection:**
  - The late-member repair writes `ops:Registry_Sweepers.ops:ancestry_orphan_checked_version` (name to be fixed in R0) to products it cannot link (true orphans). It does **not** stamp them.
  - The repair then selects unstamped non-aggregates **not** orphan-checked at the current version.
  - Orphans stay unstamped, so the stamp proxy and the "remain" log keep working.
- **How a checked orphan gets rechecked or linked:**
  - A Harvest overwrite wipes the field (U1), so the product is checked again.
  - A later listing arrives as an unmarked refs document (R4), whose batch path links and stamps the product.
  - A version bump makes the old checked value stale, so the product is checked again.
- **Tests:**
  - an orphan is checked once, and the next run does not look it up again (spy);
  - a later listing links it;
  - an overwrite causes a recheck.

### Decisions pending
- **Deferred updates (revised 2026-12-22):** for correctness they have been redundant since #298, but **not for cost**. Their purpose (edunn) is to avoid per-product fixup for large numbers of late-arriving non-aggregates. Without them, late arrivals fall to the late-member repair, whose reverse lookup fetches whole refs documents for each 1,000-product slice taken in LIDVID order. If slices do not line up with refs batches (U16), this costs up to about 500 times the refs reads.
  - Proposed instead: under R4, a refs document processed while some members were missing is marked with the ids of those members (at most one batch). Each later run checks only those ids (an `ids` query), links the ones that now exist, and clears them. The work stays aligned with refs batches and the links are computed when the member arrives, not frozen. The deferred index and its full scans every run go away.
  - Independently: the late-member repair (and R3 step 2) should find listing collections with a `terms` aggregation (`include` = the batch's LIDVIDs, sub-aggregation on `collection_lidvid`) instead of fetching refs `_source`.
  - Given U16 (probable, 2026-12-22): with aligned batches the repair costs about 2–3 refs documents per 1,000 late members, which is less than deferral's per-member write, fetch and delete, and it drops deferral's full scans on every run. So the recommendation is to remove deferral and switch the repair to the aggregation lookup, which guards against misalignment. The missing-members marker is held in reserve in case U16 turns out false.
  - edunn to decide.
- ~~Where `CLAUDE.md` lives~~: `.claude/CLAUDE.md` (edunn 2026-12-22).

### Decision log: alternatives rejected on a premise
Record each rejected alternative with the premise it was rejected on. When a premise changes, reopen the decision before going on.

| Date | Rejected alternative | Premise | Premise status |
|---|---|---|---|
| 2026-12-18 (Stage 5) | Run the repair before the collection pass | #308 catches G1 cheaply every run; the bump cost is a one-off | Both false (2026-12-18 03:55; 2026-12-22) → reopened as Revision R |

### Resume point (paused 2026-12-22)
Status: Revision R is planned only. No R-stage code or docs exist yet, and no reply has been posted to the #328 review.

PR split (2026-12-22): #328 was reduced to #294, #271, #301, #305, #298 and #308. Its branch was reset to `e69c352`, with the import fix re-applied as `e911e9c`. The #270 work (the tests commit and this plan's Revision R) continues in draft #337 on `punch-list-issue-270`, stacked on `sweepers-punch-list`; retarget #337 to develop once #328 merges. Local backups of the pre-split tips: `backup/sweepers-punch-list-2ffac96` and `backup/punch-list-issue-270-75a8bba`.

Outstanding questions, to answer before or at the start of R0:
1. **U17:** read the write order (refs documents vs the collection document) in the Harvest source, or poll during a test harvest. Claude offered to read the source.
2. **Deferred updates:** approve removing them, with the repair switched to the `terms`-aggregation lookup, folded into R4 (see Decisions pending).
3. **Production counts** for sizing today's idle cost, on one or two large nodes: unstamped documents (`must_not` term on `ops:Registry_Sweepers.ops:ancestry_software_version` = the deployed version), and the document count of `<node>-registry-deferred-updates`.
4. **U5 and U6:** still unconfirmed (action item 5).
5. **R0:** approve its scope, then Claude drafts `docs/glossary.md`, `docs/upstream-assumptions.md` and `.claude/CLAUDE.md` for review.

### Order and protocol
- Order: R0 → R1 → R2 → R3 → R4 → R5.
- The per-stage protocol applies: interpretation approval, pre- and post-stage test runs, approval of test and snapshot changes, pre-commit, commit only when asked.
- New baseline: `sweepers-punch-list` at `2ffac96`, with develop merged.

## Action items for you (outside the code stages)

1. **#287:** run release tag **v1.7.4** (2026-11-03; the last release before commit 01e3f30 deprecated repairkit; repairkit v4, with the `archive_status` exclusion removed) against PSA from the deploy EC2, **repairkit only**.
   - v1.7.4's driver does not offer repairkit through `--only`. Use the module entry point: `python -m pds.registrysweepers.repairkit -b <URL> [-u/-p] [--insecure] -L INFO`.
   - That entry point uses username/password auth; confirm it suits PSA.
   - Each run processes at most 20,000 docs (`limit=update_max_chunk_size`), so repeat until no v<4 docs remain.
   - v1.7.4 still has the #294 bug: a run with exactly **one** remaining doc never writes it. If one doc remains, handle it by hand.
   - Then record the cause and schedule on #287, as its AC requires.
2. **Null-out before deployment** (#305 removal): clear `ancestor_refs` and the ancestry stamp across each registry before the v9 sweeper first runs. This is an operational step, for example `update_by_query`.
3. **#305:** follow up with @jordanpadams on questions 1 and 2 of your comment. The plan proceeds on your interpretation.
4. ~~Approve and post the #271 cost warning (drafted in Stage 2).~~ Posted 2026-12-17.
5. **Confirm the unconfirmed upstream assumptions** recorded in Stage R0's assumptions register (U5, U6 and any others left unconfirmed), with @jordanpadams or from the Harvest source, and record the date and source of each confirmation there.
6. **Check U17** (Harvest's write order for a collection's refs documents relative to the collection document): read it from the Harvest source, or poll the registry and registry-refs indices during a test harvest of a large collection.

## Deferred items (after the punch-list)
- Dry-run / report-only mode for the repair passes (#298, #308).
- #305 N.B.2: removing a bundle ref when a collection loses a bundle (not supported; the fallback is a full null-out).
- ~~Whether refs docs should carry an ancestry stamp; #308 option B (incremental reconciliation via refs markers).~~ Taken up as Stage R3 (2026-12-22).
- Secondary collection members (`ref_lid_collection_secondary`, `ref_lidvid_collection_secondary`): ignored by the ancestry sweeper before and after #305; whether bundles should be linked to secondary members is undecided (deferred 2026-12-17, Stage 4).
- Out-of-scope tickets: #243, #232, #233, #306.

## Manual verification checklist (production / registry copy)
- `audit_unprocessed_products.py --check` (NASA-PDS/registry#613) reports nothing under `reloaded_after_collection` / `stale_stamp` on IMG, SBNUMD and SBNPSI.
- `/members` and `/membership` are complete and correct for sampled products, collections and bundles. This includes the #305 bundles (`urn:nasa:pds:mess-rs-raw::1.0`, etc.) and the 30 IMG `lro-l-lroc-2-edr` collections once their bundle is loaded.
- #308 comparison results match between AOSS and standard OpenSearch.
- Measure an `ancestry-reconcile` run (idle and with work) on a registry copy of a large node, then choose its cadence and add it to the deployment schedule (e.g. a separate scheduled task running `--only ancestry-reconcile`).
- Revision R costs, on a registry copy of a large node: an idle ancestry run; a run that loads one large new collection version (with and without overwriting shared products); a resumed (interrupted) version-bump run. Compare each with the pre-R baseline.
- AOSS: conditional (`if_seq_no`) updates on registry-refs work (U14), and the terms-count limit in force.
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
