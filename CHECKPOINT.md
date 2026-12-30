# Iceflow working-tree checkpoint — 2026-12-30

Resume from this working tree, not from an assumed commit. At handoff `main` had **no commits** and project
files were untracked. The checkpoint is an index, not a source backup: transfer the working tree as well as
this file when moving machines. Do not clean untracked files. [PLAN.md](PLAN.md) defines all eight phases;
[DESIGN.md](DESIGN.md) defines the contracts. No phase is declared complete by this handoff.

## Where work stopped

### Start here on a manual resume

1. Read [delivery status](PLAN.md#delivery-status), the chosen phase in `PLAN.md`, and its contract in
   `DESIGN.md`. Run `git status --short --branch` before editing. This handoff was made on an unborn
   `main`: a clone or a tracked-files-only patch is not a backup of this tree. The repository
   docs and source are the handoff; `files/...` log references below are optional, original-machine
   evidence. No chat history, session database, scheduler or prior shell ID is required.
2. **Suggested next independent task: Phase 7 corpus coverage.** With the pinned corpus and Go modules
   already available, run the commands below. `verify` must pass before using the inventory;
   `gate -regions` is expected to exit nonzero and list gaps. Pick one uncovered source region and
   its matching expected transcript, check existing `cases.json` entries, and adapt it only if
   the runner can preserve its assertions and transaction boundaries. Do not count a reference
   result as an Iceflow result. If the corpus is unavailable, use a portable phase gate instead;
   missing prerequisites are not a test failure or a reason to provision infrastructure.

   ```sh
   cd service/testing/conformance
   CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go run . verify
   CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go run . gate -regions
   ```

3. **Known failure, not a new regression:** to revisit Phase 4, use the prepared Python and DuckDB
   inputs described in [offline reproduction](#offline-reproduction). From `service/testing/duckdb`,
   run the following first without `ICEFLOW_STRICT_HISTORICAL_SWAP`, then with it set to `1`:

   ```sh
   CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 \
     -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchemaBindings$' \
     github.com/element-of-surprise/iceflow/service/catalog
   ```

   The first passed; the second failed on both historical filters with PyIceberg 0.12.0. Do not
   change stored metadata, remove expectations, or treat the diagnostic control as a fix.
4. Record the command, result and limits of any new evidence here and in `PLAN.md`. Leave schedules
   off and the [production blockers](#production-blockers) closed unless explicitly addressed.

### Last completed work

**Paused by request on 2026-12-30.** Continuation schedule #24 was stopped; the scheduler then reported
no active prompts. The last completed work was the Phase 2 client gate below. There is no pending
aggregate run to collect. Resume manually from the [eight-phase status](PLAN.md#delivery-status);
do not restart automation without a new request. For independent offline conformance work, the
[production blockers](#production-blockers) section gives the command to list uncovered corpus spans.
Keep the strict historical-predicate failure visible rather than substituting the passing control.

**Phase 2 owner lookup:** `client.TestResolveOwner` used one caller-owned
connection and the same table selector for three explicit lookups: a hint
at epoch 17, an `Unauthorized` refusal with no hint, and epoch 18 with a
new process incarnation at the same endpoint. Each made exactly one unary
dispatch, and the first reply was unchanged. `make test-clients` passed
offline with `GOFLAGS='-mod=readonly -p=4 -race -count=1'`; client vet,
formatting and `make api` passed with the new `blueprint.json` entry. No
ownership transition, permission change or write was performed.

**Phase 1 dictionary changes between Parquet row groups:** PyArrow read the
physical dictionaries back as `[ff00, empty]` then `[empty, "tail"]`.
`checkDictionaryBytes` selected the renamed binary field by ID and compared
all 39 Go scalars, including typed NULLs, without changing the original
skipped-column byte-count checks. Offline `make test-parquet-staging`
passed both commands uncached under `-race`; tagged table I/O vet and
formatting passed. This is a flat-file interoperability check only.

**Phase 4 independent Parquet check:** the `swap` case in
`add_column_readback.py` resolves `renamed` and `marker` from each selected
schema to the retained Parquet footer's physical columns by stable ID.
Direct PyArrow filtered reads agreed with the parent, current and historical
expectations for both literals (2 and 91), without using PyIceberg's planner
or changing the default schema. Offline tagged `TestSchemaBindings` passed
uncached under `-race`; with `ICEFLOW_STRICT_HISTORICAL_SWAP=1` the same
command exited 1, again showing both inverted historical plans and row
filters (`files/strict-swap-footer-0rfolQ`). This isolates the stored file
from the reader discrepancy; the strict gate remains open.

**Portable aggregate passed after the Phase 8 fixture change:** shell `29463`
exited 0 on its original offline `make blueprint` invocation with the
session-owned cache and `GOFLAGS='-mod=readonly -p=4'`; no job remains to
resume. Log: `files/blueprint-post-expiration-3XMdXf`. Some Go results were
cached; the protected-page, index SSTable, operator and cluster snapshot
selectors ran uncached under `-race`. Corpus provenance and assertions were
verified for 153 regression groups and 109 isolation specs. The separate
native interop and PostgreSQL reference gates were not rerun by this target.

**Phase 8 expiration and inherited data:** `check_retained_readback` in
`service/testing/iceberg/protected_expiration_readback.py` now copies the
retained manifest list, manifests and newer Parquet file first. In that
isolated root `id = 2` returned `(2, 1, 1)`, but an unfiltered scan raised
`FileNotFoundError`. Copying in just the inherited Parquet file restored
both rows without the expired manifest list. All four commands in offline
`make test-iceberg-expiration` passed uncached under `-race`. No source file
was deleted; this demonstrates a read dependency, not a safe deletion policy.

**Phase 6 stored index range/file binding:** `checkPartitionedBaseline` in
`service/catalog/index_baseline_interop_test.go` keeps the two native
single-key files, digests and counts from the passing reversed-order control
and exchanges only their declared ranges. `CountsAt` returned nil counts
and `IndexUnavailable`; the scratch digest matched the reconstructed low-key
file, distinguishing a file mismatch from an earlier coverage refusal.
Offline `make test-index-baseline` passed both race commands; catalog vet
with `-tags iceflow_iceberg_interop` and the fixture's formatting check passed.
This is fixture evidence only; no index or publication behavior changed.

**Phase 4 cold read after interrupted decimal reorder:** `TestSchemaPointer`
now includes `reorder-decimal` in each of its three pointer fault schedules.
After installation with a lost reply, a fresh reader saw stable field IDs
2, 1 (`amount, id`). After a dropped request or a delayed request fenced
with 412, it saw 1, 2 (`id, amount`). All three reads matched IDs 1–4
to `-1.0001`, typed NULL, the negative 38-digit coefficient at scale 4,
and `12.3400` respectively, across two independently written Parquet files.
The tagged `TestSchemaPointer` passed uncached under `-race`; tagged catalog
vet and formatting passed. This fixture did not rerun the full metadata
gate or resolve the separate PyIceberg historical predicate discrepancy.

**Phase 7 differential gate passed:** offline `make test-adapter-private-reference`
exited 0; `TestPrivateLocalReadCase` took 754.868 seconds
(`files/adapter-action-boundary-d9oR96`). The three-commit control matched
PostgreSQL 18.0 on query results and post-action table state. Its CLI trace
showed a query and outcome lookup for each read and its independent state
scan. With a valid prefix followed by a two-read commit or a rolled-back
read, the only CLI operations were `snapshot` and `describe`: the adapter
exited unsuccessfully with empty stdout, without executing the prefix.
This is refusal evidence, not rollback or multi-operation execution.
The run finished; no comparison job remains.

**Phase 5 final-page send refusal:** the materialized and windowed native
fixtures accepted page zero, refused EOF on page one, and observed the
consumer's error from `Application.ExecuteQuery` after exactly two sends.
Each callback observed one registration; none remained when the call
returned. The first run exhausted the two-row fixtures' lease-ID allowance
in their later revocation checks. After adding 16 IDs to those test clients
only, all six offline `make test-cursor-projection` fixtures passed uncached
under `-race`, including revocation. Tagged catalog vet and formatting
passed. The refusal is at the application callback, not a lost RPC reply.

**Phase 1 physical INT64 extrema:** PyArrow wrote V2 data pages with
`DELTA_BINARY_PACKED` and `BYTE_STREAM_SPLIT`, checking each encoding in
both row groups. Iceflow read all 273 rows of each file by field ID with
a different column name. Each non-NULL value matched the expected signed
64-bit extremum; every seventeenth row was NULL. The first 144-row group
contained 135 non-NULL values, crossing a delta block boundary. The prior
INT32 widening controls also passed. Both offline `make test-parquet-staging`
commands passed uncached under `-race`; tagged table I/O vet and formatting
passed. This extends a file interop gate, not production write admission.

**Portable aggregate passed after the same-revision recovery and CLI fixture
changes:** one offline `make blueprint` exited 0 using the session-owned
`GOCACHE` (`files/blueprint-post-recovery-oZeNWz`). The contract stage
compiled 39 test packages without executing them. The portable cluster race
tests ran uncached, followed later by the cursor, index, operator and cluster
snapshot checks. Some other results were cached. Corpus verification covered
153 regression groups and 109 isolation specs. No aggregate job remains.
The separate CLI smoke and native interop gates are not part of this result;
the Azure and Linux NodeHost probes were compiled and vetted, not run.

**Phase 2 truncated snapshot on inventory continuation:** after page one
returned `sales/items`, the fixture changed the head and cut the new
snapshot body one byte short. `tables-all` exited unsuccessfully with
empty stdout. The only GET of that snapshot left a closed, unverified
body with `Size-1` bytes read and `io.ErrUnexpectedEOF`. A fresh call
with the same credential observed only `sales/shipments`. Offline
`make smoke-catalog` passed; after adding the body-state assertions,
the tagged `TestCatalogCLI`, catalog vet and formatting passed again.
No live storage or production authorization provider was involved.

**Phase 3 same revision, different parent record:** `TestRecoverySuffixReplay`
now submits the alternative proposal's uncommitted outcome and its own
publication while the original proposal is pending. The alternative pair
publishes in its separate control history. In the tested history both
commands returned permanent precondition failures without changing the
ownership image; the original proposal then replayed and published.
Recovery at every command boundary onto an inactive or divergent adapter
reproduced the uninterrupted suffix. Offline `make test-cluster` passed
uncached under `-race`; portable cluster vet and formatting passed.
This exercises the state-machine adapter, not quorum or write authority.

**Phase 8 expiration readback with the old list unavailable:** the protected
expiration fixture copied only the current list, its manifests and both live
Parquet files to an empty temporary root. Using the in-memory preview and
a fresh `FixtureFileIO` rooted there, PyIceberg returned both `(1, 1, 2)`
and `(2, 1, 1)`. Asking the expired snapshot for its manifests through the
same I/O failed with `FileNotFoundError`. No source file was removed; one of
the live files and its manifest came from the expired snapshot's append.
All four commands of `make test-iceberg-expiration` passed offline and
uncached under `-race`. This establishes fixture readback, not global
reachability, deletion safety or GC authority.

**Phase 6 local timestamp versus instant in a composite key:** in
`TestIndexTemporalScan`, two copies of the original key and one copy of its
local-timestamp neighbor share the same UTC instant. The original count
went from two to an explicit zero in the incremental index, then to absent
in the rebuild. The neighbor stayed at one in all three views; advancing
its local timestamp another microsecond found nothing. Each count matched
a native DuckDB scan. All five selections of offline `make test-index-scan`
passed uncached under `-race`; tagged index vet and formatting passed.
The runs are fixture-built SSTables, not a deployed index or write fence.

**Phase 4 historical predicate schema selection:** `add_column_readback.py`
now constructs a local `DataScan` over a copy of the child metadata with only
`current_schema_id` set to the snapshot's schema ID. For `renamed = 2`, it
planned the retained file and returned `marker = 91`; for `renamed = 91`, it
planned no file and returned no row. PyIceberg 0.12.0's `DataScan.projection`
selects the snapshot schema, but `ManifestGroupPlanner._build_metrics_evaluator`
and `ArrowScan.__init__` use the metadata default schema. Offline tagged
`TestSchemaBindings` passed under `-race`; rerunning with
`ICEFLOW_STRICT_HISTORICAL_SWAP=1` exited 1, reproducing both inverted
file plans and retained-file filter results on the unchanged preview.
The copy is a diagnostic control only. Keep the original strict expectations
for any future reader change; no metadata or production behavior was patched.

**Phase 7 fresh transaction after a serialization failure:** in the `40001`
branches of `TestReferenceSerializableBalances`, the second writer explicitly
rolled back, began a new serializable transaction on the same connection,
observed `(0, 20)`, reused marker key 1 and debited X. Before commit, the
first connection still observed `(0, 20)` and no marker; afterward it saw
`(-11, 20)` and one marker. All six selections of the offline PostgreSQL 18.0
`make test-pg-serial-skew-reference` gate passed uncached under `-race`;
tagged conformance vet and formatting passed. This is a caller-started
transaction in the reference database, not automatic retry or an Iceflow
adapter result.

**Phase 8 limited duplicate readback across compaction:** the independent
PyIceberg scan filtered on `id = 1 AND marker = 17` and projected `marker`
at limits one and two. At limit two it returned `[17]` for the first append
and `[17, 17]` for both the second append and its compacted successor. At
limit one all three returned `[17]`. The selected paths matched the original
first file, both original files, and the single replacement respectively.
All five offline `make test-iceberg-compaction` commands passed uncached
under `-race` (`files/compaction-duplicate-limit-DUQB2L`). This verifies
local fixture readback, not production compaction or deletion authority.

**Phase 5 native final-page replay:** `TestNativeCursorWindow` consumed the
exact cumulative reply budget, cleared the caller's EOF response, requested
page 2 (refused as `InvalidArgument`), then recovered the complete original
EOF response by requesting page 1 again. At one byte below budget, or with
the database closed before advancing, neither page 0 nor 1 could be fetched
after the initial failure: both returned `CursorLost` and no page. Offline
`make test-cursor-projection` passed all six fixtures under `-race` with the
prepared Python and DuckDB assets. The new assertions are reader-level;
the separate stream fixtures exercised RPC. Tagged vet and formatting passed.

**Phase 6 decimal counts on either side of zero:** `TestIndexDecimalScan`
added a fifth table view after a complete deletion. A new delta inserted
two copies of coefficient -1, revived zero and inserted one +1 at scale 4.
The five-run lookup matched native `DECIMAL(38,4)` scans for all probes,
including explicit zeros for the four previously deleted extreme keys.
Earlier views still missed the never-yet-inserted signed neighbors. All
five selections in offline `make test-index-scan` passed uncached under
`-race`; tagged index vet and formatting passed. This tested fixture-built
SSTables, not a production index rebuild or constraint publication.

**Phase 2 lost snapshot reply between inventory pages:** after observing
`sales/items`, `TestCatalogCLI` switched the fixture head at the second
pointer GET. The CLI made exactly one GET for the new snapshot, lost that
reply, exited unsuccessfully and emitted no inventory on stdout. A fresh
same-principal `tables-all` returned only `sales/shipments` in one pointer
GET. Offline `make smoke-catalog` passed (`files/cli-lost-snapshot-B48PIH`);
tagged catalog vet and formatting passed. This exercised the real CLI over
loopback TLS with fixture storage, not a live catalog deployment.

**Portable aggregate passed after the host lifecycle model update:**
`make blueprint` exited 0 in one offline invocation (`blueprint-post-host-join`),
using the session-owned `GOCACHE` from the successful cursor retry.
Log: `files/blueprint-post-host-join-9vYfx5`. It compiled 39 test packages
without executing them in the compile step, ran the selected portable gates
through the cluster snapshot checks and verified corpus provenance and
assertions for 153 regression groups and 109 isolation specs. Some package
results were cached. No aggregate job remains; the separate strict
historical predicate discrepancy below was not exercised by this target.

**Phase 3 constructor join at waiter expiry:** `TestModelHostClose` replayed
the three-event counterexample when the candidate treated an expired
shutdown waiter as a returned constructor. With the intact rules, a
separate required schedule let the waiter expire during native Stop,
then disposed of the directory and refunded the grant after Stop returned.
Offline `make test-cluster-model` passed uncached under `-race`. This is a
finite event model, not a native shutdown, lifecycle implementation or
generation-authority result.

**Phase 1 stale handle after slot reuse under descriptor pressure:**
`TestDescriptorLimit` wrote the replacement's first byte, then attempted a
read and a seal through the closed file copy. Both returned `InvalidArgument`;
the read left its destination unchanged and the seal returned no content.
The replacement accepted the remaining bytes and sealed with the expected
size and digest. Offline `make test-staging` passed uncached under `-race`
on Darwin, along with staging vet and formatting. Only the disposable child
changed its descriptor limit. No Linux run or instance-wide limit is claimed.

**Phase 4 historical predicate diagnosis below file planning:** the swap
fixture passed the same unfiltered `FileScanTask` to `ArrowScan` with the
scan's projected schema and predicate. Parent and current-preview controls
passed in the default offline `TestSchemaBindings` race run
(`files/swap-task-default-JtDjwK`). With `ICEFLOW_STRICT_HISTORICAL_SWAP=1`
the run exited 1 (`files/swap-task-strict-BTCVeg`): even with the file
supplied, `renamed = 2` returned no row instead of `marker = 91`, and
`renamed = 91` returned that row instead of none. The ordinary scan also
planned the wrong file set in each case. Removing file pruning alone would
therefore not correct this fixture. No pinned dependency, production reader,
expected historical answer or release gate was changed.

**Phase 8 iceberg-go historical readback through final metadata:**
`TestEvolvedRestore` now uses `table.WithSnapshotID` on the fifth metadata
file for both earlier heads. The pre-restore scan exposed `renamed, marker`
and one row; the restored scan exposed only `id` and retained the duplicate.
These are iceberg-go column-name and value checks, alongside the existing
PyIceberg file, Arrow schema and row comparisons. The fourth command of
`make test-iceberg-restore` passed uncached under `-race` with the prepared
Python; tagged module vet and formatting passed. The other five commands
were not rerun for this test-only change.

**Phase 7 signed-zero foreign keys across nested savepoints:**
`TestReferenceForeignSignedZero` observed the parent and child keys change
from `(+0,-0)` to `(+0,+0)`, then to `(-0,+0)` after releasing the inner
savepoint. Rolling back to the outer savepoint restored `(+0,-0)` on both
rows before commit and after it, checked by binary64 bits rather than SQL
equality. The pinned transcript spans were unchanged. Offline
`make test-pg-fk-zero-reference` passed uncached under `-race` with the
prepared PostgreSQL 18.0 binaries; tagged vet and formatting passed.
No Iceflow adapter or production mutation path ran.

**Phase 5 cancellation at producer return:** `TestPageWindowCanceledResult`
advanced past a retained page with a one-row limit. The producer canceled
the fetch before returning two rows at EOF. Its own fault was returned
unchanged; without that fault, the caller received cancellation rather than
a row-limit refusal. In both cases, fresh fetches for pages 0 and 1 returned
`CursorLost` without a third source call. Both `make test-cursor-page`
commands passed offline under `-race`; query vet and formatting passed.
The new test drives the private window, not a native cursor or RPC.

**Phase 2 cursor open after a missed reply:** `client.TestOpenCursor`
used a unary interceptor to return a deadline on the first open and a
cursor on the caller's second open. Each dispatched once with the original
context and request contents. With 64 rows and 8192 bytes requested, the
client returned the scripted 8 rows, 1024 bytes, earlier expiry and issuer
identity unchanged. Offline `make test-clients` passed with `-race -count=1`;
client vet, formatting and `go run ./cmd/blueprint -json` passed with the
new test mapping. No server allocated a cursor in this fixture.

**Phase 6 Unicode spelling change in a binary-collation index:**
`TestIndexBinaryScan` replaced composed text with decomposed text while
keeping the binary suffix `00ff`. Across three views DuckDB counted
`[1, 1, 0]` and `[0, 0, 1]` respectively. The SSTable lookup distinguished
the final explicit zero for the old key from the new key's earlier misses.
All five offline `make test-index-scan` comparisons passed uncached under
`-race`; tagged index vet and formatting passed. This tested fixture-built
runs, not a production index publication or constraint check.

**Phase 1 dictionary byte counts across row groups:** PyArrow wrote an
unselected binary column in two dictionary-encoded groups (36 and 3 rows).
`checkDictionaryBytes` read all 39 projected rows with the original footer
counts `[24, 4]`. Replacing them with `[25, 3]` preserved the file total but
returned `CorruptMetadata` and no batch. `[24, 3]` also returned no batch,
even though the first group was valid. Both commands of offline
`make test-parquet-staging` passed uncached under `-race` with the prepared
Python; tagged table I/O vet and formatting passed. This changed fixtures
only, not the reader or the deployed storage policy.

**Phase 3 conflict handling across recovery boundaries:** `TestRecoverySuffixReplay`
now submits two conflict outcomes for the same pending successor on snapshot
8. Naming snapshot 7 (the installed anchor) returned the expected refusal
without changing the image; naming snapshot 9 retired the proposal and
permitted a retry only at a fresh revision. The test compared uninterrupted
execution with recovery from every command boundary onto both an inactive
adapter and one with a divergent retry. Offline `make test-cluster` passed
under `-race` (48.588 s). The outcomes were fixture inputs, not catalog
observations; no NodeHost ran. This change postdates the portable aggregate.

**Phase 8 expiration gate after the shared-head fixture:** all four commands
of `make test-iceberg-expiration` passed together offline, uncached under
`-race`, with the prepared Python and DuckDB assets. The tag and branch
sharing an old fork head were exercised by `TestStagedExpirationPolicy`;
the candidate, protected-preview, writer and pointer tests used their own
fixtures. Log: `files/expiration-post-shared-head-vPDULg`. This is not
evidence of production deletion or authority to publish expiration.

**Phase 4 metadata gate after registry retention and decimal reorder:**
`make test-iceberg-metadata` passed all six commands in one offline run
with the prepared Python and DuckDB assets and the session-owned Go cache.
The standalone Iceberg tests ran without `-race`; the remaining five commands
ran under `-race`, including `TestSchemaBindings` and `TestSchemaPointer`.
Log: `files/metadata-post-decimal-reorder-LN6gzW`. Neither strict historical
swap nor strict float-midpoint mode was enabled; this run does not resolve
those predicate discrepancies.

**Portable aggregate stopped during test setup:** shell `blueprint-post-returning`
exited 2 at `test-cursor-page`; Go reported missing build-cache files and
standard packages before the query and model tests ran. See
`files/blueprint-post-returning-q0oAbU`. The first retry also exited 2
during setup (`files/blueprint-tail-ayrjUj`). Shell `blueprint-tail-isolated`
then exited 0: `test-cursor-page`, `test-index-sstable`, `test-operator`
and `test-cluster-snapshot` all passed offline under `-race` with a fresh
session-owned `GOCACHE` (`files/blueprint-tail-cache-Pxq8Jx.log`). No job
remains to resume and no shared cache was cleared. The portable targets
passed across runs, not in one uninterrupted `make blueprint` invocation.

**Phase 7 deferred failure after two RETURNING statements:** in
`TestPrivateReturningEnd`, an update changed 1 to 2 and an insert added
another 2 under an initially deferred unique constraint. The reference
runner recorded `unique_violation` at `commit`, no results for the aborted
action, and a committed-state read of just 1. The next transaction updated
that row and committed. Offline `make test-private-corpus-reference` passed
uncached against PostgreSQL 18.0 (36.890 s); tagged conformance vet and
formatting passed. No Iceflow adapter ran. The aggregate `make blueprint`
pass below predates this fixture; the refresh attempt is documented above.

**Phase 2 namespace-scoped continuation:** `TestCatalogCLI` switched fixture
heads after the first `sales` page, moving `items` to `warehouse/merchandise`
without revoking its grant. The in-progress inventory returned the observed
`items` and then `orders` in two pointer GETs. Fresh same-principal reads
used one GET per namespace and returned only `sales/orders` and the original
UUID under `warehouse/merchandise` respectively. Offline `make smoke-catalog`,
tagged catalog vet and formatting passed. This tested listing two supplied
catalog heads, not a production cross-namespace mutation or policy change.

**Phase 8 historical scans after a post-restore append:** the fifth metadata
file in `TestEvolvedRestore` resolved the pre-restore and restore snapshot IDs
to the same data paths, Arrow schemas and rows as their exact metadata files.
The former still exposed integer `marker=91` beside `renamed=2`; the latter
exposed only `id` and returned both copies of 1. Neither included the later
row with text `marker="91"`. The fourth command of `make test-iceberg-restore`
passed offline, uncached under `-race`, with the prepared `ICEFLOW_ICEBERG_PYTHON`.
The new comparisons are PyIceberg scans, not production restore or GC evidence.
The remaining commands (1–3, 5 and 6) then passed uncached under `-race`
in shell `29219`, using the prepared Python and DuckDB assets. They covered
restore planning and pinning, integrity binding, metadata construction,
forward restore, and the registered candidate and pointer fixtures. All six
gate commands have now passed across two runs. Log for the five commands:
`files/restore-post-history-CbCLVO`.

**Phase 6 zero counts in overlapping baseline runs:** `TestNativeIndexBaseline`
installed three native Pebble runs over two live primary keys. An extra SET
of zero for the high key, before or after its correct count of one, caused
`CountsAt` to return `IndexUnavailable` and nil counts; the agreeing overlap
returned `[1, 0, 1, 1]`. The first command of `make test-index-baseline`
passed offline, uncached under `-race`, with the prepared `ICEFLOW_ICEBERG_PYTHON`;
tagged catalog vet and formatting passed. The second command then passed
uncached under `-race` in shell `29215` (26.844 s) with the prepared Python
and DuckDB assets. It ran `TestRegisteredIndexBaseline`, `TestRegisteredRewriteIndex`,
`TestRegisteredIndexSet`, `TestIndexedMergePointer`, `TestIndexedUpdatePeer`
and `TestIndexedSelfUpdate`. Log: `files/index-registered-post-overlap-1rL5rJ`.
Both gate commands thus passed across two runs; the zero-count check is
baseline verification, not delta application or production write authority.

**Phase 4 decimal pruning across a reorder:** for parent and preview alike,
PyIceberg projected only `id` while filtering on `amount`. The NULL branch
kept the original file in both scans. Equality at the widened file's upper
bound `12.3400` kept that file and ID 4; one scale unit higher excluded it
and returned only ID 2. Checks compare exact paths and unordered ID lists
without discarding duplicates. Offline `TestSchemaBindings` passed uncached
under `-race` from `service/testing/duckdb` with `iceflow_duckdb_interop`
and `iceflow_iceberg_interop` and the prepared Python and DuckDB assets.
This was the focused fixture, not the full metadata or strict historical gate.

**Phase 1 RLE Booleans across an all-NULL row group:** PyArrow wrote three
two-row groups with V2 data pages, only RLE encoding, and footer NULL counts
`1, 2, 0`. `TestStagedParquetInterop` read the renamed field by ID and
observed `true, NULL, NULL, NULL, false, true`. With the prepared
`ICEFLOW_ICEBERG_PYTHON`, offline `make test-parquet-staging` passed both
commands uncached under `-race`; tagged table I/O vet and formatting passed.
This is local file interoperability, not evidence about a deployed reader.

**Phase 3 common weight scaling:** `TestPlacement` compared the pinned
1:2:4 winners with the same roster and generation at weights 1,073,741,823,
2,147,483,646 and 4,294,967,292. All 24 table assignments stayed the same.
Offline `make test-cluster` passed under `-race`; cluster vet and formatting
passed. This test-only change postdates the portable aggregate below. No
membership changed and no live NodeHost or authority provider was involved.

**Portable aggregate passed after the Phase 7 snapshot-timing fixture:**
shell `29185` exited 0 from `make blueprint` with `CGO_ENABLED=1`,
`GOFLAGS='-mod=readonly -p=4'`, `GOPROXY=off`, `GONOPROXY=none`,
`GOVCS='*:off'` and no external PostgreSQL DSN. Log:
`files/blueprint-post-snapshot-timing-Ynhf60`. The compile-only step built
39 test packages. Selected portable tests passed, and corpus verification
checked provenance and assertions for 153 regression groups and 109 isolation
specs. This gate did not rerun the two private PostgreSQL gates below or
exercise live Azure or a real NodeHost.

**Passed: Phase 7 repeatable-read snapshot timing.** In both commit
orders of `TestReferenceSerializableSkew`, a second read-only transaction
begins before the writers but first reads after the winner commits. The
observer saw the winner, retained that view across the retry commit and
saw the retry after ending its snapshot. Offline
`make test-pg-serial-skew-reference` exited 0 in shell `29182` with
`ICEFLOW_TEST_PG_DSN` unset, the prepared PostgreSQL binaries and
`GOFLAGS='-mod=readonly -p=4 -parallel=2 -race'`. Tagged vet and formatting
passed. All six selected reference tests passed uncached (38.271 s package
time). This is PostgreSQL evidence, not an Iceflow isolation result.

**Passed: Phase 5 PostgreSQL differential for negated NULL predicates.**
Shell `29175` exited 0 from offline `make test-adapter-private-reference` with
`GOMAXPROCS=2`, the prepared private PostgreSQL 18.0 binaries, Python and
DuckDB extensions, and `ICEFLOW_TEST_PG_DSN` unset. Its new first batch
compared the two negated conjunctions from the local CLI fixture on the
five-row differential seed, with duplicate `x` labels and an `id` alias
that shadows the source column. The local adapter matched PostgreSQL on
ordered results and table state after each action; the full tagged test
passed uncached in 960.633 s. Tagged vet and formatting passed. Log:
`files/adapter-private-negated-null-yaB5ny`. No production adapter ran.

**Phase 8 lost final deletion acknowledgment:** `TestMaintenanceResumeLostReply`
returned the same injected error before the first dispatch reached the
catalog and after each of two successful catalog completions. Fresh stores
observed two, one and zero pending seals respectively. After the last error
both targets were absent; another recovery returned nil, dispatched nothing
and left the unsealed neighbor alone. Offline
`go test -race -count=3 -run '^TestMaintenance(ResumeLostReply|ResumeSealed|SweepInterrupted)$' ./service/catalog`,
catalog vet and formatting passed. This models a lost manager-to-catalog
reply, not a lost Blob response, deployed deletion or process crash.

**Phase 5 three-valued filtering through the local CLI:** for the row with
source ID 2 and NULL score, a false second conjunct made the negated `AND`
true; a true second conjunct left it unknown. The two queries returned
source IDs `2, 3, 9` and `1, 9` respectively in the requested output order,
with both `x` columns preserved. A separate state read after each query
still returned all four original rows. With the prepared DuckDB extensions,
offline `make test-adapter-local` passed uncached, as did tagged adapter vet
and formatting. This used the fixture service, not a production database or
a PostgreSQL differential run.

**Phase 2 unary cursor close:** `client.TestCloseCursor`, mapped in
`blueprint.json`, observed one close RPC per caller action with the same
opaque handle. A deadline produced no acknowledgment or automatic retry;
an explicit retry succeeded, and a later scripted `CursorLost` returned
no acknowledgment despite that prior success. Offline
`go test -race -count=1 ./client/...`, client vet, formatting and
`go run ./cmd/blueprint -json` passed. The interceptor did not close an
actual cursor, release a registration or simulate a process restart.

**Phase 6 fixed-binary index rebuild after revival:** `TestIndexFixedBinaryScan`
compared the incremental SSTables and a new baseline built directly from the
final five rows against the same DuckDB scan. Two NULL-bearing rows supplied
no key. The all-zero tuple had count two, the revived reversed tuple one;
two formerly indexed tuples had explicit zeros only on the incremental path.
With the prepared `ICEFLOW_DUCKDB_EXTENSIONS`, offline `make test-index-scan`
passed uncached under `-race`; tagged index vet and formatting passed. This
was fixture readback, not production index selection or publication.

**Phase 4 retained schema across exact metadata paths:** `TestExactMetadataSchema`
read the new file first. It selected the renamed, promoted and reordered schema
1 and retained schema 0 in the two-entry registry. The old path read last
had only schema 0 and matched the retained definition. Field-ID watermarks
were 4 and 3 respectively. The standalone first command of `make test-iceberg-metadata`
passed offline with the prepared `ICEFLOW_ICEBERG_PYTHON`; module vet and
formatting passed. No scan or strict historical-predicate comparison ran.

**Phase 3 snapshot streaming failure at the byte ceiling:** the growing-buffer
case of `TestSnapshotStreamLimit` received all 64 MiB, including final bytes
accompanied by a wrapped `sm.ErrSnapshotStreaming`. The reader returned nil
bytes and the exact sentinel. The existing clean, data-bearing EOF control
returned the complete different image. Offline `make test-cluster`, cluster
vet and formatting passed. This tests stream assembly, not installation,
a live NodeHost or recovery after a process crash.

**Phase 1 stale file close after slot reuse:** `TestNewFile` closed an old
file copy after a 1 KiB replacement took its slot, both alone and beside a
file whose removal had failed. The remaining ledger capacity stayed exact;
a one-byte creation returned `ResourceExhausted` without opening the scope
directory. The replacement still accepted its full payload and read back
correctly. Offline `make test-staging` passed (staging uncached, disk cached),
as did staging vet and formatting. No quota or crash-recovery behavior changed.

**Phase 7 held cursors at failed commit:** in `TestReferenceHeldCursor`, the
new cursor fetched its transaction's uncommitted 999 before a deferred key
violation failed `COMMIT` (`23505`). Fetching that cursor then failed with
`34000`, not EOF. A peer saw no 999, a fresh read saw the peer's replacement
200, and the earlier committed cursor still fetched the original 20 then EOF.
With `ICEFLOW_TEST_PG_DSN` unset and the prepared `ICEFLOW_TEST_PG_BIN`, offline
`make test-pg-held-cursor-reference`, tagged conformance vet and formatting
passed. This reference-only change postdates the portable aggregate below.

**Portable aggregate passed after the cursor-window change:** shell `29110`
exited 0 from offline `make blueprint`; log: `files/blueprint-post-window-3QfRmS`.
It compiled 39 test packages without executing them at the compile step,
ran selected portable tests, and verified corpus provenance and assertions
for 153 regression groups and 109 isolation specs. The tagged Phase 5 and 8
results below are separate; the aggregate did not exercise live Azure or
validate transaction isolation.

**Phase 5 native cursor gate:** with the prepared `ICEFLOW_ICEBERG_PYTHON`
and `ICEFLOW_DUCKDB_EXTENSIONS`, offline `make test-cursor-projection` passed
uncached under `-race` (65.669s). It ran cursor projection, request and
window fixtures and flat, grouped and window streaming RPC fixtures. The
native window uses two pages; it does not exercise page 128. This gate is
not part of `make blueprint`. Log: `files/cursor-projection-post-window-6PqNdr`.

**Phase 8 tag and branch sharing an old fork head:** in `TestStagedExpirationPolicy`,
the expired tag alone left snapshot 3 (main). Adding only a branch on snapshot 4
with a two-snapshot floor retained snapshots 1, 3 and 4, not main's intervening
snapshot 2. Both staged views dropped the tag; the base still resolved it. The
first command of `make test-iceberg-expiration` passed offline under `-race`
with the prepared `ICEFLOW_ICEBERG_PYTHON`; tagged module vet and formatting
passed. The other three commands were not rerun for this test-only change.

**Phase 5 cursor page-number growth:** `TestPageWindowNumberGrowth` advances
from page 0 through 128 without seeding private state. Its budgets come from
marshaling actual nonterminal responses with identical rows. At the exact
page-128 budget, replay needed no extra source call. At the page-127 budget,
page 128 returned `ResourceExhausted` without rows, and replay of page 127
returned `CursorLost`. Both schedules called the source 129 times. Offline
`make test-cursor-page` passed both race commands; query vet and formatting
passed. This tests the private window, not transport or durable resumption.

**Phases 2 and 7 same-key lookup after a pending observation:** the public
`TestGetTransactionResult` fixture now scripts `NotFound`, pending attempt 2,
a lookup deadline with no response, and finally committed attempt 2 with
`ResultExpired`. Each caller-initiated lookup sent exactly one outcome-only
request for the original key after the initial execution deadline. Offline
`go test -race -count=1 ./client/...`, client vet and formatting passed.
The interceptor supplied the outcomes; no service recovered or replayed a write.

**Phase 6 temporal index across a date boundary:** `TestIndexTemporalScan`
compared native timestamp equality with composite SSTable key probes for
`1970-01-01 05:44:59.999999+05:45` and `1969-12-31 20:30:00-03:30`.
The first instant had two historical rows, an explicit zero in the deletion
run and no entry in the rebuilt baseline. The second, one microsecond
later, had count one throughout. With the prepared DuckDB extensions,
offline `make test-index-scan` passed uncached under `-race`; tagged index
vet and formatting passed. Log: `files/index-temporal-offsets-ihG0p6`.
This compares fixture lookups with full scans, not production index selection.

**Phase 2 unary cursor fetch:** `client.TestFetchCursor`, mapped in
`blueprint.json`, observed one `FetchCursor` dispatch with the original
handle and page number in each case. Page 7 with EOF and an empty schema
was returned intact. Two `FailedPrecondition` statuses instead returned nil
pages and distinct typed query errors: nonpermanent `CursorLost` and
permanent `CursorExpired`. Offline `go test -race -count=1 ./client/...`,
client vet, formatting and `go run ./cmd/blueprint -json` passed. The unary
interceptor supplies these responses; no server-side expiry was simulated.

**Phases 4–5 wide predicate after promotion:** `TestEvolvedMetadataScan`
ran complementary predicates on `record_number` against the exact evolved
metadata path. The cutoff `2^32 + 1` has low 32 bits equal to the old file's
value. `<` returned `(NULL,1,"before")`; `>=` returned
`("new ID",4294967300,"after")`, with INT64 numbers in both results. With
the prepared Python and DuckDB assets, offline `make test-duckdb-iceberg`
passed all four selected tests uncached without `-race`; tagged native
fixture vet and formatting passed. Log: `files/native-iceberg-wide-cutoff-wXqp3F`.
This establishes native reader results, not Iceflow query compilation or pruning.

**Phase 8 compaction row-order control:** in the unpartitioned
`TestCompactionPreview` fixture, moving the first whole row to the end
preserved the row bag. `BuildFlatCompaction` accepted the sealed file and
`ReadFlatCompaction` decoded the rotated batch from the child image after
the source staging file closed. The existing changed-pairing and
changed-multiplicity controls still returned no output objects. With
the prepared Python and DuckDB assets, offline `make test-iceberg-compaction`
passed all five commands uncached under `-race`; tagged catalog vet and
formatting passed. Log: `files/compaction-rotated-rows-V98nKh`. This
extra candidate was not published or used in the pointer schedules.

**Phase 1 stale release and ledger admission:** `TestRefusalMetrics` now
probes the ledger as well as its meter after a replacement fills the
original ledger. Releasing a stale copy left the two-ledger total at 81
bytes (70 plus 11); a one-byte request returned no grant and retryable
`ResourceExhausted`, counted as `in_use`, not `capacity`. After replacement
release the original ledger granted all 70 bytes again. Offline
`make test-disk` passed under `-race`; disk vet and formatting passed.
No file was created and no physical space or cleanup was measured.

**Phase 3 replacement roster:** `TestPlacement` now contrasts replacing
node B's process outright with retaining both entries under the same node
ID. The replacement has its own incarnation, replica ID, client endpoint
and Raft endpoint. With the old entry absent all 24 table winners stayed
the same; with the old entry present as `REMOVED` the roster was refused.
Offline `make test-cluster` passed under `-race`; cluster vet and formatting
passed. This tests static placement, not live membership or incumbency.

**Portable aggregate passed after the savepoint reference change:**
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off GONOPROXY=none GOVCS='*:off' make blueprint`
exited 0 in shell `29055`, log `files/blueprint-post-savepoint-D6nYnI`.
The compile-only step built 39 test packages; selected portable tests passed
(some cached). Corpus verification checked provenance and assertions for
153 regression groups and 109 isolation specs, not transaction isolation.
Tagged native integration and private PostgreSQL results are recorded
separately below; this aggregate does not rerun them.

**Phase 7 cursor name reuse across rollback:** after the pinned cursor
transcript, `TestReferenceCursorSavepoints` closed a cursor for `SELECT 1`
inside a savepoint, replaced it with a cursor for `SELECT 2`, and fetched
2. After `ROLLBACK TO`, fetching again failed with `34000`, not an empty
result or the old cursor. A second rollback to the same savepoint recovered
the transaction; a fresh same-name cursor returned 3 and the session committed.
With `ICEFLOW_TEST_PG_DSN` unset and the prepared PostgreSQL 18.0 binaries,
offline `make test-pg-nested-savepoints-reference` passed both tests uncached;
tagged conformance vet and formatting passed. Log: `files/pg-savepoint-cursor-reuse-9QaT71`.
No pinned source spans changed and no Iceflow adapter ran.

**Protected UPDATE gate completed across two runs:** after the portable
admission command below, both remaining `make test-protected-update`
commands passed uncached with the prepared local Python and DuckDB assets.
The registered-writer and pointer fixtures ran under `-race` (625.761 s);
the protected UPDATE and cascade fixtures ran without it (35.660 s).
Log: `files/protected-update-tagged-VtAm0v`. These are fixture writes,
not evidence of production admission or multi-table isolation.

**Phase 6 cascade registration accounting:** after `AdmitWriter` and before
release, `TestCascadePairAdmission` decoded `control/lifetimes.pb` from fake
storage. Success left exactly the ID returned by the two-table writer. A
read-only child grant returned `Unauthorized`; a later head with unchanged
tables returned `PreconditionFailed`. Both left the registry empty. From
the root, offline `go test -race -count=1 -run '^Test(UpdateWriterRefusal|CascadePairAdmission|PairUpdateAdmission)$' ./service/catalog`
passed, as did catalog vet and formatting. This ran the first command of
`make test-protected-update`, not its tagged pointer or cascade execution
commands. No production writer or authority provider was enabled.

**Phase 8 table retention age boundary:** on the same five-snapshot fixture,
`TestExpirationCandidates` accepted `history.expire.max-snapshot-age-ms`
of `9223372036854775807` and returned no candidates. Increasing only the
property by one millisecond returned an error and a nil candidate list,
rather than falling back to the caller's one-millisecond age. With prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`, offline
`make test-iceberg-expiration` passed all four commands uncached under
`-race`; table I/O vet and formatting passed.
Log: `files/expiration-table-max-age-G6IUwM`. This tests candidate
selection, not deployment clock behavior or permission to delete data.

**Phase 2 catalog pagination across a revoked rename:** `TestCatalogCLI`
used the same UUID and rename as the visible-duplicate control, but removed
the renamed table's ACL on the second head. The original `tables-all`
finished in two pointer GETs with `items, orders`; a fresh invocation used
one GET and returned only `orders`. Leaving the grant intact still triggered
duplicate-UUID refusal without partial stdout. Offline `make smoke-catalog`,
tagged catalog vet and formatting passed. Log: `files/catalog-cli-hidden-rename-iLCzv8`.
This used fixture credentials and storage; it changes no authorization policy.

**Phase 4 manifest byte totals:** `TestDataTotals` compared the same
`total-files-size` of `18446744073709551615` against two inventories.
Two `MaxInt64` sizes plus one byte matched; changing only the last file
from one byte to two returned `CorruptMetadata`. With the prepared
`ICEFLOW_ICEBERG_PYTHON`, offline `make test-iceberg-manifests` passed
uncached under `-race`; tagged table I/O vet and formatting passed.
Log: `files/manifest-byte-total-max-sRKfop`. The boundary test used only
in-memory size declarations, not storage capacity or quota measurements.

**Parquet staging boundary:** `TestStageParquet` measured a successful
encode, closed it, then checked the same mapping with a reservation one byte
short. That attempt returned `ResourceExhausted` and a zero file and seal;
the exact-size retry in the same one-file scope succeeded with the expected
row count, field IDs and requiredness. With the prepared `ICEFLOW_ICEBERG_PYTHON`,
offline `make test-parquet-staging` passed both the table I/O and catalog
packages uncached under `-race`; tagged table I/O vet and formatting passed.
Log: `files/parquet-staging-exact-size-nRQ9t6`.

**Phase 5 filtered window at exhaustion:** `TestLocalProjection` now runs
`WHERE score > 1 ORDER BY id DESC, x` on `SELECT score AS id, id AS x, id AS x`.
The two matches tie on the output `id`. At limit one, offset one returned
`["2","3","3"]`; offset two returned an empty row list with the same three
ordered, typed columns, including both `x` labels. A separate full state
read after each query saw all four seed rows. With prepared
`ICEFLOW_DUCKDB_EXTENSIONS`, offline `make test-adapter-local` passed
uncached; tagged adapter vet and formatting passed.
Log: `files/adapter-local-filter-offset-jhpHFh`. This ran the local profile,
not a PostgreSQL differential comparison or production conformance adapter.

**Phase 3 snapshot reader count at EOF:** `TestProbeSnapshot` delivered the
encoding of 42 on its first read and EOF on its second. A zero EOF count
installed 42 only without a trailing byte. With one trailing byte, neither
zero nor a reported count of -1 installed an image: the register retained
value 9, its three updates and its original recovery flag. All three cases
made exactly two reads. The package in `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-cluster-snapshot` passed under `-race`; cluster module
vet and formatting passed. This tests a scripted reader, not Dragonboat's
snapshot files, a live NodeHost or crash recovery.

**Phase 5 adapter result boundary:** `TestObserveRead` checked a two-row
TIMESTAMPTZ receipt against literal protocol output: `0001-01-01 00:00:00+00`
and `9999-12-31 23:59:59.999999+00`. With a valid first row, a final value
one microsecond before or after the supported range yielded nil columns and
rows. From `service/testing/adapter`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=1 -run '^TestObserveRead$' .` passed; vet
and formatting passed. This exercised a synthetic completed RPC response,
not PostgreSQL, an Iceflow query, or production adapter conformance.

**Broader native read and recovery gate:** with the prepared
`ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off GONOPROXY=none GOVCS='*:off' make smoke-native-read` passed
all 13 tagged catalog cases uncached, without `-race`. This includes the
Phase 7 unpublished-record check below, plus durable read, projection RPC,
DELETE preview, interruption before Prepare, declaration, prepared and
renewed registrations, and publication refusal under fixture policy.
Log: `files/native-read-post-recovery-njoQrq`. No live storage or production
write authority was used.

**Phase 7 unpublished DELETE record:** `TestNativeDeleteOutcomeProcess`
now checks the losing snapshot by ID after a cold fence, a competing signed
successor at the same sequence, and rejection of the original pointer PUT.
The fixture still held the DELETE record, but the fresh Store observing the
winning head returned permanent `NotFound`, a zero snapshot ID and no record
key. The protected read of the winner still returned `[1,2]`. With the
prepared `ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off GONOPROXY=none GOVCS='*:off' make smoke-write-recovery` passed
all five cases; tagged catalog vet and formatting passed.
Log: `files/write-recovery-orphan-id-N5ESJg`. This is evidence about
committed ancestry in fake storage, not permission to delete orphan files.

**Phase 4 rename-swap file selection:** the PyIceberg fixture now checks exact
planned paths as well as projected rows. The parent selected the original
file for `renamed = 2`, the preview for `renamed = 91`; each pruned it for
the other literal. From `service/testing/duckdb`, with the prepared Python
and DuckDB extensions and offline module cache, `go test -race -count=1
-tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchemaBindings$'
github.com/element-of-surprise/iceflow/service/catalog` passed in default mode
(`files/schema-swap-file-selection-s0hKkw`). With `ICEFLOW_STRICT_HISTORICAL_SWAP=1`
it exited 1: only the historical comparisons differed. For 2 the scan planned
no file and returned nothing instead of marker 91; for 91 it planned the
original file and returned marker 91 instead of nothing. Strict log:
`files/schema-swap-strict-file-selection-PHhmYJ`. Keep this gate open.

**Portable aggregate passed after the Phase 6 index change:**
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off GONOPROXY=none GOVCS='*:off' make blueprint`
exited 0. The compile-only step built 39 test packages; the selected portable
tests ran, including the index fault seeds and cluster snapshot contracts.
Corpus verification checked provenance and assertions for 153 regression
groups and 109 isolation specs, not Iceflow ACID behavior. No live Azure or
NodeHost gate ran. Log: `files/blueprint-post-index-L2jKPJ`.

**Phase 8 full restore gate after the iceberg-go reader change:** with the
prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=2' GOPROXY=off GONOPROXY=none GOVCS='*:off' make test-iceberg-restore`
passed all six uncached race-detected commands. The fifth-version readback
ran in `TestEvolvedRestore`; the forward-restore and DuckDB-backed writer
and pointer tests passed on their own fixtures. No production restore ran.
Log: `files/restore-post-append-TpvCBM`.

**Phase 6 index count refusals:** `FuzzIndexCountBuild` reserves one input
byte for a scripted encoder error. Seeds distinguish a fault reached after
the exact key and payload budgets are used, a distinct-key refusal before
the faulty row, and a row-limit refusal before any encoding. The oracle
checks the visit count, error and absence of partial output.
From the root with `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off`,
`make test-index-sstable` passed under `-race`, and
`go test -parallel=2 -run '^$' -fuzz '^FuzzIndexCountBuild$' -fuzztime=10s ./service/index`
passed (17,026 executions). Index vet and formatting passed.
Log: `files/index-count-encoder-fault-bRKSPC`. This checks the private
counter, not index publication.

**Phase 8 independent post-append reader:** `TestEvolvedRestore` now reopens
the fifth exact local metadata version with iceberg-go. On the same head,
`marker = '91'` returned `(3,'91')` and `marker IS NULL` returned `(1,NULL)`
twice. The intervening integer field of the same name still reads as 91
under its earlier metadata. From `service/testing/iceberg` with prepared
`ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop -run '^Test(RestoreSchemaRegistry|EvolvedRestore)$' .`
passed; tagged vet and formatting passed. Log: `files/restore-go-mixed-append-ehxPss`.
This focused run updates the earlier four-version Go evidence, not the full
restore gate or an Iceflow restore execution.

**Phase 3 node ID reuse after ambiguous promotion:** `TestModelFencingCounterexample`
promoted D on C's former node with a new incarnation and replica ID. With
reports for A and C, a duplicate for A and a report for the wrong incarnation
of D, the stale ABC list appeared blocked, but B and D committed in the
original generation. As a separate control, adding the exact D report
blocked all modeled ABC, AB and ABD majorities.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-cluster-model`
passed under `-race`; cluster module vet and formatting passed.
Log: `files/cluster-fence-node-reuse-JhBvaF`. All reports and configurations
were fixture inputs; no NodeHost ran and no takeover was authorized.

**Phase 4 full metadata gate after the historical rename:** with the prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`, from the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-metadata`
passed all six commands uncached. The first ran the standalone Iceberg
fixture without `-race`; the remaining five ran under `-race`, including
the protected schema edits and `TestSchemaBindings` and `TestSchemaPointer`.
Log: `files/metadata-post-historical-rename-HsE4qN`. The optional strict
historical name-swap predicate check was not enabled; its separate limitation
remains open. No service was deployed.

**Phase 2 unresolved grant replacement:** `TestReplaceGrants` compared a
pending result with a scripted gRPC indeterminate-commit status. The latter
returned a non-permanent Iceflow conflict of type `IndeterminateCommit` and
no response. Each case dispatched exactly one unchanged request through the
unary interceptor with the original context and idempotency key.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4 -race -count=1' GOPROXY=off make test-clients`
passed both packages; client vet and formatting passed.
Log: `files/admin-unresolved-grants-Z4TNkR`. No RPC reached a server and this
does not establish the outcome of any real grant update.

**Phases 6–7 signed-zero cascade rollback:** after the unchanged pinned
`foreign_key.sql` excerpts committed `(0,-0)` in both tables, a supplemental
transaction changed the parent's second component to positive zero. Exact
binary64 checks saw `(0,0)` in both rows before rollback and `(0,-0)` in both
after `ROLLBACK TO` and commit. From the root with the prepared PostgreSQL
18.0 `ICEFLOW_TEST_PG_BIN` and `ICEFLOW_TEST_PG_DSN` unset,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4 -race' GOPROXY=off make test-pg-fk-zero-reference test-pg-fk-savepoint-reference`
passed both private socket-only reference gates; tagged vet and formatting
passed. Log: `files/pg-fk-zero-savepoint-mUPqi6`. No Iceflow adapter ran.

**Phase 1 reservation removal revision:** `TestReceiptRefusal` offered the
same installed revision-2 registry and no lease receipts for two proposed
removals. Skipping to revision 4 was permanently unsupported; the exact
successor at revision 3 remained retryable. Both stopped after a single
registry GET. From the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1 -run '^(TestReceiptRefusal|TestTicketFinalRevision)$' ./service/catalog`
passed; catalog vet and formatting passed. Log: `files/receipt-clear-revision-4j12gV`.
This exercises a private dispatcher over fixture storage, not a live lease.

**Phase 8 compaction preserves field pairings:** the preview fixture replaced
`(NULL,-8)` and `(-3,NULL)` with `(NULL,NULL)` and `(-3,-8)`, leaving the
two `(1,17)` rows and any identity partition value untouched. The independently
staged file had the same row count and per-column value multiplicities;
`BuildFlatCompaction` returned an error and no objects. With the prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-compaction`
passed all five race-detected commands; tagged catalog vet and formatting passed.
Log: `files/compaction-row-pairings-dF17m7`. Fixture storage only, not deployed
compaction or permission to delete inputs.

**Full native DuckDB gate after the SUM and MERGE changes:** from the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-duckdb-native`
passed uncached in all three packages: `service/testing/duckdb`, `cmd/project`
and `internal/localdb` within that module. Log: `files/duckdb-native-post-sum-rpNagc`.
The target runs without the race detector or interop tags. It complements
the focused race runs below; it does not exercise a deployed service or
complete either phase's release gates.

**Phase 5 duplicate maximum and distinct cancellation:** `TestIntegerRanges`
ran `[max,max,NULL,-max]` through `ProjectRows` for both signed widths.
`COUNT(x)` was three; the ordinary sum retained one maximum and the distinct
sum was zero, not NULL. The existing output checks verified INT64 for INT32
sums and DECIMAL(38,0) for INT64 sums. From `service/testing/duckdb`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1 -run '^TestIntegerRanges$' .`
passed; native fixture vet and formatting passed.
Log: `files/native-sum-distinct-zero-3yyJ4s`. Supplied rows and in-memory
DuckDB only; neither the full native gate nor a deployed query was run here.

**Phase 7 replay before durable-read recovery:** `TestReadResultStore` now
calls `Store.Replay` before `recoverPool` in all nine completion schedules.
It found the same principal, transaction and attempt each time. Dropping an
upload declaration, result or terminal status left the attempt pending;
an installed terminal status returned the original completion with
`UnsupportedOperation` for row replay, even if the cleanup write was dropped.
The fixture Blob journal showed only GETs and no result-payload GET during
each replay. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make smoke-durable-read`
passed all five cases under `-race`; catalog vet and formatting passed.
Log: `files/read-replay-before-recovery-48coLs`. No live storage or production
row authorization was exercised.

**Phase 1 partial cache fetch followed by a close failure:** `TestFetch` now
delivers a clean 200-byte prefix, then 100 bytes with a permanent
`ObjectUnavailable` error. The body was closed once and that close failed.
Both causes survived; no entry was returned. The caller's unsealed file
held only the prefix and kept its whole reservation until caller cleanup.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-cache-fetch`
passed under `-race`; cache vet and formatting passed.
Log: `files/cache-fetch-partial-close-ktHFJW`. Scripted Blob, real local
staging file; no public cache or live storage was exercised by this gate.

**Phase 3 snapshot write failure at stop:** `TestProbeSnapshot` checked
one write of the expected register bytes. With stop signaled inside the write,
`io.ErrClosedPipe` survived both a short and a full reported count. The
clean full-count stop still returned `sm.ErrSnapshotStopped`; a short count
without a stop or writer error still returned `io.ErrShortWrite`. The source
state was unchanged. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-cluster-snapshot`
passed under `-race`; cluster gate module vet and formatting passed.
Log: `files/cluster-snapshot-writer-stop-Agq0lX`. Scripted writer only, not
evidence of persisted bytes, live Raft behavior or crash recovery.

**Phase 4 historical projection after two fixed-field renames:** in the
`rename-fixed` fixture, `id = 2` returned one all-zero 16-byte value and
`id IN (1,3)` returned one high-bit value and one NULL. The only output
column had Arrow type `fixed_size_binary[16]` and the name for that view:
parent `payload`, preview `customer_key`, or `old_payload` when selecting
the original snapshot through the preview. From `service/testing/duckdb`,
with the prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchemaBindings$' github.com/element-of-surprise/iceflow/service/catalog`
passed. Log: `files/schema-fixed-historical-projection-Xleg3b`. The predicate
used the unchanged `id`; this does not resolve historical predicate binding
when two field names are swapped.

**Phase 2 transaction client refusals:** `TestExecuteTransaction` delivered two
`FailedPrecondition` statuses through the generated client's unary interceptor.
The facade returned either the complete table and owner redirect or the violated
constraint ID, with the corresponding permanent Iceflow error. Neither returned
a publication outcome, changed the dispatched request or dispatched it twice.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4 -race -count=1' GOPROXY=off make test-clients`
passed both packages; client vet and formatting passed.
Log: `files/client-refusal-dispatch-rGNgdU`. No live frontend or owner was contacted.

**Phase 6 partially NULL MERGE source keys:** `TestMaterializedCompositeMergeKey`
added `(NULL,0,0)`, `(0,NULL,0)` and `(0,0,NULL)` to four distinct non-NULL
keys. DuckDB counted three invalid groups before and after repeating the last
row; both source checks returned a permanent violation naming the target
constraint. With the prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-merge`
passed all four race-detected commands; DuckDB fixture vet and formatting
passed. Log: `files/merge-null-components-LVDJpC`. The new assertions use
inline fixture rows and do not establish deployed constraint enforcement.

**Phase 8 shared sequence-zero parent:** `TestExpirationCandidates` placed
parent 8 between its two children in the inventory, so the two parent links
go in opposite directions through the array. With both children at sequence
zero, main returned candidates `[1,3,9,8]` and excluded the unreferenced
side child 5. Changing only parent 8's own parent to 5 introduced a cycle;
the same planner returned an error and nil candidates. No deletion was run.
With the prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-expiration`
passed all four race-detected commands; tableio vet and formatting passed.
Log: `files/expiration-shared-zero-parent-Krsrul`. This test change follows
the aggregate run below.

**Portable aggregate passed after the cursor change:** shell `28842` exited 0
from `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make blueprint`.
It compiled 39 test packages without running them in the compile-only step,
then ran the selected portable gates (some cached). Corpus verification checked
provenance and assertions for 153 regression groups and 109 isolation specs.
Log: `files/blueprint-post-cursor-iuPTUo`. This run did not exercise tagged
Iceberg interop, private PostgreSQL, a live NodeHost or Azure.

**Phase 5 cursor schema order at EOF:** `TestPageWindowSchema` accepts an
independently frozen empty final page with the original duplicate labels and
ordered types. Swapping the two columns returns `InvalidArgument` and no page;
replaying the previous page then returns `CursorLost`. From the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-cursor-page`
passed both race-detected commands; query vet and formatting passed.
Log: `files/cursor-duplicate-label-order-PTzBwP`. No production code changed.

**Phase 3 membership read across a transient host failure:**
`TestReadMembershipOwnership` checks four calls on one reader. The host
returned a changed configuration with `ErrClusterNotReady` on the third
call; neither a stale membership nor that changed answer was returned.
The failed read left the host's maps and the two caller-owned answers
unchanged. The fourth call returned a distinct replacement configuration.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-cluster`
passed under `-race`; cluster vet and formatting passed.
Log: `files/cluster-membership-failed-read-s9d7PB`. Fake NodeHost only.

**Phase 1 space observation with a cleanup fault:** `TestObserveSpace`
injects `EOVERFLOW` from the query or a validly ordered report of 2-byte
blocks totaling `2^63` bytes. Each case opens, queries and closes once.
With `EBUSY` on close, both retain the cleanup cause and report permanent
`UnsupportedOperation` with `ErrUnsupported` and zero counters. The kernel
error case also retains `EOVERFLOW`. From the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-staging`
passed under `-race` (staging uncached, disk cached); staging vet and
formatting passed. Log: `files/staging-space-overflow-close-qlRgdt`.
No real filesystem overflow or physical quota was exercised.

**Phase 7 protected predecessor after a lost DELETE reply:** after
`TestNativeDeletePointerReplyLost` verified the committed receipt, two
fresh Stores observed the DELETE head and resolved the selected record
by snapshot ID. The predecessor's exact location and digest led to both
original rows; the installed record led only to row 2. Each protected
read used a distinct fixture client. With prepared `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make smoke-write-recovery`
passed all five cases; tagged catalog vet and formatting passed.
Log: `files/write-recovery-predecessor-I1DHpq`. Fake Blob and policy only;
no deployed recovery or retention guarantee follows.

**Phase 7 read receipt before a lost reply:** `TestLateReadReceipt` now
observes the same abandoned status request before application, after
application but before reply, and after the reply is discarded. The first
lookup was pending; the latter two agreed on the historical snapshot
and stored result reference. The dropped-write control remained pending
despite stored result bytes. The GET-only reader fetched no result rows.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make smoke-durable-read`
passed all five cases under `-race`; catalog vet and formatting passed.
Log: `files/durable-read-held-reply-81wsTV`. Fixture storage only, not a
live Azure outcome or a new source of read authority.

**Phase 6 zero-run manifest budget:** `TestNativeIndexBaseline` now checks
both `empty` and `one-sibling` captures with a one-byte run buffer. A
manifest budget one byte short returned `ResourceExhausted` and no build;
the exact budget reproduced the descriptor and manifest bytes with one
inventory entry, no run reference and nil run bytes. With the prepared
Python and DuckDB assets, run from the root:
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-index-baseline`.
Both race-detected commands passed; tagged catalog vet and formatting
passed. Log: `files/index-zero-run-manifest-99N3O0`. This is local build
and fixture evidence, not production constraint enforcement.

**Phase 8 recent fork under a short-lived ref:** `TestStagedExpirationPolicy`
staged the same one-hour global window and ref lifetime on main `1→2→3`
and fork `1→4`, with only snapshot 4 recent. The branch's count floor of
two retained `[1,3,4]`; the tag retained `[3,4]`. Both staged refs still
pointed to 4 with their original settings. Neither case requested FileIO
or committed metadata. With the prepared Python and DuckDB assets,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-expiration`
passed all four race-detected commands; tagged Iceberg vet and formatting
passed. Log: `files/expiration-recent-fork-714N98`.

**Phase 4 mixed-precision decimal boundary after reorder:** the native
reader compared `<` and `<=` against `-9999999999999999999999999999999999.9999`
on both the parent and reordered preview. The strict scan planned no file
and returned no ID; the inclusive scan planned only the widened append's
file and returned `[3]`. Neither scan projected `amount` or selected the
original `decimal(9,4)` file. From `service/testing/duckdb`, with prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchemaBindings$' github.com/element-of-surprise/iceflow/service/catalog`
passed. Log: `files/schema-decimal-reorder-min-Yqol5B`. This focused run
postdates the full metadata gate below; it exercised fixture storage only.

**Phase 7 aborted writer before rollback:** in both delayed-statement
schedules, `TestReferenceSerializableRelation` observed `40001` at the
guarded write, then `25P02` at a read on that connection. Before rollback,
a separate connection saw parent 1 and child 1 if the INSERT had committed,
or neither row if the DELETE had committed. With private PostgreSQL 18.0
`ICEFLOW_TEST_PG_BIN` and `ICEFLOW_TEST_PG_DSN` unset, run from the root:
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4 -parallel=2 -race -v' GOPROXY=off make test-pg-serial-skew-reference`.
All six tests passed; tagged conformance vet and formatting passed.
Log: `files/pg-serial-aborted-read-rChco9`. No Iceflow write path ran.

**Phase 2 swapped names between pages:** `TestCatalogCLI` held page two's
pointer GET while the fixture swapped the names of two still-readable
tables. The first invocation emitted no inventory. An independent read
after `sales/items` saw the original `items` UUID under `orders`, with no
continuation. Restarting with the same credential returned both swapped
bindings in two fresh page reads. From the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make smoke-catalog`
passed; tagged catalog vet and formatting passed. Log: `files/catalog-swap-pages-5TIlGZ`.
This was a fixture head change, not production DDL or a change to authorization.

**Phase 3 final-read fault on a replacement snapshot:** `TestStateMachineRecoverFailure`
delivers a valid revision-two retry in two reads over an installed pending
revision one. Clean EOF installs the retry; joining `io.ErrUnexpectedEOF`
to that same final EOF preserves the fault as a cause and leaves the
installed state and snapshot bytes unchanged. From the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-cluster`
passed under `-race`; cluster vet and formatting passed.
Log: `files/cluster-retry-fault-eof-1A7lj3`. This exercises the adapter
directly, not a live restart, quorum or authorization decision.

**Phase 1 retry followed by terminal cleanup failure:** `TestCloseScope`
injects a single refused file removal, then `EIO` on the parent close.
Both the second and third scope closes report `EIO` without the resolved
refusal. Both descriptors closed in creation order; the scope directory
was removed and the parent closed once. The full ledger capacity was
reservable at the end. From the root, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-staging`
passed under `-race` (staging uncached, disk cached); staging vet and
formatting passed. Log: `files/staging-close-transition-fxnfZr`.
No production code or crash-recovery behavior changed.

**Phase 6 fixed-binary counts after a NULL-only view:** the fourth
`TestIndexFixedBinaryScan` view retains five rows. Two still have a NULL
component; the `(0000,0000)` pair is new with count two and `(00ff,0000)`
returns with count one. Two masked keys still resolve to explicit zero
and a never-inserted pair remains absent. The independent DuckDB scans
matched the SSTable probes across all four views. With the prepared
`ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-index-scan`
passed under `-race`; tagged index vet and formatting passed.
Log: `files/index-scan-zero-revival-NdC9zS`. No production code changed.

**Phase 5 grouped NULL comparison and full gate passed on the third run:**
`make test-adapter-private-reference` exited 0 in shell `28753` with
`GOMAXPROCS=2` added to the environment below (package time 920.804 s).
Log: `files/adapter-private-group-null-p2-OX6s4C`. No action, state scan,
outcome check or deadline was changed. This pass does not diagnose the
earlier failures or establish production adapter behavior.

**Earlier attempts:** shell `28741`
exited 2 from `make test-adapter-private-reference` with the prepared PostgreSQL 18.0
binaries, Python and DuckDB assets, `ICEFLOW_TEST_PG_DSN` unset and
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off`.
Log: `files/adapter-private-group-null-uHejDY`. The first batch contrasts
`WHERE peer IS NULL` before grouping with `HAVING count(peer) = 0` after
grouping. Only the former retains the mixed score-2 group. The sequential
driver passed the result and state comparisons for batches 1–26. Batch 27
(eight grouped ordering queries, starting with `count(*) AS score`) produced
no comparison result: the child reported `local outcome command: context deadline exceeded`
after its one-minute budget, two killed processes and a nonempty cleanup
directory. Adapter request time was 61.237 s. Formatting and tagged vet
passed. The failure does not identify a row mismatch or establish why
the command timed out. Shell `28747` repeated the same command with the
same inputs and deadlines. Batches 1–110 matched, including batch 27.
Batch 111 (five actions) returned no reply: after 2.721 s the adapter
reported `signal: killed` with empty child diagnostics. The test took
1148.57 s, consistent with its subprocess deadline one minute before
the 20-minute test timeout, but the log does not identify the signal's
source. Exit 2; log: `files/adapter-private-group-null-retry-L9cJEK`.
Neither of these earlier runs passed the full gate.

**Phase 8 limited compaction readback:** `compaction_readback.py` now
projects only `marker` with `limit=1` and the predicate
`(id = 1 AND marker = -8) OR id = -3`. The first append planned its one
file but returned `[]`. The pre-compaction and replacement scans planned
both original files and the one merged file, respectively, and each
returned `[NULL]`. No file iteration order is required. After the portable
aggregate below, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-compaction`
passed all five commands with the prepared `ICEFLOW_ICEBERG_PYTHON` and
`ICEFLOW_DUCKDB_EXTENSIONS`. Log: `files/compaction-limited-residual-eGq1Bz`.
The independent reader exercised fixture metadata, not a deployed query.

**Portable aggregate passed after the restore fixture update:** shell `28722`
exited 0 from `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make blueprint`.
Session log: `files/blueprint-post-restore-8FVPOC`. It compiled 39 test packages
without executing them in that step, then ran the selected portable gates
(some Go results were cached). Corpus verification checked 153 regression
groups and 109 isolation specs. Tagged restore, private PostgreSQL and
live-cluster runtime tests are not part of this aggregate.

**Phase 8 full restore gate after the append:** all six race-detected
commands in `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-restore`
passed with the prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`.
Log: `files/restore-name-reuse-uCNtFj`. The append and field-ID checks
ran in the native `TestEvolvedRestore` fixture; the tagged catalog
forward-restore and DuckDB-backed writer and pointer tests used separate
fixtures. This does not establish production restore or write authority.

**Phase 4 full metadata gate:** `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-iceberg-metadata` passed all six commands with the
prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`.
The widened integer range cases ran in the protected schema-edit tests;
the final command separately passed `TestSchemaBindings` and `TestSchemaPointer`.
Log: `files/metadata-integer-widening-MGA0HR`. These are offline fixtures,
not evidence of production DDL or live Azure publication.

**Phase 8 full expiration gate:** shell `28705` exited 0 after
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-expiration`
with the prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`.
Session log: `files/expiration-repeat-preview-uq18EI`. All four race-detected
commands passed: native metadata and staged policy, Iceflow candidate
selection and child previews, protected expiration, and the registered
writer and pointer fixtures. The new reference and repeat-preview cases
exercise the first two commands respectively; no live Azure or production
deletion authority was exercised.

**Phase 2 full catalog smoke gate:** shell `28701` exited 0 after
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make smoke-catalog`.
Session log: `files/smoke-catalog-revoked-pages-rTQ7iO`. The race-detected
operator packages, `TestCatalogDaemon`, and all five selected catalog tests
passed, including `TestCatalogCLI` with both READ grants revoked between
pages. The daemon profiles tested loopback TLS and shutdown without a data
request; the separate RPC and CLI reads used fixture storage, not Azure.

**Phase 7 full serializability reference gate:** shell `28697` exited 0
after `make test-pg-serial-skew-reference` on the tree with both delayed
guarded statements. The log records six individual passes (balance, relation
and skew controls and their serializable schedules), package time 56.502 s:
`files/pg-serial-delayed-writers-OaOrQp`. Reproduce from the root with the
prepared private PostgreSQL 18.0 `ICEFLOW_TEST_PG_BIN`, `ICEFLOW_TEST_PG_DSN`
unset, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4 -parallel=2 -race -v'
GOPROXY=off`. No Iceflow adapter or multi-table write path ran.

**Phase 3 placement roster ownership:** `TestPlacement` passes a separate
backing array to the pinned `immutable.NewSlice`, which wraps rather than
copies it. After `newPlacement` returns, the fixture replaces every entry
in that array before requesting owners. Winners for tables 1–24 still
matched the independent expected sequences, and incarnation, replica,
endpoint, generation and epoch matched the original roster and placement
contract. From the root with `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off`,
`go test -race -count=1 -run '^TestPlacement' ./service/cluster` and
`go vet ./service/cluster` passed. No production code changed or NodeHost ran.

**Phase 4 widened integer range filters:** the Go-built metadata preview
keeps two INT32 Parquet files, one for each endpoint. PyIceberg's `<=`
scans at `-2147483649` and `-2147483648` planned zero and one file; `<`
at `2147483647` and `2147483648` planned one and two files. Readback
checked exact file identities, INT64 output type and all matching rows,
without assuming file iteration order. From the root with prepared
`ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop -run
'^TestProtectedSchemaEdit$' ./service/catalog` passed (63.844 s). No
production DDL, query pushdown or catalog publication was exercised by
these scans.

**Phase 1 failed seal after a clean prefix:** `TestSeal` contrasts exact EOF
with `EIO` on the same full-count final data read (100 bytes after 32 KiB).
Only EOF allowed the final one-byte probe. `EIO` returned zero `Content`
and retryable `TemporaryUnavailable` with the cause intact. Writes remained
disabled and the full charge stayed held; a fresh seal through a copy began
at offset zero and returned the full size and digest. From the root with
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off`, `make test-staging` and
`go vet ./service/internal/staging` passed. No production code changed.

**Phase 6 repeated index runs versus scan evidence:** `TestIndexSSTableRepeatedSpan`
uses three scan counts (`a:2, b:1, c:3`), two full runs and a prefix run.
Replacing either full run, or both, with a locally generated SSTable that
differs only in the logical count `b:0` returned `IndexUnavailable`; two
correct full runs passed. With `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off`,
`make test-index-sstable` and `go vet ./service/index` passed. The scan
counts are fixture inputs; no protected scan, Blob read or publication ran.

**Phase 8 Iceflow repeat preview:** `TestExpirationCandidatesRollback` now
reapplies the same policy to each nonempty preview in its reference table.
For the tag on the abandoned head, the first pass removed 3 and 9; for the
aged tag on the rollback target it removed only 9. Both preserved the
reference bytes. The next selection on each preview found no candidates,
and child construction returned nil without error, including for the aged
tag. From the root with `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off`,
`go test -race -count=1 -run '^TestExpirationCandidates' ./service/tableio`
and package vet passed. No protected read, publication or file deletion ran.

**Phase 8 reference-only expiration:** `TestStagedExpirationPolicy` stages
expiration on main `1→2→3` and fork `1→4`, with all snapshots seven days old.
The fork ref has a one-hour lifetime and a two-snapshot count floor. With
a one-hour global age window only snapshot 3 survived; changing only that
window to 30 days retained `[1,2,3,4]`. Both staged results had only the
main ref, and the original metadata still resolved the fork ref to 4.
From `service/testing/iceberg` with `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off`, `go test -race -count=1 -tags iceflow_iceberg_interop
-run '^TestStagedExpirationPolicy$' .` and tagged vet passed. No FileIO
was requested. This is native planning, not an Iceflow publication or GC run.

**Phase 5 private read differential passed:** shell `28657` exited 0 after
`make test-adapter-private-reference` with the prepared offline assets
(`TestPrivateLocalReadCase`: 811.158 s; log `files/adapter-private-hidden-count-usJtd7`).
The first batch projected only `score`: ordering by `count(*)` selected 2;
ordering by `count(peer)` selected 8 because the NULL peer did not count and
descending score broke the tie. The local fixture matched private PostgreSQL
18.0 on each result and the observed `items` state. Tagged vet also passed.
This is paired synthetic read evidence, not production adapter or ACID evidence.

**Phase 2 all read grants revoked between pages:** `TestCatalogCLI` holds
the second current-pointer GET while the fixture replaces the head, retaining
`items` and `orders` but removing both READ grants. The CLI returned just
the first page's `items` UUID after two pointer GETs. A fresh invocation
returned an empty inventory after one GET. From the root with `CGO_ENABLED=1
GOFLAGS='-mod=readonly -p=4' GOPROXY=off`, `go test -count=1 -tags
iceflow_daemon_smoke -run '^TestCatalogCLI$' ./service/catalog` and tagged
catalog vet passed. Loopback TLS and fixture storage only; no authorization
code changed.

**Phase 7 delayed child insert:** `TestReferenceSerializableRelation` now
delays either writer's guarded statement. When the DELETE committed first,
the later INSERT failed at the statement with `40001`; fresh reads saw
neither parent nor child. With only that COMMIT changed to ROLLBACK, the
later INSERT returned 1 and committed; fresh reads saw both rows. The pinned
reader saw the original parent and no child through both endings. From
`service/testing/conformance` with the prepared `ICEFLOW_TEST_PG_BIN` and
`ICEFLOW_TEST_PG_DSN` unset, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -race -count=3 -tags iceflow_pg_restart -run '^TestReferenceSerializableRelation$' .`
and tagged vet passed. This reference uses guarded SQL, not a declared FK or
an Iceflow writer. The aggregate below predates this edit.

**Earlier portable aggregate passed:** shell `28634` exited 0 after
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make blueprint` on
the tree through the Phase 3 owner-ordering cases. The compile-only step
built 39 test packages without running them. Corpus verification checked
provenance and assertions for 153 regression groups and 109 isolation specs.
Session log: `files/blueprint-owner-order-R8F3gw`. The tagged interop,
private PostgreSQL and live-cluster gates are not part of this result.

**Phase 3 owner ordering during restore:** `TestStateMachineRecoverFailure`
restored a revision-two retry onto the pending revision-one adapter. Three
otherwise identical replacements reversed the active owners, repeated the
last basis owner, or reversed the proposed changed owners. Each returned
permanent `InvalidArgument` and retained the original state and canonical
bytes. With `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off`, the portable
`make test-cluster` gate (47.895 s) and `go vet ./service/cluster` passed.
This exercises the adapter directly, not a NodeHost restart or quorum.

**Phase 1 disk ledger construction:** `TestNewMeter` gives each case its
own reader-backed SDK provider. Its last-value aggregation view targets
either the refusal counter, the reserved-byte up/down counter, or an
unrelated name. The first two returned `Internal` and no ledger; the
control granted exactly the 70 available bytes. No process-global meter
or production code changed. From the root with `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off`, `make test-disk` and
`go vet ./service/internal/disk` passed.

**Phase 4 compound filters after ADD:** the `add-on-decimal` preview now
projects only `id` while combining the absent `note` field with a stored
decimal equality. The fixture writer puts IDs 1 and 2 in the original
precision-9 file, and 3 and 4 in the widened file; only ID 4 has amount
12.3400. The four AND/OR scans returned the expected ID lists, including
all rows and no rows. From `service/testing/duckdb` with the prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1
GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1 -tags
'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchemaBindings$'
github.com/element-of-surprise/iceflow/service/catalog` passed (95.920 s).
These predicate results come from PyIceberg, not production query execution.

**Phase 6 count-builder capacity:** `FuzzIndexCountBuild` now gives each
input byte its own meaning instead of reducing it modulo five. The new
seeds fill a sorted prefix of seven three-byte keys: key 12 already exists,
while key 13 falls in a gap. With the key limit reached or all 77 payload
bytes used, the independent map oracle checks the first refused row and
absence of partial counts, or the full sorted counts after a duplicate.
From the root with `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off`,
`go test -parallel=2 -run '^$' -fuzz '^FuzzIndexCountBuild$' -fuzztime=10s
./service/index` passed 16,585 executions; `make test-index-sstable`
and `go vet ./service/index` also passed. No production index code changed.

**Phase 8 first append under a reused field name:** PyIceberg wrote string
`"91"` to field 3. On the resulting exact metadata, filtering that field
while projecting only `id` returned `[3]` for equality and `[1,1]` for
`IS NULL`. Reopening the pre-restore view and filtering integer field 2
returned `renamed = 2`. Only PyIceberg reads the new fifth metadata version;
iceberg-go still reopens the four original versions. From `service/testing/iceberg`
with the prepared `ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop -run
'^TestEvolvedRestore$' .` passed. The full gate recorded below was before
this extension. No production append, restore or schema change ran.

**Phase 8 name reuse after an evolved restore:** the native reference fixture
now re-adds the removed `marker` as string field 3 instead of adding an
unrelated name. PyIceberg projected just `marker` from one metadata version:
the pre-restore snapshot returned int64 `[91]` from field 2, while the
current view returned two string NULLs. Iceberg-go reopened all four
metadata versions and retained both restored rows after the schema-only edit.
With the prepared `ICEFLOW_ICEBERG_PYTHON`, from `service/testing/iceberg`,
`CGO_ENABLED=1 GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop
-run '^Test(RestoreSchemaRegistry|EvolvedRestore)$' .` and tagged vet passed.
The subsequent full `make test-iceberg-restore` run passed all six commands
(shell `28591`, session log `files/restore-name-reuse-fbjNSB`). In addition
to native readback it covered catalog planning and writer pins, integrity
rules, metadata construction, and tagged catalog forward-restore and DuckDB
pointer fixtures. Name reuse was exercised in the native fixture, not by a
production restore. The portable aggregate does not run this tagged gate.

**Full private reference gate passed:** shell `28581` exited 0 after
`GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-private-corpus-reference`
with `ICEFLOW_TEST_PG_DSN` unset and the prepared PostgreSQL 18.0 binaries
and isolationtester. Session log: `files/private-corpus-returning-V3Nyj3`
(package time 40.718 s). The updated selector ran `TestPrivateReturningEnd`
alongside the corpus report readback and other private controls. The report
covered 153 regression groups and 109 isolation specs; it is scoped to
PostgreSQL reference execution, not an Iceflow comparison or ACID validation.

**Phase 5 PostgreSQL reference for transaction endings:** `TestPrivateReturningEnd`
ran the same guarded UPDATE in three serializable transactions. The harness
retained `RETURNING i = 2` after explicit rollback, reported `division_by_zero`
at `operation:1` with no provisional results after the failing SELECT, and
retained the result on commit. Independent post-action reads of `t` returned
1, 1 and 2 respectively. From `service/testing/conformance` with private
18.0 binaries and `ICEFLOW_TEST_PG_DSN` unset, `CGO_ENABLED=1 GOPROXY=off
go test -race -count=3 -tags iceflow_pg_restart -run '^TestPrivateReturningEnd$' .`
and cgo-enabled tagged vet passed. The test is selected by `test-private-corpus-reference`;
only the new test was executed this turn. No corpus span or target execution was added.

**Phase 5 provisional result versus rolled-back state:** `TestCompareRollback`
parses one explicit transaction ending in ROLLBACK and dispatches its shape
to the inventory checker. All three synthetic replies matched the request
shape. Only `(returned,stored) = (2,1)` matched the comparison baseline;
`(1,1)` lost the provisional result and `(2,2)` falsely retained the change.
From `service/testing/conformance`, `GOPROXY=off go test -race -count=1
-run '^TestCompareRollback$' .` and module vet passed. Offline
`make test-conformance` passed. No database or external adapter executed
this schedule; the portable aggregate below predates this regression.

**Earlier portable aggregate passed:** shell `28554` exited 0 after
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make blueprint` on the
tree through the Phase 8 compaction count checks. The compile-only step built
39 test packages without executing them. Corpus verification checked provenance
and assertions for 153 regression groups and 109 isolation specs; the final
portable snapshot tests passed. Session log: `files/blueprint-compaction-counts-7OfwEf`.
Tagged interop and private PostgreSQL results below are separate runs.

**Phase 8 compaction counts across history:** the independent PyIceberg
reader now calls `count()` on the first append, last append and replacement.
`marker = 17` counted `[1,2,2]`, `marker IS NULL` counted `[0,1,1]`,
and `id IS NULL AND marker IS NULL` counted `[0,0,0]` despite the replacement
being a candidate file. On the identity-partitioned fixture, `region = 0`
counted `[2,4,4]` and `region = 1` counted `[0,0,0]`. With the prepared
Python and DuckDB assets, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-iceberg-compaction` passed all five commands (shell
`28550`). No production aggregation, deletion or storage authority was tested.

**Phase 1 read count versus descriptor failure:** `TestReadAt` now compares
an eight-byte buffer reported full alongside `EIO` with an impossible count
of nine alongside `EIO`. The former returned the eight correct bytes and
retryable `TemporaryUnavailable`; the latter returned zero and `Internal`.
Both retained the cause. After the fault was removed, each 600-byte file
accepted the suffix to its logical ceiling and sealed to the digest of the
original content plus that suffix. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-staging` and package vet passed. No physical read or
device failure was induced.

**Phase 2 name rebound at the continuation:** page one listed `sales/items`
under its original UUID. Before the second pointer GET completed, the fixture
replaced both entries with the former `orders` identity named `items`, with
its read grant intact. The continuation returned no more names. Starting
again with the same credential returned only `items`, now with the former
`orders` UUID, in one pointer GET. `GOPROXY=off go test -count=1 -tags
iceflow_daemon_smoke -run '^TestCatalogCLI$' ./service/catalog` and tagged
catalog vet passed. README.md documents the implication for comparing lists.
The head change was supplied by the fixture, not a production DDL operation.

**Phase 7 statement versus commit failure:** `TestReferenceSerializableRelation`
now delays the guarded DELETE, but not its transaction's reads of the parent
and empty child table. After the INSERT committed, DELETE itself returned
`40001`; after the INSERT rolled back, DELETE returned ID 1 and committed.
The original schedule still got ID 1 from both writes and `40001` at the
second COMMIT. The pinned observer retained its original view; fresh reads
checked both tables. With `ICEFLOW_TEST_PG_DSN` unset and the private 18.0
bin directory in `ICEFLOW_TEST_PG_BIN`, from `service/testing/conformance`
`GOPROXY=off go test -race -count=3 -tags iceflow_pg_restart -run '^TestReferenceSerializableRelation$' .`
and tagged vet passed. No foreign key is declared; no Iceflow transaction ran.

**Phase 6 nonempty table with no indexable rows:** `TestIndexFixedBinaryScan`
adds a third view in which one component of each previously indexable tuple
becomes NULL. DuckDB counted five physical fixture rows in every view.
The final two-record delta masked a duplicate count of two and a singleton;
their zero counts and the earlier retired key remained distinguishable from
the never-present all-zero tuple. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-index-scan` and tagged index vet passed. This tests
local SSTable lookup against full scans, not production mutation or publication.

**Phase 4 added-column-only projection:** in the `add-on-decimal` preview,
the parent control selected ID 2 for `amount IS NULL`, ID 4 for
`amount = 12.3400`, both IDs for their disjunction and none for `12.3399`.
The PyIceberg child scan requested only the new `note` column and returned
1, 1, 2 and 0 NULLs respectively, with Arrow `large_string` even for the
empty result. From `service/testing/duckdb` with the prepared Python and
DuckDB assets, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
go test -race -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop'
-run '^TestSchemaBindings$' github.com/element-of-surprise/iceflow/service/catalog`
passed (shell `28519`). This was a fixture metadata preview; no production
query, DDL or deployment gate was exercised.

**Phase 5 ordering belongs to the producing operation:** `TestCompareResults`
parses a transaction with a no-result DELETE followed by a SELECT over a
sorted subquery. Result 0 names operation 1. A permutation of `[NULL,"","a","a"]`
matched the unordered outer SELECT, failed with `ORDER BY i NULLS FIRST`
on that SELECT, and the ordered control matched. Each permutation has its
own row slice because comparison normalizes unordered rows in place.
The targeted race test and offline `make test-conformance` passed; the
latter verified 153 regression groups and 109 isolation specs. These are
synthetic observations, not PostgreSQL or Iceflow execution of the SQL.

**Phase 3 publication beside an exhausted epoch:** `TestStateMachineRecoverFromSnapshot`
now checks two children of the same restored proposal. The exact child activated
revision 1. Resetting only the unchanged table's epoch from `MaxUint64` to 0
instead returned a command refusal (not a replica halt); the adapter retained
the pending machine state and its canonical snapshot bytes. The expected
successful image is built from the child owners, not by replaying publication.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-cluster`
reported the package passed under `-race`; package vet and formatting passed.
This is portable adapter evidence only. The aggregate below predates these cases.

**Phase 8 unnamed fork retention:** `TestStagedExpirationPolicy` now compares
the same four-snapshot graph with only snapshot 4's timestamp changed. Main
remained at 3 in both staged results and was the only ref. The old unnamed
fork head expired; the recent one survived without parent 1. The fixture
requested no FileIO, committed nothing and left four snapshots in the base.
With the prepared interop assets, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-iceberg-expiration` passed all four race-tested commands
(shell `28494`); tagged Iceberg module vet passed. No file deletion was tested
by the new cases. The portable aggregate below predates them.

**Earlier cross-phase aggregate passed:** shell `28485` exited 0 after
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make blueprint` on
the tree through the mixed-size disk reservation test. Session log:
`files/blueprint-mixed-grants-T04dPH`. The compile-only step built 39 test
packages without executing them; corpus verification checked provenance and
assertions for 153 regression groups and 109 isolation specs. The final
portable snapshot tests passed. Tagged interop, private PostgreSQL and
Linux NodeHost runtime checks were not rerun by this aggregate.

**Phase 1 mixed-size disk reservations:** `TestReserveConcurrent` submits ten
9-byte and ten 11-byte requests against one 70-byte ledger. After all requests
finish, it sums the granted bytes, checks that no refused request fits in the
remainder, then reserves that remainder and verifies that one more byte is
refused. `GOPROXY=off go test -race -count=50 -run '^TestReserveConcurrent$' ./service/internal/disk`,
`GOPROXY=off make test-disk` and package vet passed. No filesystem quota or
fairness claim.

**Phase 2 competing head versus saved conflict:** `TestCatalogCLIConflict`
published a competing fixture head, then called `check-conflict` before the
prepared attempt was fenced. It observed a fresh status GET, empty stdout
and an outcome-not-established diagnostic. After fixture resolution and a
further head advance, the same transaction, attempt and expected head
returned the saved conflict receipt. The frontend made no mutations or
result-payload GETs. `GOPROXY=off go test -count=3 -tags iceflow_daemon_smoke
-run '^TestCatalogCLIConflict$' ./service/catalog` and tagged vet passed.
This is loopback evidence, not production fencing.

**Phase 6 fixed-width composite replacement:** `TestIndexFixedBinaryScan`
changes `(00ff,0000)` to `(0000,ff00)` with two distinct keys before and
after. Probes of the baseline and baseline-plus-delta matched independent
DuckDB BLOB counts. The old tuple was found at zero only in the second
view, unlike the never-present `(0000,0000)`; both copies of `(0000,00ff)`
remained. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-index-scan`
and tagged index vet from `service/testing/duckdb` passed. No catalog publication ran.

**Phase 4 fixed-binary range after rename and reorder:** the independent
reader checked `old_payload` on the parent and `payload` on the preview.
The source manifest had four values and one NULL for the field ID but no
lower or upper bound. Both `<` and `<=` against the 16-byte high value
planned the original file; the resulting ID lists were `[2,3]` and
`[2,3,4]` respectively. With the prepared Python and DuckDB assets,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-metadata`
passed all six commands. Log: `files/metadata-fixed-range-HHm9kW`. This is
fixture readback, not production DDL or authorization evidence.

**Phase 7 parent/child rollback controls:** `TestReferenceSerializableRelation`
now changes only the first writer's final command in each commit order. After
that writer rolled back, fresh reads still saw the original parent and no
child until the second writer committed. The pinned reader retained the
original rows through both endings. A fresh transaction on the rolled-back
connection retried its guarded statement and affected zero rows. From
`service/testing/conformance` with private PostgreSQL 18.0 and `ICEFLOW_TEST_PG_DSN`
unset, `GOPROXY=off go test -race -count=3 -tags iceflow_pg_restart -run '^TestReferenceSerializableRelation$' .`
and tagged vet passed. No Iceflow transaction or production provider ran.

**Phase 3 final snapshot write:** `TestStateMachineSaveSnapshot` injected
a wrapped streaming error on the fifth write, after the writer accepted
the last byte. The adapter returned `sm.ErrSnapshotStreaming` itself and
kept its ownership state and image unchanged. A separate save to a fresh
buffer reproduced the complete image after this and the earlier partial
writer failures. `GOPROXY=off go test -race -count=3 -run '^TestStateMachineSaveSnapshot$' ./service/cluster`
and package vet passed. No NodeHost, durable storage or automatic retry was involved.

**Phase 8 partition and row filters across compaction:** the region-zero
fixture checks `region = 0` and `region = 1` with both AND and OR against
`marker IS NULL`. The four predicates selected no rows, just `-3`, or the
complete four-row bag (including NULL and two copies of `1`), as appropriate.
PyIceberg checked exact file paths on both snapshots and returned only `id`,
not either filter column. With the prepared Python and DuckDB assets,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-iceberg-compaction`
passed all five race-detected commands; log `files/compaction-identity-filter-srhn7F`.
This is local readback evidence, not production maintenance or deletion authority.

**Phase 5 private read differential passed:** `localReadCase` compares
one-row windows inside the score-2 tie, changing only secondary sort direction.
Ascending selected `(2,1,1)` and descending selected `(2,3,3)` with labels
`id,x,x`. Both results and the full `items` state after each read matched
private PostgreSQL 18.0. Tagged vet passed. Offline
`make test-adapter-private-reference` exited 0 in shell `28441`
(`TestPrivateLocalReadCase`: 594.884 s); log `files/adapter-private-tie-8PxlcW`.
This compares synthetic fixture reads, not a production adapter or corpus replay.

**Earlier cross-phase aggregate passed:** shell `28433` exited 0 after
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make blueprint`.
Session log: `files/blueprint-eight-phases-hOUcDV`. This run includes the
Phase 6 count-builder change and the expanded corpus manifest: 39 root test
packages compiled without execution at the compile-only step, provenance
and assertions verified for 153 regression groups and 109 isolation specs,
and the final portable snapshot selection passed. The tagged catalog smoke,
native interop and private PostgreSQL results below are separate runs.

**Phase 4 promotion across historical layouts:** `TestPromoteMetadata` kept
default spec 0 empty and retained spec 1 with partition field ID 1000,
`bucket[8]`. A source ID of 7 allowed promotion of field 1 and preserved the
layout bytes; source ID 1 refused it. The negative partition and sort controls
now require a permanent `UnsupportedOperation`, not just any error.
`GOPROXY=off go test -race -count=3 -run '^TestPromoteMetadata$' ./service/tableio`
and package vet passed. This local fixture reads no rows and publishes nothing.

**Phase 2 unseen table renamed behind the continuation:** `TestCatalogCLI`
held the second pointer GET before send, installed the ordered fixture head
`[archived, items]`, then released the request. `tables-all sales 1` returned
only `items`; a fresh invocation returned `archived` and `items` with their
original UUIDs. Both invocations read the current pointer twice. The READ
grant did not change. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
make smoke-catalog` and tagged catalog vet passed. Loopback and fixture
storage only; this changed the test and operator guidance, not authorization.

**Phase 1 append counts alongside errors:** `TestWrite` uses the descriptor
seam to write a real prefix and then report a fault. For equal partial counts
it checked `EDQUOT` (retryable) versus `EFBIG` (permanent); for full count
plus `EIO` it required `TemporaryUnavailable` with the cause intact. After
filling only the unused room it checked the sealed size and digest and the
intact reservation. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
make test-staging` and staging vet passed. No physical quota or fault was
induced and no production code changed.

**Phase 8 live versus expired alias:** `TestStagedExpirationPolicy` held the
seven-day-old fork, both branch heads and their retention floors fixed. With
a one-hour ref lifetime the alias expired and only heads 3 and 4 remained.
At 30 days the alias survived and its count floor also kept fork parent 1.
The fixture compares each surviving ref (including optional policy fields)
with a separately decoded pre-staging copy. No FileIO was requested and
the transaction was not committed. From `service/testing/iceberg`,
`GOPROXY=off go test -race -mod=readonly -count=10 -tags iceflow_iceberg_interop -run '^TestStagedExpirationPolicy$' .`
and tagged vet passed. No production retention policy changed.

**Phase 7 reader rollback timing:** `TestReferenceSerializableBalances` now
holds the reader of `(0,20)` open until the second writer's UPDATE returns.
UPDATE failed with `40001`; after the reader rolled back, `SELECT 1` on the
writer still failed with `25P02`. Rolling back the writer removed its marker
and left balances `(0,20)`. By contrast, reader rollback before UPDATE let
the writer commit both the marker and `(-11,20)`. In `service/testing/conformance`
with private PostgreSQL 18.0, `ICEFLOW_TEST_PG_DSN` unset and `GOPROXY=off`,
`go test -race -count=3 -tags iceflow_pg_restart -run '^TestReferenceSerializableBalances$' .`
and tagged vet passed. This supplemental schedule did not run an Iceflow transaction.

**Phase 6 interior key at capacity:** `BenchmarkFullCountReversal/interior`
feeds the builder 4,096 ascending even keys, then a missing odd key before
the final row. At either limit the sorted-prefix search avoided map creation:
about 607,000 to 388,397 B/op and 4,148 to 4,129 allocations/op on darwin/arm64
(`go test -run '^$' -bench '^BenchmarkFullCountReversal/interior' -benchmem -benchtime=10x -count=2 ./service/index`).
Reviewed the ascending and descending search, the final-row insertion path
and nonfinal duplicate handling. `FuzzIndexCountBuild` passed 16,693 executions
against its independent count and refusal-row oracle. Offline `make test-index-sstable
test-index-scan` and index vet passed. The aggregate predates this change.
After the change, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
make test-index-baseline` passed with the prepared `ICEFLOW_ICEBERG_PYTHON`
and `ICEFLOW_DUCKDB_EXTENSIONS`: the native baseline (11.349 s) and registered
baseline, rewrite, index-set and indexed MERGE/UPDATE selection (23.425 s)
both ran uncached under the race detector. Session log:
`files/index-interior-baseline-AuDaux`. These are fixture observations, not
production constraint-enforcement or write authority.

**Phase 3 recovery with one exhausted table epoch:** the unchanged first
table belonged to B at `MaxUint64`; the second belonged to A at zero.
`TestStateMachineRecoverFromSnapshot` saved the pending move to B, restored
it into a fresh adapter, then rejected the move as uncommitted. The resulting
ownership and canonical image matched the original owners with revision 1
retired. The existing all-epochs-exhausted refusal remains the negative control.
`GOPROXY=off go test -race -count=3 -run '^TestStateMachineRecover(FromSnapshot|Failure)$' ./service/cluster`
and package vet passed. No NodeHost or catalog was started.

**Phase 5 integer UNION multiplicities:** the existing `pg-int8-set-multiplicities`
group now also checks the seven independent queries at `union.sql:7–19` against
the labels, rows and multiplicities in `union.out:5–53`. Only five queries
require row order. With the prepared private PostgreSQL 18.0 binaries and
isolationtester and `ICEFLOW_TEST_PG_DSN` unset, offline `make test-private-corpus-reference`
passed. Corpus `verify` passed; `gate` still exited 1 (inventory below).
This manifest update postdates the aggregate and adds no Iceflow execution evidence.

**Aggregate after the Phase 4 allocator checks:** shell `28357` exited 0;
session log `files/blueprint-allocator-Tzqofh`. Reproduce from the root with
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make blueprint`.
The compile-only step built 39 test packages; static accounting counted
1,169 declared contract tests, not 1,169 test executions. Corpus verification
covered 153 regression groups and 109 isolation specs. The final portable
snapshot tests passed. No live Azure or real NodeHost was exercised.

**Phase 4 ADD COLUMN allocation:** `TestAddMetadataAllocation` starts from
schema 0 with a higher historical schema still registered. The child extends
schema 0 at `MaxInt32` and uses `ice.MaxStructFieldID` for the new field.
With no schema ID left, the builder returns `UnsupportedOperation`; with
the same requested field ID already consumed, it returns `InvalidArgument`.
Neither refusal produces child bytes. Reproduce the focused check with
`GOPROXY=off go test -race -count=1 -run '^TestAddMetadataAllocation$' ./service/tableio`.
All six selections in `make test-iceberg-metadata` passed offline with the
prepared Python and DuckDB assets. Table I/O vet passed. The test is listed
in `blueprint.json`; its runtime result comes from the separate metadata gate.
It exercises metadata construction, not a live restore or catalog publication.

**Phase 2 noncommit receipt versus lookup failure:** `TestCatalogCLINoncommit`
held the transaction, attempt and expected reason fixed while losing one
fixture status GET reply. The CLI printed no receipt and reported that the
outcome was not established. A fresh invocation confirmed the original
`TemporaryUnavailable` reason. The fixture journal showed fresh status reads,
no result-payload GETs and no client mutations. `CGO_ENABLED=1
GOFLAGS='-mod=readonly -p=4' GOPROXY=off make smoke-catalog` and tagged
catalog vet passed. Session log: `files/smoke-catalog-5aNztd`. The daemon
ran on loopback; the receipt came from fixture storage, not Azure.

**Phase 8 forward restore at sequence exhaustion:** `TestBuildRestoreMetadata`
kept current snapshot 8 and historical schema 0 fixed. With one sequence
left, new snapshot 11 named 8 as its parent and both the new snapshot and
metadata recorded `9223372036854775807`. Raising only the current watermark
by one made the same restore fail with no metadata bytes. All six selections
in `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make
test-iceberg-restore` passed under the race detector with the prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`; table I/O vet also
passed. The new boundary case builds local metadata, not a deployed restore.

**Phase 8 aged refs on a rollback target:** `TestExpirationCandidatesRollback`
kept the target (3), lifetime (1 ms), caller policy and history fixed while
changing `saved` from a branch to a tag. The branch yielded no candidates
and no child. The tag yielded only 9; the child retained snapshots `[7,1,3]`
in source order, the exact refs and the log suffix `[3,1,3,7]` after the last
visit to 9. This is Iceflow's conservative preview, not the native planner's
ref-expiry policy. With the prepared `ICEFLOW_ICEBERG_PYTHON` and
`ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-iceberg-expiration` passed all four race-detected
commands. Table I/O vet also passed. No deployment or deletion was exercised.

**Phase 6 native index-baseline gate:** both commands in `make
test-index-baseline` passed after the ordered-prefix byte-limit change.
`TestNativeIndexBaseline` took 12.048 s; the tagged registered baseline,
rewrite, index-set and indexed MERGE/UPDATE selection took 23.799 s.
Reproduce from the root with the prepared `ICEFLOW_ICEBERG_PYTHON` and
`ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off`. Shell `28328` exited 0; session log:
`files/index-baseline-oTQbqy`. This gate is separate from `make blueprint`
and uses fixture storage, not a deployed catalog or Azure account.

**Phase 7 early-reader rollback control:** `TestReferenceSerializableBalances`
now changes just the end of the early reader's transaction. The reader saw
`(0,20)` in both cases. After reader COMMIT, the second writer got `40001`
at UPDATE and its marker disappeared on rollback. After reader ROLLBACK,
the writer updated one row and committed; a peer observed the marker and a
fresh reader observed `(-11,20)`. With `ICEFLOW_TEST_PG_BIN` set to the
prepared PostgreSQL 18.0 binaries and `ICEFLOW_TEST_PG_DSN` unset, run from
`service/testing/conformance`: `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=3 -tags iceflow_pg_restart -run
'^TestReferenceSerializableBalances$' .`. All three runs and tagged vet
passed. No Iceflow adapter or write path was exercised.

**Phase 8 tag expiry versus snapshot retention:** `TestStagedExpirationPolicy`
placed a one-hour tag on the week-old snapshot 2 in main's `1→2→3`
history. Both staged results dropped the tag; only main's two-snapshot
floor kept 2. The base retained its tag and all three snapshots, and the
planner requested no FileIO. From `service/testing/iceberg`, `CGO_ENABLED=1
GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=3 -tags
iceflow_iceberg_interop -run '^TestStagedExpirationPolicy$' .` and tagged
vet passed. This reference test is separate from the aggregate below.

**Earlier offline aggregate passed:** shell `28315` exited 0 after
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make blueprint` on
the tree through `FuzzReportSpace`. The compile-only step built 39 test
packages; corpus verification covered 153 regression groups and 109 isolation
specs. The final portable cluster snapshot tests passed. Session log:
`files/blueprint-aggregate-NyarXd`. The tagged Phase 8 test above ran separately.

**Phase 1 filesystem counter conversion:** `FuzzReportSpace` compares the
production division guard with full-width multiplication for each counter.
Seeds include a three-byte unit on either side of the signed byte limit
and a product of `2^64 + 2` with otherwise usable counters. Invalid reports
must return an error and all zeroes. From the root with `CGO_ENABLED=1
GOFLAGS='-mod=readonly -p=4' GOPROXY=off`, `go test -parallel=2 -run '^$'
-fuzz '^FuzzReportSpace$' -fuzztime=10s ./service/internal/staging` passed
28,652 executions. `make test-staging` and staging vet passed. The oracle
uses synthetic reports; it does not measure an actual filesystem or enforce quota.

**Phase 3 replay against a different parent record:** `TestRecoverySuffixReplay`
changes one digest byte in both the proposal basis's record and its child's
parent reference. That pair activates in its own history. In the original
history, while the successor is pending, replaying the pair was refused
without changing the image; replaying the original pair succeeded. The
fixture compares uninterrupted execution with recovery at every command
boundary onto inactive and divergent replicas. `CGO_ENABLED=1
GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=3 -run
'^TestRecoverySuffixReplay$' ./service/cluster` and portable cluster vet
passed. No NodeHost, Blob or production authority was involved.

**Phase 5 operand order in INTERSECT:** `pg-int8-set-multiplicities` now
selects `union.sql:149–150` and `union.out:419–433`. Actions 15 and 16
return the same three ordered int64 pairs with labels `q1,q2` then `q2,q1`.
The harness still observes the original table after each action. `go run .
verify` passed in the conformance module, and `make test-private-corpus-reference`
passed from the root (51.321 s) with the prepared PostgreSQL 18.0 binaries
and isolationtester, external DSN unset and `GOPROXY=off`. The release gate
still exits 1; the updated counts are under **Conformance inventory** below.

**Phase 4 reorder after same-name replacement:** `TestDropMetadata` passed
the ADD child into REORDER. `[7,1]` failed with `InvalidArgument` and no
child; `[10,1]` produced schema 3, preserved the three earlier schemas,
left `last-column-id` at 10 and kept the snapshot bound to schema 0.
The race-detected table I/O selection passed in `make test-iceberg-metadata`,
as did the protected catalog previews. Shell `28288` exited 0 after the final
tagged `TestSchema(Bindings|Pointer)` step (298.628 s) and table I/O vet.
It used the prepared `ICEFLOW_ICEBERG_PYTHON` and
`ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off`.

**Phase 2 revocation of an already-listed table:** `TestCatalogCLI` removed
the `items` grant while the second pointer GET was stalled. The two-page
listing returned `items` and `orders`; restarting `tables-all sales 1` with
the same credential returned only `orders` in one pointer GET. Both results
included the expected UUIDs and no continuation. From the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -count=1
-tags iceflow_daemon_smoke -run '^TestCatalogCLI$' ./service/catalog` and
tagged vet passed. This fixture uses loopback TLS and fake Blob storage,
not deployment grants. No production authorization behavior changed.

**Phase 6 byte-limit refusal:** a nonfinal reversal past the entire ordered
prefix no longer allocates a lookup map to discover that a known-new key
cannot fit. Two oracle seeds check the refusal row in opposite directions.
With one distinct-key slot spare and room one byte short, darwin/arm64
`BenchmarkFullCountReversal/byte-limit` went from about 606,920 B/op to
388,370 B/op (`-benchtime=100x -count=2`); the key-limit control stayed
near 388,360 B/op. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
make test-index-sstable test-index-scan` and `go vet ./service/index` passed.
This local change postdates the blueprint run below and publishes no index.

**Phase 7 guarded parent/child writes:** `TestReferenceSerializableRelation`
uses the same conditional SQL before and after the losing session's `40001`.
Each initial write returned ID 1. When tried again in a fresh transaction, the
insert selected no parent after a winning delete, or the delete found a child
after a winning insert. The fresh commit succeeded and a peer saw both tables
unchanged. With the private `ICEFLOW_TEST_PG_BIN`, `ICEFLOW_TEST_PG_DSN` unset,
and `GOPROXY=off`, `go test -race -count=3 -tags iceflow_pg_restart -run
'^TestReferenceSerializableRelation$' .` and tagged vet passed from
`service/testing/conformance`. This tagged reference result is separate from
the aggregate. No production retry is implemented or implied.

**Phase 8 branches sharing a fork head:** in `TestStagedExpirationPolicy`, an
expired branch and a live branch both pointed to 4. With main at 3, the
one-hour live branch retained snapshots `[3,4]`; changing only its window
to 30 days retained `[1,3,4]`. Both staged views removed the expired ref,
while the base still resolved it. The planner requested no FileIO. From
`service/testing/iceberg`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=3 -tags iceflow_iceberg_interop
-run '^TestStagedExpirationPolicy$' .` and tagged vet passed.

**Earlier offline aggregate passed:** shell `28255` exited 0. `make blueprint`
compiled 39 root test packages without executing them at that step, verified
provenance and assertions for 153 regression groups and 109 isolation specs,
and passed the final portable snapshot gate. Session log:
`files/blueprint-aggregate-Mfg0vp`. The tagged Iceberg and private PostgreSQL
fixtures above ran separately.

**Phase 1 disk reservation refusals:** `TestRefusalMetrics` now checks how callers
can distinguish cancellation from a demand that can never fit. With all 70 bytes
reserved, a canceled 70-byte request preserved `context.Canceled` and did not
increment `in_use`; a canceled 71-byte request counted toward `capacity` and
returned permanent `ResourceExhausted`. Neither returned a grant. `make test-disk`
and `go vet ./service/internal/disk` passed offline. This test measures logical
reservations, not filesystem space.

**Phase 3 last-revision recovery:** `TestRecoveryPrefixes` held the last possible
proposal pending and tried every byte cut of its activated snapshot. All proper
prefixes failed without changing the installed machine or canonical bytes. The
complete image installed the publication. Its expected state now comes from
applying `activatePending` to the maximum-revision proposal rather than assigning
the two revision counters directly. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=1 -run '^Test(RecoveryPrefixes|StateMachineRecoverFromSnapshot)$'
./service/cluster` and portable cluster vet passed. No NodeHost restart was exercised.

**Phase 4 filtered DROP readback:** the `drop-fixed` path of `TestSchemaBindings`
checked field 2's actual manifest metrics (four values, one NULL, neither lower
nor upper bound). On both the historical snapshot and the default child schema,
`IS NULL OR = literal` planned the original file and returned fixed[16] values:
three rows for the all-zero literal and just the NULL for the all-`ff` miss.
From `service/testing/duckdb` with the prepared `ICEFLOW_ICEBERG_PYTHON` and
`ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop'
-run '^TestSchemaBindings$' github.com/element-of-surprise/iceflow/service/catalog`
passed. This local readback postdates the blueprint aggregate and is not a
production DDL publication.

**Phase 6 local count construction:** `keyProjection.countKeys` now counts a
revisit to the first key of an ordered prefix directly at any capacity. The
distinct-key refusal for a *new* key outside a full prefix is unchanged. Two
new oracle seeds extend ascending and descending prefixes after that revisit.
`BenchmarkFullCountEndpoints` (darwin/arm64, `-benchtime=100x -count=2`)
went from 605,529 to about 387,050 B/op with one key slot spare; the full-prefix
control stayed at about 387,050 B/op. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-index-sstable test-index-scan` and index vet passed.
This postdates the blueprint aggregate and changes neither authority nor index publication.

**Phase 2 expected inventory:** `TestExpectedTables` now ends the same two-page
listing with an empty reply. Expecting just `a` returned its exact name and
UUID; expecting `a,b` failed with no result. Both used the first reply's token
exactly once. The README describes why matching the last expected binding need
not finish the command. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
go test -race -count=1 -run '^Test(ExpectedTables|ListAll.*|CheckTablePage)$'
./cmd/iceflowctl` and CLI vet passed. These scripted page cases postdate the
aggregate below and do not exercise an authentication provider.

**Previous offline aggregate passed:** shell `28207` exited 0 after `make blueprint`
on the tree through the paired set-returning projection reference gate. It used
the existing Go build cache and `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off`. The log is `files/blueprint-aggregate-xNypZB` in the session
directory. It compiled 39 root test packages without executing them at the
compile-only step, verified the 153-group/109-spec corpus, and passed the final
portable snapshot tests. It did not rerun the private PostgreSQL baseline,
tagged native interop or loopback CLI; their focused results are recorded below.

**Phase 5 paired set-returning projections:** `pg-int8-null-limit-offset` now
includes `limit.sql:138,144–145` and `limit.out:504–510,525–532`. The two int32
series advanced together, not as a Cartesian product. Only the second query
required descending order. The volatile start expression and both column labels
are unchanged; the neighboring EXPLAIN plans are not selected. Offline `verify`
and `make test-private-corpus-reference` passed on private PostgreSQL 18.0
(153 regression groups, 109 isolation specs). `gate` still reported 124,950
unclassified source lines and 319,286 unselected transcript lines; production
adapter and release evidence are still missing.

**Phase 7 fresh transaction after serialization failure:** `TestReferenceSerializableSkew`
reissued the losing UPDATE in a new serializable transaction on the same connection.
Both commit orders returned the exact `OLD` and `NEW` values for IDs 5 and 7,
independent of result order. The peer saw the first winner before the retry
committed and both changed rows afterward; ID 11 remained `banana`. From
`service/testing/conformance` with the prepared `ICEFLOW_TEST_PG_BIN` and no
`ICEFLOW_TEST_PG_DSN`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
go test -race -count=3 -tags iceflow_pg_restart -run '^TestReferenceSerializableSkew$' .`
and tagged vet passed. This exercised private PostgreSQL 18.0, not Iceflow replay.

**Phase 8 disconnected history:** in `TestExpirationCandidates`, snapshot 5
pointed to 8; both had sequence zero and neither was reachable from any ref.
The valid chain left main's candidates `[1,3,9]` unchanged. Making 5 the parent
of 8 created a cycle and returned an error with a nil candidate list, rather
than a partial list from main. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=1 -run '^TestExpirationCandidates' ./service/tableio`
and tableio vet passed. No catalog publication or file deletion was attempted.

**Phase 1 anchored cleanup:** `TestNewFile` now creates a directory with the
scope's name under the replacement parent before asking the scope for a file.
The replacement was still empty after creation. The test placed a sentinel there
with the new file's exact name; writes reached the original, and `Close` removed
the original scope and refunded its reservation without changing the sentinel.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make test-staging` and
staging vet passed. This tests an ancestor rename, not concurrent changes inside
an owned scope, crash recovery or physical disk quota.

**Phase 3 missing recovery authorization:** `TestBootstrapStore` removed just
the authorization referenced by the current generation record from the in-memory
Blob fixture after the fake host reported the exact signed voter mapping.
The second real Store observation refused; the checker made one membership
read, no retry and no current-pointer write. From the root, `CGO_ENABLED=1
GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1 -run
'^TestBootstrapStore$' ./service/cluster` and portable cluster vet passed.
This injected absence exercised neither a deletion API nor a live Raft group.

**Phase 2 listing across different heads:** `TestCatalogCLI` served `items`
from a head containing `items` and `orders`, then installed a head containing
only `shipments` (the former `orders` UUID) before the second pointer GET was
sent. `tables-all sales 1` succeeded with exactly `items` and `shipments`, their
expected UUIDs, no continuation, and two pointer GETs. Neither head had that
inventory. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test
-count=1 -tags iceflow_daemon_smoke -run '^TestCatalogCLI$' ./service/catalog`
and tagged catalog vet passed. These are fixture head changes, not DDL operations.

**Phase 6 temporal index:** `TestIndexTemporalScan` probes `1969-12-31
18:59:59.999999` at offsets `-05` and `-04`, holding all four other key
components constant. The historical counts were 2 and 1. After deletion,
the delta returned a found zero for `-05` and the rebuild omitted it; both
still returned 1 for `-04`. All seven probes matched native DuckDB counts in
all three views. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
make test-index-scan` and tagged index vet passed. This tests local SSTables
against explicit offsets, not named-zone rules, publication or enforcement.

**Phase 4 same-name replacement:** `TestDropMetadata` now feeds the DROP child
to ADD. The retired ID (7) and an unused ID below the watermark (8) returned
invalid argument and no metadata; ID 10 succeeded with the same name and type.
Both earlier schemas survived, the snapshot still selected schema 0, and the
replacement did not inherit the dropped column's metrics override. From the root,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1 -run '^TestDropMetadata$' ./service/tableio`
and tableio vet passed. This local metadata fixture postdates the blueprint run;
it did not read Parquet rows or publish a schema change.

**Phase 7 rollback of an earlier write:** `TestReferenceSerializableBalances`
inserts one marker on the second writer's transaction before it tries to update
X. The writer saw one row while a fresh peer saw none. In the early-read case
the update failed with `40001`; after rollback both connections saw zero
markers and the peer read `(X,Y)=(0,20)`. Both late-read controls committed
one marker and `(-11,20)`. From `service/testing/conformance` with the prepared
`ICEFLOW_TEST_PG_BIN` and `ICEFLOW_TEST_PG_DSN` unset, `CGO_ENABLED=1
GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=3 -tags
iceflow_pg_restart -run '^TestReferenceSerializableBalances$' .` and tagged
vet passed. This extended reference fixture did not execute an Iceflow write.

**Phase 8 rollback retention:** `TestExpirationCandidatesRollback` compares two
refs on abandoned head 1 with main at 7, both children of 3. At a one-snapshot
floor the branch held 3 and 9, leaving no candidates or preview. The tag allowed
candidates `[3,9]`; the preview retained the tag, snapshot 1 and its exact integer
extension `9007199254740993`, but only main's final visit to 7 remained in the log.
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1
-run '^TestExpirationCandidates' ./service/tableio` and tableio vet passed. No
catalog publication or physical deletion ran.

**Phase 5 correlated OFFSET reference passed:** the existing `pg-int8-null-limit-offset`
group now also selects `limit.sql:86–93` and `limit.out:342–361`. Review found
`ORDER BY` only inside the correlated subquery; the expected outer result is
one int32 `z` for each value from 1 through 10, with no order requirement.
The group passed all five actions on private PostgreSQL 18.0. The first full run
then failed during isolation cleanup: `DROP DATABASE` exceeded its 10-second
deadline. An unchanged `make test-private-corpus-reference` on a fresh private
instance passed in 43.250 s (153 regression groups, 109 isolation specs). No
cleanup deadline or assertion was relaxed. Offline verification passed and the
release gate remained blocked. This edit postdates the blueprint pass below.

**Offline aggregate passed:** `make blueprint` exited 0 after this round's updates
across all eight phases. The log is `files/blueprint-refresh-f_ihe4jb`; the fresh
private `GOCACHE` was removed. Reproduce with `CGO_ENABLED=1`,
`GOFLAGS='-mod=readonly -p=4'`, `GOPROXY=off` and a fresh private Go build cache.
The compile-only step built 39 root test packages. Corpus verification checked
153 regression groups and 109 isolation specs, and the final portable snapshot
test passed. This aggregate did not rerun the private PostgreSQL baseline, the
tagged DuckDB/Iceberg interop runs or the loopback catalog CLI gate.

**Phase 3 ETag-only ownership recheck:** `TestRecheck` held the snapshot, generation,
shard and table epochs (0 and 7) constant. It changed the fake catalog ETag either
before the first head read or once during the ancestor lookup. Both rechecks made
one shard read and three catalog calls, proposed nothing and left the record intact.
The stable replacement gave a permanent `PreconditionFailed`; the mid-read change
gave a retryable `TemporaryUnavailable`. Fresh admission then recorded the new ETag
and both unchanged epochs. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
go test -race -count=1 -run '^Test(Recheck|AdmissionStore)$' ./service/cluster` and
portable cluster vet passed. The ETag schedules used a fake catalog and host, not
the companion Store test, live Azure or a real NodeHost.

**Phase 1 mixed staging slots:** `TestNewFile` filled a two-slot scope, closed
the 256-byte file and injected one removal failure on the 512-byte file.
The scope accepted a 1,024-byte replacement into the released slot, then refused
a one-byte request without another directory open or removal attempt despite
1,536 free bytes. The ordinary scope close finished cleanup and the full
3,072-byte ledger was reusable. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-staging` and staging vet passed. This tests local logical
accounting, not physical quota or recovery of abandoned files.

**Phase 2 cross-page rename:** the loopback `TestCatalogCLI` moved `sales.items`
to `sales.merchandise` without changing its UUID or READ grant while the second
pointer GET was stalled before send. `tables-all sales 1` refused after exactly
two pointer GETs, with empty stdout and no credential in diagnostics. A separate
`tables sales 1 sales/items` then returned `merchandise` with that same UUID and
the `sales/merchandise` continuation in one GET: it was a valid page, not a lost
reply. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -count=1
-tags iceflow_daemon_smoke -run '^TestCatalogCLI$' ./service/catalog` and tagged
catalog vet passed. The rename is a fixture head change, not a production rename.

**Phase 6 composite-key revival:** `TestIndexBinaryScan` now probes a baseline and
two successive replacement runs. Across those views the empty tuple had counts
`1→0→2`, the middle zero was a found tombstone, and a never-seen key remained
absent. The last delta had just two entries: the revived key and `("a\0","b")`,
whose count fell from two to one; `("a","\0b")` was unchanged. All 39 lookup/scan
comparisons passed despite the DuckDB session's `nocase` default (the query explicitly
uses binary collation). `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
make test-index-scan` and tagged index vet passed. These are local SSTable reads,
not durable index publication or constraint enforcement.

**Phase 4 promoted decimal disjunctions:** `add_column_readback.py` checks
`IS NULL OR = literal` at the first snapshot, the second snapshot and the default
preview. The first always planned only the original file and returned its NULL.
Both later views planned both files: `99999.9999` also returned the maximum;
`99999.9998` was within the second file's bounds but yielded no extra row.
The Arrow column remained decimal(9,4) for both explicit snapshots and decimal(38,4)
for the preview. From `service/testing/duckdb`, with the prepared Python and DuckDB
extensions, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race
-count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchemaBindings$'
github.com/element-of-surprise/iceflow/service/catalog` passed. The basic
`TestProtectedSchemaEdit` selector does not run this decimal fixture.

**Phase 7 parent/child visibility:** `TestReferenceSerializableRelation` now observes
both relations in one statement, checking actual keys rather than counts. A read-only
snapshot retained `([1], [])` across the winner's commit and the loser's `40001`.
Fresh reads saw `([1], [1])` when the insert won or `([], [])` when the delete won,
including on the losing connection without reconnecting and on the observer once its
snapshot ended. From `service/testing/conformance` with the prepared `ICEFLOW_TEST_PG_BIN`
and `ICEFLOW_TEST_PG_DSN` unset, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
go test -race -count=1 -tags iceflow_pg_restart -run '^TestReferenceSerializableRelation$' .`
and tagged vet passed. This reference control has no declared FK and does not run Iceflow.

**Phase 8 live-fork age override:** `TestStagedExpirationPolicy` compares two
policies over main `1→2→3` and fork `1→4`, with all snapshots seven days old.
Main keeps a one-hour window; both branches use the same minimum of one.
A one-hour fork window kept `[3,4]`; changing only that window to 30 days
kept `[1,3,4]`. Both staged refs still pointed to their heads and neither
plan requested FileIO or committed. From `service/testing/iceberg`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1
-tags iceflow_iceberg_interop -run '^TestStagedExpirationPolicy$' .` and
tagged vet passed. This fixture is independent of Iceflow deletion authority.

**Phase 5 PostgreSQL reference:** `pg-int8-null-limit-offset` adds four autocommits:
create and populate `int8_tbl`, then run the upstream NULL `LIMIT` and NULL `OFFSET`
queries. Both matched the five-row bags with their original int64 columns.
Offline `go run . verify` and `make test-private-corpus-reference` passed (153 regression
groups and 109 isolation specs); use the prepared private inputs listed below.
The release gate still refused. This is separate from the local adapter pass below:
neither that adapter nor the earlier blueprint aggregate ran the new corpus group.

**Phase 5 private adapter comparison passed:** the first query pair in `localReadCase`
projects `score AS id, id AS x, id AS x` and orders by `id DESC` with `x` as tie breaker.
On the five-row fixture, `OFFSET 2 LIMIT 2` selected source IDs `1,3` for NULLS FIRST
and `3,9` for NULLS LAST. Both `x` columns and the observed source state after each query
matched private PostgreSQL 18.0. `make test-adapter-private-reference` exited 0 in the
offline environment described below (`TestPrivateLocalReadCase`: 1054.037 s;
log `files/adapter-private-window.nwzUOKRr`). Conformance vet with both test tags passed.
This fixture run postdates the blueprint aggregate; it is not production adapter evidence.

**Phase 8 tag on an expired fork head:** `TestStagedExpirationPolicy` stages expiration
with main at `1→2→3`, a branch at `1→4`, and a live tag on 4. After the branch expired,
the planner retained `[3,4]` at main's one-snapshot floor and `[2,3,4]` at its two-snapshot
floor. In each case only main and the tag remained; the uncommitted base still resolved
the branch. From `service/testing/iceberg`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop -run '^TestStagedExpirationPolicy$' .`
and tagged vet passed. This test postdates the aggregate and uses no FileIO or catalog commit.

**Previous aggregate passed:** offline `make blueprint` exited 0 on the tree through all
eight focused entries below. The run compiled 39 root test packages, verified provenance
and assertions for 152 regression groups and 109 isolation specs, and passed the final
portable snapshot gate. The 1,168 declared contracts are a static count. Reproduce with
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off` and a fresh private `GOCACHE`.
The log remains at `files/blueprint-private.FZOgZOwR`; the private cache was removed.
The separate tagged interoperability and PostgreSQL results below were not rerun by this gate.

**Phase 3 ownership snapshot stream:** `TestSnapshotStreamLimit` now starts with an
installed prefix one byte short of 64 MiB. The exact-limit extension matched the input
and mutating its first byte left the installed prefix unchanged. For a 64 MiB + 2
input the reader consumed one excess byte, refused with `InvalidArgument`, returned no
image and left one byte unread. From the root, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=1 -run '^TestSnapshotStream(Limit|Match)$' ./service/cluster`
and cluster vet passed. These are synthetic byte streams, not decoded ownership images
or evidence of live Raft recovery.

**Phase 5 empty CSV results:** `TestCSVSeedRoundTrip` distinguishes an empty result from
a row containing NULL. A retained zero-row batch and one empty terminal page both exported
`value\n`. Required and optional seed schemas each imported exactly one zero-row Arrow
string batch, preserving the target nullability; `value\n\N\n` instead imported one NULL
under the optional schema. From the root, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off go test -race -count=1 -tags iceflow_local_seed
-run '^TestCSVSeed(Binary|Civil|Decimal|Float|Size|Timestamp)?RoundTrip$' ./cmd/iceflowctl`
and tagged CLI vet passed. This tests local interchange, not a deployed query.

**Phase 4 integer membership predicates:** all six `IN` scans in the `promote` readback
passed. For `(0, INT32_MAX)` the first snapshot planned no file and returned a typed empty
result; the second and the default preview planned only the maximum's file. Adding
`INT32_MIN` selected the minimum's file wherever present. Both explicit snapshot reads
returned INT32, while the default preview returned INT64. With the prepared
`ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off
go test -race -count=1 -tags iceflow_iceberg_interop -run '^TestProtectedSchemaEdit$'
./service/catalog` passed. This tests protected local schema previews, not deployed reads.

**Phase 2 revocation between CLI pages:** `TestCatalogCLI` stalls the second page's
current-pointer GET before send, installs a signed fixture head revoking READ on
`sales.orders`, and releases that same GET. The loopback CLI exits successfully with
only the first page's `sales.items` identity and no continuation; the journal shows two
pointer GETs. Unlike a lost reply, this is a valid empty final page. Reproduce from
the root with `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -count=1
-tags iceflow_daemon_smoke -run '^TestCatalogCLI$' ./service/catalog`. It and tagged
catalog vet passed. Production authorization is unchanged; this was not a live Azure run.

**Phase 1 cross-scope partial refunds:** `TestCloseScopePartialRefund` now keeps a sibling
scope live across all three cleanup attempts. It claims each available byte, checking a
zero remainder each time; all three sibling files then seal with their original payloads.
Closing the sibling restores the full 3,072-byte ledger. The first run caught a premature
sibling close in the test; the corrected `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4'
GOPROXY=off make test-staging` and staging vet passed. Removal faults are injected on
real temporary files; no production cleanup or physical-quota behavior changed.

**Phase 7 referential controls:** the collector and `TestRelationHistoryIntervals` now
use the same `checkRelationControl` validator. The interval test checked 72 decisions
(three controls × six endpoint orders × four read pairs), with gaps in event ordinals.
Only the expected history for each control passed. `TestReferenceRelationControls` also
collected all three on socket-only PostgreSQL 18.0. From `service/testing/conformance`
with `ICEFLOW_TEST_PG_BIN` set to the prepared bin directory and `ICEFLOW_TEST_PG_DSN`
unset, `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1
-tags iceflow_pg_restart -run '^Test(RelationHistory(Intervals)?|ReferenceRelationControls)$' .`
and tagged vet passed. No Iceflow adapter ran.

**Phase 6 empty-to-NULL composite key:** `TestIndexBinaryScan` now compares historical
and replacement SSTable views with DuckDB after only the empty string becomes NULL;
the BLOB remains empty. The sole delta entry masks the former count of one without
inserting a NULL key. All 13 probes agreed with native equality in both views, including
the NUL-boundary pairs. `CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off make
test-index-scan` passed; after adding the exact delta-length assertion, the tagged
`TestIndexBinaryScan` passed again under `-race`, along with tagged index vet from
`service/testing/duckdb`. No production write or publication ran.

**Phase 8 restore tag predicates:** `restore_readback.py` now checks two conjunctions on
`before-overwrite`. Both parent tag scans planned only the source file: `renamed = 1 AND
marker IS NULL` returned `[1, 1]`, whereas `renamed = 1 AND marker IS NOT NULL` returned
no rows. Arrow filtering of the child's full tag read independently matched both bags;
the child did not run a filtered Iceberg scan. With the prepared `ICEFLOW_ICEBERG_PYTHON`,
`CGO_ENABLED=1 GOFLAGS='-mod=readonly -p=4' GOPROXY=off go test -race -count=1
-tags iceflow_iceberg_interop -run '^TestForwardEvolvedRestore$' ./service/catalog` passed
for the populated and empty parents. Session log: `files/restore-tag-null.j3P7Dcb4`.

**Private-cache blueprint retry passed:** after the Phase 3 address swap, `make blueprint`
exited 0 with a fresh private `GOCACHE`, `CGO_ENABLED=1`, `GOPROXY=off` and
`GOFLAGS='-mod=readonly -p=4'`. Session log: `files/blueprint-private.PkUMw8nc`.
It compiled 39 root test packages, verified provenance and assertions for 152 regression groups
and 109 isolation specs, and passed the portable snapshot test at the end. The 1,168 declared
contracts are a static count. The separate PostgreSQL reference and tagged readback results
remain separate; this was not a production adapter, live Azure or real NodeHost run.

**Phase 3 bootstrap membership:** in `TestBootstrapStore`'s recovered generation, the fake
host now has a schedule that swaps only replicas 1 and 2's signed Raft addresses. Replica 3
still matches the configured local voter. The actual checker over the fixture-backed Store
refused after one catalog observation and one membership read, with no second observation
or pointer write. Reproduce from the root with `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -race -count=1 -run '^TestBootstrapStore$' ./service/cluster`. It and cluster vet passed.
No live NodeHost, process identity or write permission was tested.

**Phase 8 sealed-deletion recovery:** `TestMaintenanceResumeLostReply` now presents the same
error at two different points. A completion stopped before delivery left both seal IDs, their
exact object references and their targets intact in a reopened catalog. A fresh pass applied
one completion but lost its reply; the next reopened inventory contained only the other seal.
Recovery dispatched that seal once and left the unsealed orphan alone. From the root,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3
-run '^TestMaintenance(ResumeLostReply|ResumeSealed|SweepInterrupted)$' ./service/catalog`
and catalog vet passed. These are manager/catalog boundary faults over fixture storage,
not an Azure deletion or process-crash test.

**Phase 6 native index probes:** `TestNativeIndexBaseline` now checks every non-NULL key in
the decimal and fixed[16] projection fixtures. The pre-promotion `-1.0001`, widened-file
`12.3400` and all-zero fixed value each counted once locally and in the installed index;
typed NULL continued to count zero. Separate protected scalar probes exhausted the fixture's
128 acquisitions, so the stored probes use the existing 4,096-tuple `CountsAt` request. It
used the same registration revisions as one verification; the fixture budget did not change.
With the prepared `ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -race -count=1 -tags iceflow_iceberg_interop -run '^TestNativeIndexBaseline$' ./service/catalog`
and tagged catalog vet passed. This tests fixture-installed files, not production publication.

**Phase 5 full reference passed:** a fresh socket-only PostgreSQL 18.0 run of
`make test-private-corpus-reference` exited 0 (package time 94.266 s). The test read back its
temporary report and checked it against the pinned revision and current manifest: 152 regression
groups and 109 isolation specs in one run, including the expanded `pg-int8-set-multiplicities`.
Use the prepared `ICEFLOW_TEST_PG_BIN` and `ICEFLOW_TEST_PG_ISOLATIONTESTER`, unset `ICEFLOW_TEST_PG_DSN`,
and set `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off`. The command log is
`files/private-reference.kUzQEKGt` in the session; it is not the JSON report. This supersedes the
two incomplete attempts below, not the missing production adapter, crash, or Azure evidence.

**Phase 5 bounded local reads:** `TestLocalProjection` now places NULLs explicitly on the
shadowing output label in `SELECT score AS id, id AS x, id AS x FROM items`. In descending
score order with `x` breaking ties, `OFFSET 1 LIMIT 2` returned source IDs `[1,3]` for
`NULLS FIRST` and `[3,9]` for `NULLS LAST`. The CLI preserved both `x` labels, column types
and ordered values; a separate typed transaction checked all four unchanged source rows
after each read. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-adapter-local`
and tagged adapter vet passed. This fixture postdates the aggregate below; it ran no PostgreSQL.

**Earlier shared-cache attempt:** the rerun after the Phase 3 address-swap case passed build
and vet but stopped at `contracts` compiling `service/cache`. The compiler reported missing
files under `GOCACHE`; a direct offline `go test -c -o /dev/null ./service/cache` failed
with missing cache files too. Session log: `files/blueprint-offline.4KHH1ZXK`.
The successful retry above required no change to the repository or cleanup of the shared cache.

**Earlier successful aggregate:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint`
exited 0 on the tree through the Phase 5 CSV size boundary. Session log: `files/blueprint-offline.C7PZZOOj`.
It compiled 39 root test packages, counted 1,168 declared contracts, verified corpus provenance and
assertions for 152 regression groups and 109 isolation specs, and ran the portable snapshot gate.
The CSV boundary, CLI smoke and native reader tests have separate tagged results below; this aggregate
did not rerun them. The later full PostgreSQL reference pass was a separate command.

**Phase 5 CSV import size boundary:** `TestCSVSeedSizeRoundTrip` uses two rows, with
131,068 embedded quotes in the second. Retained export and one-row pages agreed at 262,144
and 262,145 CSV bytes. The former imported both strings exactly; the latter returned an error
and nil IPC. From the root, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=1 -tags iceflow_local_seed -run '^TestCSVSeed(Binary|Civil|Decimal|Float|Size|Timestamp)?RoundTrip$'
./cmd/iceflowctl` and tagged CLI vet passed. The CSV selector in `smoke-local-server` includes
the case; no local server or PostgreSQL corpus run was started.

**Phase 8 expiration partition summaries:** `TestMetadataOnlyExpiration` passed with the prepared
`ICEFLOW_ICEBERG_PYTHON`. PyIceberg reopened the historical append and the retained delete snapshot.
For each manifest it checked the spec ID, each file's identity tuple and the exact eight-byte
little-endian lower and upper bounds, including the partition-1 tombstone; only partition 2 remained
in the child's scan. The fixture also compared the source warehouse bytes before and after.
From `service/testing/iceberg` run `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=1 -tags iceflow_iceberg_interop -run '^TestMetadataOnlyExpiration$' .`. No catalog publication
or physical deletion was exercised.

**Phase 2 incomplete CLI inventory:** with READ on both `sales` tables, `TestCatalogCLI`
let the first current-pointer GET succeed and dropped the reply to the second. The standalone
`tables-all sales 1` process made exactly two pointer GETs, exited unsuccessfully, emitted no
stdout and wrote a diagnostic without the bearer token. The unchanged-head success and the
later grant-removal cases passed too. Reproduce from the root with `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -count=1 -tags iceflow_daemon_smoke
-run '^TestCatalogCLI$' ./service/catalog`; tagged catalog vet also passed. Loopback TLS and
fixture Blob storage only, not a deployed catalog or a pinned multi-page read.

**Phase 7 balance reference controls:** `TestBalanceHistoryIntervals` uses six distinct,
nonconsecutive recorder ordinals. In addition to the generic serial-order oracle, it checks
both `checkBalanceControl` modes on every one of its 2,880 histories. The expected control
histories name the exact events and five reads: the early reader sees `(0,20)` before the
second writer returns; the late reader sees `(-11,20)` after it returns. Writes and final
balances are fixed. From `service/testing/conformance`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -count=1 -race -run '^Test(BalanceHistory|RelationHistory|SkewHistory|HistoryInput)' .`
and offline `go vet ./...` both passed. This compares classifiers offline; it collects no database history.

**Phase 1 staging below an existing file length:** in `TestFileSizeLimit` the disposable Darwin
child lowered `RLIMIT_FSIZE` to 11 bytes after the sibling had written 12. Another append wrote
zero bytes and returned `EFBIG`; a 13-byte read returned the original 12 bytes and exact EOF.
Exactly 1 KiB was free in the 3 KiB ledger, so the sibling still held its entire 2 KiB reservation.
After restoring the original limit, appending the suffix and sealing produced the expected full
payload. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1
./service/internal/disk ./service/internal/staging` and staging vet passed. No Linux run or
filesystem-wide quota is implied.

**Phase 3 snapshot lookahead:** `TestProbeSnapshotProgress` now distinguishes an EOF after
99 consecutive empty lookahead reads from a hundredth empty read. In both schedules the complete
11-byte register is already buffered. The latter must return `io.ErrNoProgress` without requesting
the offered EOF or changing the previously recovered register and its update count.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-cluster-snapshot` passed under
`-race`, and `go vet ./...` passed from `service/testing/cluster`. This is the
standalone module's test register, not recovery of a live ownership group.

**Phase 4 integer promotion file plans:** the protected INT32-to-INT64 metadata preview kept
the two original endpoint files. Equality at `-2147483648` planned only the first append's
file; equality at `2147483647` planned only the second. Zero lies between the table extrema
but in neither file's range and planned no files, as did the two literals one past either
endpoint. PyIceberg returned the matching endpoint or an empty INT64 column in each case.
With the prepared `ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -race -count=1 -tags iceflow_iceberg_interop -run '^TestProtectedSchemaEdit$' ./service/catalog`
passed. This tests the local reader, not production predicate pushdown.

**Phase 6 temporal index:** `TestIndexTemporalScan` now compares the historical run, a two-run
update and a rebuild with native DuckDB equality for all five composite-key components. Two
offset spellings of `1969-12-31 23:59:59.999999+00` counted twice before deletion. After deletion,
the old instant was a zero-count hit in the update and absent in the rebuild; its neighbor at the
Unix epoch still counted once in all three images. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
make test-index-scan` passed under `-race`. Tagged index vet passed from `service/testing/duckdb`,
the module that supplies the native driver. This is a local index oracle, not a production gate.

**Phase 5 earlier incomplete reference runs:** `pg-int8-set-multiplicities` now includes all four nested queries
at `union.sql:115–119` and `union.out:323–346`. The added actions compare three identically
labelled int32 columns by position. Offline provenance and assertion verification passed; the release
inventory below includes these spans and remains blocked. Two offline `make test-private-corpus-reference`
runs passed all 152 regression groups, including all 15 set-operation actions, but both exited 2.
The first timed out dropping the `pg-temp-schema-cleanup` database. The fresh retry passed that spec
and 42 more, then failed dropping the `pg-detach-partition-concurrently-1` database. Its private
server logged an immediate checkpoint, cancellation of the DROP ten seconds later, and checkpoint
completion after 58.667 seconds (31.255 seconds syncing). Its shutdown wait also expired, but the
log subsequently confirmed shutdown and `pg_ctl status` confirmed no server running. There was no
corresponding checkpoint trace for the first run. No timeout or durability setting was changed.
The later full pass above did not combine partial runs or change either prior outcome.

**Phase 8 direct tag projection:** `TestForwardEvolvedRestore` passed under `-race` with the
`iceflow_iceberg_interop` tag and prepared `ICEFLOW_ICEBERG_PYTHON`. In both parent profiles the
parent and child each projected only `marker` by tag name, preserving the field's schema and the
bag `[NULL, NULL, NULL, 17]`. No row filter was used on the child.

**Phase 6 replacement count limit:** `TestIndexFixedKeyCounts` changes `[-1,2,2,3]` to `[1,2,3,3]`.
At a four-key limit the builder returned the absolute counts `1:1`, `2:1`, `3:2` and the tombstone
`-1:0` in encoded order. At three both inputs still fit, but the replacement returned
`ResourceExhausted` and no entries. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-index-sstable`
passed under `-race`. This is a local build bound, not a production mutation.

**Phase 6 adjacent BIGINT keys:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-index-scan`
passed under `-race`. `TestIndexFixedKeyScan` distinguished two rows at `2^53` from one at `2^53+1`.
After deletion, both the zero-count entry in the two-run index and the miss in the rebuild agreed
with DuckDB's zero rows at the lower key; the upper key still matched once. This is a local
full-scan comparison, not authority to skip a production scan. Tagged index vet passed.

**Phase 8 restore tag file plans:** for restores over both populated and empty parents, the restored
child's unfiltered tag selected exactly the original file and the file added at the tag. On the
parent tag, `marker = 17` planned both files and returned key 3; `marker IS NULL` and `marker = 91`
each planned only the original file, returning `[1, NULL, 1]` as a bag and no rows, respectively.
With the prepared `ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test
-race -count=1 -tags iceflow_iceberg_interop -run '^TestForward(Data|Evolved)Restore$' ./service/catalog`
passed. This does not establish direct filtered tag scans on the child.

**Phase 3 snapshot stop at EOF:** `TestProbeSnapshotProgress` closes the stop channel during the
one-byte lookahead after a complete 11-byte register frame. A clean EOF returned `ErrSnapshotStopped`;
substituting `io.ErrClosedPipe` returned that exact error instead. Neither case installed the frame,
changed the prior update count or recovery flag, or made another read. `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off make test-cluster-snapshot` passed under `-race`; cluster gate module vet passed.
This exercises the portable register probe, not the production ownership adapter or a NodeHost restart.

**Phase 1 staging cleanup:** `TestCloseScopePartialRefund` follows 256-, 512- and 1,024-byte
reservations through three closes. The first reported both injected removal errors and retained
only the first and last files; the second reported only the last error and retained only that file.
The final close refunded the remaining reservation and removed the directory. From the root,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5 -run '^TestCloseScopePartialRefund$'
./service/internal/staging`, `make test-staging`, and staging package vet passed. This tests
logical accounting during caller-driven retries, not physical quota enforcement or crash cleanup.

**Phase 7 reader snapshot timing:** on private PostgreSQL 18.0, a SERIALIZABLE READ ONLY transaction
began before the second writer updated X but did not query until after commit. Both writers committed;
the reader and a fresh query both saw `(-11,20)`. In the early-query control the reader saw `(0,20)`
and committed, and the writer's UPDATE failed with `40001`. From `service/testing/conformance` with
the prepared `ICEFLOW_TEST_PG_BIN`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=3 -tags iceflow_pg_restart -run '^TestReferenceSerializableBalances$' .` and tagged vet passed.
This distinguishes BEGIN from first read in the reference fixture; it is not an Iceflow history.

**Phase 5 UUID interchange:** `TestCSVSeedBinaryRoundTrip` compares retained export with one-row
streamed pages and reimports the CSV through `LocalSeedIPC`. The UUID column retained its Arrow
extension type, its high-bit byte pattern in order, and the distinction between zero and NULL.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -tags iceflow_local_seed
-run '^TestCSVSeed(Binary|Civil|Decimal|Float|Timestamp)?RoundTrip$' ./cmd/iceflowctl` and tagged CLI
vet passed. This ran the CSV portion of `smoke-local-server`, not the local server.

**Phase 2 CLI pagination:** `TestCatalogCLI` ran the standalone `tables-all sales 1` against the
GET-only loopback TLS frontend. The same non-admin credential first returned the exact `items` and
`orders` identities (two current-pointer GETs), then only `items` (one GET) after the fixture removed
the `orders` READ grant. The grant changed between complete listings, not between pages. From the root,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -count=1 -tags iceflow_daemon_smoke
-run '^TestCatalogCLI$' ./service/catalog` and tagged package vet passed.

**Phase 8 compaction partition summaries:** PyIceberg reopened the manifest list and found the
default partition spec on every replacement manifest. The unpartitioned preview declared no partition
bounds; the identity fixture declared one non-null region summary with both bounds encoded as eight
zero bytes. With the prepared Python and DuckDB extensions, `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off make test-iceberg-compaction` passed all five commands under `-race`; session log:
`files/compaction-partition-summary.DlXts4`. This is local format evidence, not deletion or release evidence.

**Phase 6 filtered upserts:** private PostgreSQL 18.0 allowed the second input to update an existing
key when `DO UPDATE ... WHERE` skipped the first. Reversing those inputs failed with `21000`.
An independent connection saw the new value after success and the original after failure for both
an integer key and a `NULLS NOT DISTINCT` NULL key. With `ICEFLOW_TEST_PG_BIN` set as below,
`GOFLAGS=-mod=readonly GOPROXY=off make test-pg-unique-conflict-reference` and tagged conformance
vet passed. This supplements the pinned transcripts; it does not exercise an Iceflow writer.

**Phase 3 bootstrap observation:** `TestBootstrapStore` now publishes tables after the fake host's
membership read and before the second observation by the real catalog Store. The generation and voters
stay the same, but the initial activation snapshot is no longer current. The check failed as required
without a pointer write of its own. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=3 -run '^TestBootstrapStore$' ./service/cluster` and portable cluster vet passed. No NodeHost ran.
The latest aggregate below also ran the portable cluster package; the tagged Iceberg readbacks remain separate gates.

**Phase 4 widened decimal readback passed:** after promotion from decimal(9,4)
to decimal(38,4), `id < 0` selected only the first append and returned `-99999.9999`;
`id < 0.0001` selected both appends and also returned `0.0000`. `IS NULL` selected
only the first file and returned one NULL. The default tagged `TestSchemaBindings`
command below passed under `-race` with exact paths and typed row bags for all
eight predicates. The same preview now also filters both explicit snapshot IDs with `id < 0.0001`.
The first planned only its original file and returned the minimum; the second planned both files
and returned the minimum and zero. Both explicit scans returned decimal(9,4), whereas the default
scan of the same head returned decimal(38,4). The tagged `TestSchemaBindings` command passed
uncached under `-race` on the final fixture. Neither strict PyIceberg discrepancy was retested.

**Phase 2 metadata RPC verification passed:** `TestMetadataRPC` gives two fixture
tenants the same subject and swaps WRITE and REFERENCES between them on successive
heads. Only the current writer received the routing hint. Each `ResolveOwner` and
`InspectAccess` call fetched the pointer again; neither read a table file. Two
shared-cache attempts failed at package setup. With a private `GOCACHE`,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5
-run '^TestMetadataRPC$' ./service/catalog` and package vet passed. The private
cache was removed. This used loopback TLS, fixture identities and in-memory Blob storage.

**Phase 1 disk ledger remainder:** `TestReserveConcurrent` submits twenty
9-byte requests through copies of one 70-byte ledger. Seven succeeded, all
other calls returned retryable `ResourceExhausted` and no reservation, and the
remaining 7 bytes could be reserved before another byte was refused. From the
root, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=20
-run '^TestReserveConcurrent$' ./service/internal/disk`, `make test-disk` and
disk package vet passed. No physical disk usage was measured.

**Phase 8 compaction provenance:** `compaction_readback.py` now checks the two
source files against their respective append snapshots before comparing them
to the replacement's deletion entries. It checks manifest counts, rejects
duplicate or missing source paths, and checks snapshot ID, data sequence and
file sequence for each path. With the prepared Python and DuckDB extensions,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-iceberg-compaction`
passed all five commands under `-race`. This tests local metadata and Parquet
fixtures, not physical deletion or deployed maintenance authority.

**Earlier bootstrap aggregate:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint`
exited 0 after the same-generation bootstrap change. The session log is
`files/blueprint-bootstrap.2COatf`. Disk, staging, catalog, service, transaction and
portable cluster tests ran afresh under `-race` (the second disk invocation was cached). All 39 root
test packages compiled; corpus provenance and assertions verified for 152 regression
groups and 109 isolation specs. The aggregate did not rerun the PostgreSQL comparison,
tagged PyIceberg checks, tagged catalog CLI smoke, civil CSV smoke gate or live NodeHosts.

**Phase 7 balance controls:** after both writers committed on private PostgreSQL
18.0, the early REPEATABLE READ reader still saw `(0,20)` while a fresh read
saw `(-11,20)`. In the late-reader control, both reads saw `(-11,20)`. The
collector checks both before the reader commits and still observes final rows
afterward. From `service/testing/conformance`, with the prepared `ICEFLOW_TEST_PG_BIN`,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -tags
iceflow_pg_restart -run '^Test(ReferenceBalanceControls|BalanceHistory.*)$' .`
and tagged vet passed. This is PostgreSQL control evidence, not Iceflow isolation.

**Phase 5 civil date and time interchange:** `TestCSVSeedCivilRoundTrip`
checks one-row pages against retained export and exact civil text, then imports
that CSV and verifies day counts, clock microseconds and Arrow types. Cases
include midnight on the epoch, leap day 2000, and the four-digit year limits.
With the prepared DuckDB extensions, `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off make smoke-local-server` passed all five commands, and tagged CLI
vet passed. The new case ran in the CLI package under `-race`, not through
the smoke target's separate loopback process fixture.

**Phase 6 savepoint release:** in `TestReferencePartitionedUnique`, a writer
inserted key 2, established a savepoint, inserted `(1),(21),(21)` and released
the savepoint. It still saw all four rows; the observer saw none. Only commit
failed (`23505`, `parted_uniq_tbl_2_i_key`), leaving both leaves empty. With
the private PostgreSQL 18.0 binaries in `ICEFLOW_TEST_PG_BIN`, `GOFLAGS=-mod=readonly
GOPROXY=off make test-pg-unique-conflict-reference` and tagged conformance vet
passed. No pinned transcript changed and no Iceflow mutation was exercised.

**Phase 8 expiration predicate pruning:** the protected append readback now
compares exact file paths and projected values for five predicates at four
metadata/snapshot combinations. At the retained snapshot `id = 1` returned
`next_id = 2` from the original file, and `next_id = 1` returned `1` from the
later file. Their conjunction planned neither file. Reopening the first snapshot
from either source never planned the later file. With the prepared Python and
DuckDB extensions, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make
test-iceberg-expiration` passed all four commands under `-race`. This checks
fixture metadata expiration, not physical deletion or deployed retention policy.

**Phase 4 historical prune diagnosis:** the default tagged `TestSchemaBindings`
passed under `-race` with a check of the retained data file's path and decoded
stable-ID bounds: `[2,2]` for ID 1 and `[91,91]` for ID 2. Repeating with
`ICEFLOW_STRICT_HISTORICAL_SWAP=1` still failed: `renamed = 2` pruned the file
and `renamed = 91` kept it. In the prepared PyIceberg 0.12.0 installation,
`ManifestGroupPlanner._build_metrics_evaluator` passes `table_metadata.schema()`
to the evaluator, whereas `DataScan.projection` uses the explicit snapshot's
schema ID. No dependency or production code was changed. Reproduction commands
and the separate float discrepancy remain below.

**Phase 3 replay after successor activation:** `TestRecoverySuffixReplay` now
submits the same first publication both while its successor is pending (accepted)
and after the successor takes effect (refused). A late rejection naming the
activated successor was also refused; neither refusal changed the saved image,
and replay of the successor's exact publication still succeeded. The fixture
compares replies and ownership against uninterrupted execution after restoring at
each of 19 boundaries, from two starting states. `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off make test-cluster` and cluster vet passed. This is an in-memory
adapter test, not a live Raft restart or proof of generation authority.

**Phase 2 renames across a listing boundary:** `TestListTablesChangedHead` replays
`ns/t` after UUID 5 moves from `t` to `w`, UUID 4 moves from `z` to `b`, and
the peer receives READ on a new UUID 7 at `t`. The caller saw `w`, not `b`;
an earlier `ns/a` boundary still found `b`. The peer got an empty page after
`ns/t` but saw UUID 7 after `ns/m`. Each call read the current fixture head
once. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=10
-run '^TestListTables(ChangedHead)?$' ./service` and service vet passed.
This checks exclusive name ordering, not a pinned scan or deployed authorization.

**Phase 1 sibling scopes under descriptor pressure:** `TestDescriptorLimit`
now checks `NewScope` as well as `Scope.NewFile` in a disposable Darwin child.
With no descriptors free, `NewScope` returned no scope and retryable
`TemporaryUnavailable` wrapping `EMFILE`. With one free, an empty sibling opened,
its file creation failed with `EMFILE`, and its close freed the descriptor for
`ObserveSpace`. With two free the original scope used the full ledger again;
final cleanup left the parent empty. `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off make test-staging` and staging vet passed. No Linux run, service-wide
descriptor budget or filesystem quota is inferred.

**Phase 7 concurrent outcome reads:** `TestCoordinatorShutdown` admits both
`Resolve` and `Lookup` through copies of one coordinator, then releases their
scripted catalog calls in each order. After the first caller returned, shutdown
still timed out waiting for the second and new calls were refused. Final
shutdown completed after release; the callers received the original pending
receipt and indeterminate evidence alongside cancellation. From the root,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=10
-timeout=90s ./service/transaction` and package vet passed. No production
code, authorization decision or recovery fence changed.

**Phase 5 read differential passed:** batch 61 of the first run stopped at
adapter translation: `DISTINCT ON (id)` with `i.score AS id` cannot also return
`i.id` as the selected representative. This is an intentional boundary, not a
row mismatch. An adapter unit check now pins the refusal; the adapter suites
and tagged conformance vet passed. The revised differential projects a null
test determined entirely by the score key. With `i.score AS id`, the first two
scores were NULL and 1 ascending (NULLS FIRST), and 8 and 2 descending (NULLS
LAST). The offline `make test-adapter-private-reference` rerun passed in
623.780 seconds with the prepared PostgreSQL 18.0 binaries, Python and DuckDB
extensions. Each read also compared the full `items` state. This is a synthetic
read fixture, not an upstream corpus comparison or a production read.

**Phase 6 nested foreign key:** `TestReferenceForeignCloneOwnership` now probes
the same partitioned child at all three stages of the pinned detach/reattach
transcript. A valid insert reached leaf `fk_r_2_1`; updating only `p_jd` from
1 to 2 failed with `foreign_key_violation` before commit. After rollback the
child was empty and both tracked FK identities still matched the first stage.
With `ICEFLOW_TEST_PG_BIN` pointing to the prepared PostgreSQL 18.0 binaries,
`GOFLAGS=-mod=readonly GOPROXY=off make test-pg-fk-actions-reference` and
tagged conformance vet passed. No upstream span or Iceflow mutation path changed.

**Earlier placement aggregate:** From the root, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
make blueprint` exited 0 after the placement fix and evolved restore checks. The log is
`files/blueprint-152-placement.T10ouEJLn8` in the session folder. Staging and service
tests ran afresh under `-race`; the portable cluster package reused a cached result.
All 39 root test packages compiled, and corpus verification covered 152 regression
groups and 109 isolation specs. The static inventory counted 1,167 declared contract
tests. This run did not repeat the tagged PostgreSQL or Iceberg gates or run live
NodeHosts; both strict PyIceberg discrepancies recorded below remain open.

**Phase 8 evolved restore:** `TestForwardEvolvedRestore` ran the PyIceberg path
and row checks for both a populated and an empty current head. For each restore,
the source file and fresh replacement were distinct. `id = 2` planned only the
replacement on its respective table; both reads were empty. The null and non-null
predicates preserved the null and the duplicate ones on both tables. With the
prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off make test-iceberg-restore` passed all six commands
under `-race`. This is local restore evidence, not deployed recovery or write authority.

**Phase 4 historical rename swap:** the default tagged `TestSchemaBindings` passed under
`-race`. It checks direct predicates on the parent and current preview, and filters
materialized historical Arrow rows using the original names. To reproduce the separate
direct historical predicate discrepancy, set `ICEFLOW_STRICT_HISTORICAL_SWAP=1`
on the `TestSchemaBindings` command below with the same prepared Python and DuckDB
extensions. With `snapshot_id` set on the preview, `renamed = 2` planned zero files
instead of returning `marker = 91`; `renamed = 91` planned one and returned
`marker = 91` instead of no rows. The strict run failed on both comparisons.
Do not count the default run as a pass for historical predicate pushdown. This
is a private PyIceberg fixture result, separate from the float-midpoint discrepancy.

**Phase 3 placement handoff:** `TestPlacementOwnerCancellation` exercised the sole
candidate and a two-candidate weighted selection. Before the handoff check both
returned a process and nil error at the scheduled cancellation point; afterward
both returned the zero owner and a cancellation error. The live controls retained
their original winners. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make
test-cluster` and portable cluster vet passed. No NodeHost ran, and a selected
candidate is not an authority token.

**Phase 2 listing across tenants:** `TestListTablesChangedHead` replays `ns/m`
under two fixture principals differing only by tenant. On the same head they saw
`z` and `y` respectively, each without a continuation. Across subsequent heads
each lost visibility when its table became write-only; reusing the same token
made exactly one fresh `Current` call each time. From the root, `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5 -run
'^TestListTables(ChangedHead)?$' ./service` and package vet passed. The policy
was real; the identities and current views were fixtures.

**Phase 8 compaction file pruning:** `compaction_readback.py` now identifies the
first file from the first snapshot and the second from the next append. It compares
the exact planned paths (including multiplicity) and projected ID bags on both sides
of compaction. `marker IS NULL` returned `-3` from the second file; `id = 0` planned
that same file but returned no rows. Both planned the merged file after compaction.
With the prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-iceberg-compaction`
passed all five commands. These are private fixture reads, not deployed maintenance.

**Phase 5 temporal interchange:** `TestCSVSeedTimestampRoundTrip` sends wall-clock
and UTC columns through retained export, one-row pages and local CSV-to-Arrow import.
The columns traverse the civil endpoints and the epoch in opposite orders. IPC
preserved every microsecond and the distinction between no timezone and `UTC`.
From the root, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=3 -tags iceflow_local_seed -run '^Test(TimestampCSV|CSVSeed(Binary|Decimal|Float|Timestamp)?RoundTrip)$'
./cmd/iceflowctl` and tagged CLI vet passed. A subsequent `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off make smoke-local-server` exited 0. Its first
four commands ran under `-race`, including the timestamp case. Its fifth, without
`-race`, passed `TestLocalProcess` and `TestCanceledStartup`: the standalone CLI
read populated and header-only CSV seeds over loopback TLS, and the fixture
checked write refusal and shutdown. The timestamp boundary case ran in the CLI
test package, not over that endpoint. No deployed storage or identity was used.

**Phase 7 writer visibility:** `TestReferenceSerializableSkew` now reads the complete
fruit table on each writer after both updates but before either commit, then again
on the losing session after its commit fails. Each writer initially saw just its
own update; the losing session's fresh read saw the winner, while the pinned
observer still saw the original rows. Both commit orders passed with the private
PostgreSQL 18.0 binaries: `GOFLAGS=-mod=readonly GOPROXY=off make
test-pg-serial-skew-reference` with `ICEFLOW_TEST_PG_BIN` set. Tagged conformance
vet passed. This does not extend the history format or Iceflow mutation support.

**Phase 1 partial append:** `TestFileSizeLimit` now checks that the sibling file's
reported write count can be used as the offset into the original payload after
the child restores `RLIMIT_FSIZE`. The resulting 2 KiB file sealed with the
expected size and digest; a further byte was refused by the logical ceiling.
On Darwin, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=3 -run '^Test(FileSizeLimit|DescriptorLimit)$' ./service/internal/staging`
and package vet passed. Only the disposable child changed its soft limit.

**Phase 6 deferred uniqueness after partition movement:** `TestReferencePartitionedUnique`
checks SQLSTATE `23505` and the exact leaf constraint on both sides of a savepoint
rollback. Moving the inserted `21` to occupied `1` failed revalidation on leaf 1;
undoing that move failed revalidation on leaf 2. A separate session still saw
`[1]` and `[21]` after each failure. After another rollback, moving that same
tuple to `2` validated and committed. With the prepared `ICEFLOW_TEST_PG_BIN`,
`GOFLAGS=-mod=readonly GOPROXY=off make test-pg-unique-conflict-reference` and
tagged conformance vet passed. This supplements an existing reference case; the
mapped corpus count and Iceflow mutation coverage are unchanged.

**Phase 4 midpoint neighbors:** after the aggregate below, `TestSchemaBindings`
passed under `-race` with the prepared interop assets and the default environment.
For both float fixtures it checked file selection and the independent widened Arrow
result at all three thresholds, and the direct PyIceberg result just above the
midpoint. To reproduce, from `service/testing/duckdb` run `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -tags
'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchemaBindings$'
github.com/element-of-surprise/iceflow/service/catalog` with `ICEFLOW_ICEBERG_PYTHON`
and `ICEFLOW_DUCKDB_EXTENSIONS` set. Adding `ICEFLOW_STRICT_FLOAT_MIDPOINT=1`
still failed on `promote-float`: direct `<` scans returned `[]`, `[]`, and `[-0.0]`
below, at, and above `2^-150`, respectively. Each planned the original file; each
should return exactly `[-0.0]`. The strict run stopped before `promote-infinity`.

**Earlier intermediate-CA aggregate:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint`
exited 0 after the intermediate-CA and terminal-revision changes. Its log is
`files/blueprint-152-intermediate.j9J0mm` in the session folder. All 39 root test
packages compiled; the TLS, portable cluster, public cache and CLI suites passed.
The corpus verifier checked 152 regression groups and 109 isolation specs. The 1,166
declared contract tests are a static count, not a count of tests executed. The
aggregate did not run PostgreSQL reference transactions, PyIceberg or live Raft.

**Phase 2 mTLS client chains:** `TestLoadTLSHandshake` presents the same client
leaf with and without its intermediate CA to a server configured with only the
root. TLS 1.2 and 1.3 both verified the leaf → intermediate → root chain; without
the intermediate the server reported `x509.UnknownAuthorityError` for the
presented leaf and the client observed a remote alert. From the root,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-tls` and package vet
passed. The test used generated fixture certificates and in-memory connections.

**Phase 3 terminal revision recovery:** `TestStateMachineRecoverFromSnapshot`
now covers publication, not just rejection, at the last representable proposal
revision. The restored terminal image accepted its exact publication replay but
neither an earlier revision of that publication nor a successor assignment at a
used revision. Each decision checked the ownership state and canonical image.
From the root, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=3 -run '^Test(StateMachineRecoverFromSnapshot|RecoverySuffixReplay|RecoveryPrefixes)$'
./service/cluster` and package vet passed. No NodeHost or deployment was used.

**Phase 8 expiration manifest provenance:** `TestMetadataOnlyExpiration` now checks
the exact old metadata's `ADDED` entries against the retained snapshot's `EXISTING`
and `DELETED` entries, including manifest counts, file descriptors, snapshot IDs
and both sequence numbers. A separate in-memory control changed each of the three
provenance fields independently on each retained entry; all six changes were
rejected. With the prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-iceberg-expiration`
passed all four commands. This checks local metadata and files, not deployed GC.

**Phase 5 set-operation reference:** `pg-int8-set-multiplicities` combines the pinned
`int8_tbl` setup with `union.sql` lines 93–113. Its 11 actions cover setup, eight
ordered queries and the `FOR NO KEY UPDATE` refusal. The private PostgreSQL 18.0
run checked left-column labels and types, empty and duplicate rows, and failure at
the operation; it recorded `int8_tbl` after every action. With the prepared
`ICEFLOW_TEST_PG_BIN` and `ICEFLOW_TEST_PG_ISOLATIONTESTER`, `GOFLAGS=-mod=readonly
GOPROXY=off make test-private-corpus-reference` passed for 152 regression groups and
109 isolation specs. Offline `go run . verify`, `go test ./...` and `go vet -tags
iceflow_pg_restart ./...` also passed in `service/testing/conformance`. The latest
`make blueprint` verified this group's provenance and assertions. The typed adapter refuses set operations;
do not count these reference results as Iceflow coverage.

**Phase 7 history input:** `TestBalanceHistoryTerminalRead` supplies the final
byte of the same nonserial witness with exact EOF, unexpected EOF, or EOF joined
with a pipe failure. Only exact EOF yielded the serial-order violation; neither
failure caused another read. From `service/testing/conformance`, `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run
'^Test(BalanceHistory.*|HistoryInput.*)$' .` and package vet passed. This tests
the evidence checker, not transaction isolation on PostgreSQL or Iceflow.

**Phase 5 CSV float interchange:** `TestCSVSeedFloatRoundTrip` compares retained and
paged output byte for byte, imports it through `LocalSeedIPC`, and compares each
Arrow value's bits to the input. It is included in `smoke-local-server`. The focused
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -tags
iceflow_local_seed -run '^TestCSVSeed(Binary|Decimal|Float)?RoundTrip$' ./cmd/iceflowctl`
and tagged CLI vet passed. This did not rerun the full smoke target or address the
independent PyIceberg midpoint discrepancy.

**Phase 8 fork retention:** `TestStagedExpirationPolicy` now distinguishes branch
ancestry from snapshot sequence order. With main at 3 and a fork from 1 to 4,
staged metadata retained `[1,3,4]` for a live two-snapshot branch and `[1,3]`
for an expired branch with a tag on 1. The original metadata still resolved the
expired branch. From `service/testing/iceberg`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=3 -tags iceflow_iceberg_interop -run
'^TestStagedExpirationPolicy$' .` and tagged vet passed. No FileIO, catalog commit
or data deletion occurred.

**Phase 6 cross-partition uniqueness repair:** `TestReferencePartitionedUnique` now
tracks a newly inserted duplicate by its source key and tuple ID, moves it to the
other leaf, and immediately revalidates the constraint. A second connection checked
both leaves after insertion, after revalidation, and after commit. With the prepared
PostgreSQL 18.0 binaries and no external DSN, `GOFLAGS=-mod=readonly GOPROXY=off
make test-pg-unique-conflict-reference` and tagged conformance vet passed. This is a
supplemental reference transaction, not a new mapped corpus group or an Iceflow result.

**Phase 1 staging after process exit:** `TestScopeProcessExit` observed two distinct
3 KiB payloads at once: the child's abandoned file and the parent's sealed file
on a fully charged fresh ledger. After the parent closed its scope, only the child's
directory remained, its payload unchanged, and the parent could reserve all 3 KiB
again. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3
-run '^TestScopeProcessExit$' ./service/internal/staging` and package vet passed.
This shows an accounting limit, not physical allocation, durability or crash cleanup.

**Phase 2 stopped admission through the Go client:** the first receive on a public
query stream returned no page. Closing it and calling `ListTables` with the same
caller context and TLS connection returned no list. Both failures restored the
retryable resource `TemporaryUnavailable` classification before authentication.
From the root, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=5 -run '^Test(StopAdmission|ExecuteQuery)$' ./service/transport ./client`
and package vet passed. The TLS listener was in memory; no deployment was used.

**Phase 4 decimal reorder:** the independent reader now checks exact planned file
paths as well as projected IDs when filtering the renamed `amount` field across
physical `decimal(9,4)` and `decimal(38,4)` files. NULL, an original-file match,
a widened-file match and an in-range miss all agreed before and after reorder.
From `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -race -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop'
-run '^TestSchemaBindings$' github.com/element-of-surprise/iceflow/service/catalog`
passed with the prepared Python and DuckDB assets. The separate opt-in float
midpoint discrepancy remains open.

**Phase 3 publication replay:** `TestRecoverySuffixReplay` now holds the proposed move
and its publication fixed while varying only the retry revision. A retired revision
was refused before and after installation without changing the image; the current
revision activated and replayed successfully. Each saved command boundary was restored
onto both an inactive adapter and one with a divergent retry. From the root,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run
'^TestRecovery(SuffixReplay|Prefixes)$' ./service/cluster` and package vet passed.
This postdates the aggregate run below and started no NodeHost.

**Phase 7 crossed-key outcome reads:** both process fixtures now compare the child's
request journal with the identity path independently derived from the fixture scope,
authenticated principal and supplied key. Each crossed lookup sent exactly one GET
and returned `NotFound` with no receipt. After the aggregate pass below, from
`service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test
-count=1 -tags iceflow_duckdb_interop -run '^Test(ReadReceiptProcess|NativeDeleteOutcomeProcess)$'
github.com/element-of-surprise/iceflow/service/catalog` and tagged vet passed with
the prepared assets. The storage and credentials are fixtures, not deployment evidence.

**Earlier 151-group aggregate:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint`
exited 0 after the Phase 5 export-close change. All 39 root test packages compiled, and
the selected suites passed, including the CLI and public cache runtime under `-race`.
Corpus verification checked provenance and assertions for 151 regression groups and
109 isolation specs; it did not execute those cases against Iceflow. The inventory
still reports 73 mapped requirements, 1,166 declared contract tests, 24 panic stubs
and 1,136 handwritten exports without a production consumer. No aggregate job remains active.

**Phase 5 CLI export:** `TestLocalExport` now forces a close failure after writing the private
file. Publication returned `os.ErrClosed` without creating the destination; cleanup succeeded
and left the directory empty. From the root, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -race -count=3 -run '^TestLocalExport' ./cmd/iceflowctl` and package vet passed.
This is a local descriptor-failure check, not crash-durability or writeback evidence.

**Phase 8 restore accounting:** the PyIceberg readback now recomputes each overwrite
manifest's six file and row counts from its entries, including deleted files. Same-schema
and evolved restores passed over both populated and empty heads. The shared check also
passed the existing compaction preview and pointer fixtures. With the prepared Python
and DuckDB assets and offline module cache, run `TestForward(Data|Evolved)Restore` in
the root catalog package with `-tags iceflow_iceberg_interop`, and `TestCompaction(Preview|Pointer)`
in the same package from `service/testing/duckdb` with both interop tags. Both runs used
`-race -count=1`. This checks local Iceberg metadata, not deployed restore or physical deletion.

**Phase 6 `RETURNING WITH` alias errors:** `TestReferenceAliasReturning` matched
`returning.out:423–442` for an unknown qualifier, an alias matching the target,
repeated OLD or NEW, and a shared alias. A regular fixture table with the original
column types and defaults let a second connection check all committed values after
each statement. With the prepared private PostgreSQL 18.0 binaries and no external
DSN, `GOPROXY=off GOFLAGS=-mod=readonly make test-pg-returning-reference` passed
all four selected fixtures; tagged conformance vet passed. `cases.json` and typed
adapter coverage are unchanged.

**Phase 1 cache shutdown:** `TestCacheCloseHeld` now checks that closing one of two
handles during shutdown closes only its lease. Its retained reader returned zero bytes
and `InvalidArgument`; shutdown still returned retryable `TemporaryUnavailable` while
the other handle could read. Both tiers released their charges after the last handle
closed, and the disk fixture removed its file and scope. From the root, `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run '^TestCache(CloseHeld|CleanupRetry)$'
./service/cache` and package vet passed. These are fixture leases, not production authorization.

**Private read differential passed:** offline `make test-adapter-private-reference` exited
0; `TestPrivateLocalReadCase` took 900.170 seconds with the prepared PostgreSQL 18.0
binaries and no external DSN. On the five-row fixture, both shadowed-name queries matched
the oracle, including duplicate `x` labels, ordered values and the full table state after
each read. Tagged vet passed. No comparison job remains active. This is synthetic read
evidence, not an Iceflow mutation, upstream corpus execution or deployment gate.

**Phase 5 local adapter name binding:** in a query projecting `score AS id`, the WHERE
and ORDER BY uses of `id` resolved to different fields. The standalone CLI returned
source IDs 2, 3, 9 for `WHERE id > 1`, versus 1, 3 for `WHERE score > 1`. After each,
a separate typed read observed all four unchanged source rows. `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off make test-adapter-local` and tagged adapter vet passed.
This fixture used the local TLS service, not the PostgreSQL differential or a deployment.

**Phase 7 frozen replay input:** after `FreezeRequest`, the caller changed its wire key,
deadline and nested query label. `Execute` replayed the original command and request once
for each of the four cancellation cases; none dispatched an operation. From the root,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run
'^TestCoordinator(ReplayCancellation|RequestLimits)$' ./service/transaction` and package
vet passed. This tests coordinator ownership with a scripted catalog, not durable publication.

**Phase 6 decimal index rebuild:** a fresh `DECIMAL(38,4)` baseline omitted the deleted
maximum rather than storing its tombstone. Applying the same later SSTables to either
history gave the same native scan counts, including revival of one maximum and final deletion.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-index-scan` and tagged index
vet passed. This tests local count semantics, not a deployed index rebuild or mutation.

**Phase 8 branch expiry:** the pinned iceberg-go planner staged removal of an expired branch
without applying its two-snapshot minimum. Main could independently retain the branch head,
or a tag could retain its ancestor. The source metadata kept all three snapshots and the
original branch; the planner requested no FileIO. From `service/testing/iceberg`,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -tags iceflow_iceberg_interop
-run '^TestStagedExpirationPolicy$' .` passed. No transaction was committed and no file was deleted.

**Phase 2 admission after stop:** new TLS connections to both in-memory listeners reached
the same closed gate as existing connections. Unary and streaming probes, with and without
credentials, returned the typed retryable refusal before authentication; previously admitted
calls still completed. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3
-run '^Test(StopAdmission|PublicEndpoint|AdminEndpoint)$' ./service/transport` and package vet
passed. This tests transport admission, not deployment identity or write authorization.

**Phase 5 native midpoint check:** `TestMaterializedFloats` counted five distinct doubles
around the binary32 rounding midpoint versus two distinct floats in the paired column.
The Iceflow materialized aggregate path refused `double < 2^-150` with `UnsupportedOperation`
and no batch. From `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -race -count=3 -run '^TestMaterializedFloats$' .` passed. The input was a typed batch,
not an Iceberg scan; the strict PyIceberg comparison below is still open.

**Phase 4 open reader discrepancy:** PyIceberg 0.12.0's direct `id < 2^-150` scan of the
Go-generated float-to-double preview omitted negative zero. PyArrow 26.0.1 filtering the
unfiltered widened values returned exactly negative zero. The direct `id < 2^-149` control
also returned negative zero; equality at the midpoint returned no rows. The default tagged
`TestSchemaBindings` command in the fixed-field entry below passed under `-race`. Repeating
it with `ICEFLOW_STRICT_FLOAT_MIDPOINT=1` failed on `promote-float` as described. Keep this
strict comparison open. A follow-up default run checked that the midpoint plan contains
the first append's data file in both float fixtures. The strict run failed after planning
that file: `promote-float: midpoint scan planned the negative-zero file but returned []`.
In an isolated check using PyIceberg's file-schema binding and Arrow expression conversion,
the midpoint predicate became `id < 0` on the physical float32 field. This narrows the
reader issue to filtering after file selection; it does not establish production Iceflow behavior.

**Phase 7 conflict receipt identity:** the standalone `check-conflict` fixture held the
key and fence snapshot fixed and varied the expected transaction and attempt separately.
Both mismatches made a fresh status GET and returned no stdout. The matching receipt still
succeeded; no call fetched stored rows or wrote storage. `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -count=1 -tags iceflow_daemon_smoke -run '^TestCatalogCLIConflict$'
./service/catalog` and tagged vet passed. This is a loopback TLS check over fixture storage,
not evidence of production fencing.

**Phase 1 staging file replacement:** under the Darwin child's unchanged descriptor limit,
closing a sealed file freed enough descriptors, the sole scope slot and the full ledger
reservation for a replacement. Closing a stale copy again did not release the new charge
or disturb the new file's content. Scope close left the parent empty and the ledger reusable.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run '^TestDescriptorLimit$'
./service/internal/staging` and package vet passed. This tests process-local cleanup, not
system-wide exhaustion or crash recovery.

**Phase 3 truncated retry recovery:** the portable adapter refused every proper byte prefix
of a pending retry's canonical image without changing the installed rejection or its bytes.
The complete image restored the retry at its new revision. This complements the reverse case
of installing a rejection over a pending proposal. `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=3 -run '^TestRecovery(Prefixes|SuffixReplay)$' ./service/cluster`
and package vet passed after the latest aggregate run. No NodeHost or live quorum participated.

**Phase 6 partition moves:** the private PostgreSQL 18.0 `RETURNING` fixture now checks
committed row values and physical leaf placement after each of four autocommit updates,
not just after the fourth. Each statement still matches its pinned upstream output.
With the prepared `ICEFLOW_TEST_PG_BIN` and no external DSN, `GOFLAGS=-mod=readonly
GOPROXY=off make test-pg-returning-reference` passed, as did tagged conformance vet.
This postdates the aggregate pass below and adds no Iceflow mutation or typed adapter coverage.

**Earlier aggregate pass:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint`
exited 0 on Darwin/arm64 after the Parquet footer and expiration provenance changes.
It compiled 39 root test packages, ran the selected contracts (including the uncached
race-enabled CLI suite), and verified provenance and assertions for 151 regression groups
and 109 isolation specs. The report counted 73 mapped requirements, 1,166 declared contract
tests, 24 panic stubs and 1,136 handwritten exports without a production consumer.
The aggregate did not execute the tagged PyIceberg, PostgreSQL reference or live cluster
gates. The fixture runs below remain separate evidence.

**Phase 5 Parquet footer write:** `TestParquetFooter` compares a successful typed-empty stream
with two destination failures after successful terminal status. The encoder returned the
destination error even when every byte, including the closing `PAR1`, matched the successful
file. A partial final write left exactly the reference file minus its last byte. Reproduce with
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run
'^Test(ParquetFooter|ParquetStream|PrivateParquetStream)$' ./cmd/iceflowctl`. The test uses the
real encoder with a scripted receiver and writer, not a disk failure or live RPC.

**Phase 8 expiration provenance:** PyIceberg checked append snapshot IDs and manifest,
data and file sequence numbers through the original metadata, both parent snapshots and
the retained child snapshot. Expiring the first snapshot did not relabel its still-live
file as part of the second append. With the prepared `ICEFLOW_ICEBERG_PYTHON` and
`ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make
test-iceberg-expiration` passed under `-race`. This is fixture evidence for metadata-only
expiration, not permission to delete data.

**Phase 8 filtered compaction:** two cross-column OR predicates retained NULL and duplicate
multiplicities when projecting only `id`. PyIceberg planned two input files before the
replacement and one after it in both the unpartitioned and identity-partitioned fixtures.
The final tagged `TestCompaction(Preview|Pointer)` command of `make test-iceberg-compaction`
passed offline under `-race` with the prepared Python and DuckDB assets. This is independent
reader evidence, not production compaction, predicate pushdown or authority to delete files.

**Phase 7 conflict receipt recheck:** `TestCatalogCLIConflict` now withholds the fixture
transaction status after a successful `check-conflict`. The same GET-only frontend refused
the identical request without a receipt, then confirmed the original conflict after the
bytes were restored. Each call fetched status; none fetched result rows or sent a mutation.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -count=1 -tags iceflow_daemon_smoke
-run '^TestCatalogCLIConflict$' ./service/catalog` and tagged vet passed. This tests
observation of fixture evidence, not storage repair or production fencing.

**Phase 4 decimal predicate bounds:** `TestSchemaBindings` passed under `-race` with PyIceberg
checking file counts and typed rows after a metadata-only precision increase. It distinguishes
an absent in-bounds value (one file planned) from literals one scale unit beyond either old
endpoint (no files planned). Reproduce with the tagged `TestSchemaBindings` command in the
fixed-field entry below. This is independent reader evidence, not Iceflow predicate pushdown.

**Phase 3 proposal revision exhaustion:** a portable ownership adapter restored a fixture
snapshot at the last representable revision. An exact pending replay and a rejection both
succeeded in separate cases; once retired, neither that revision nor revision one could be
proposed again. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3
-run '^TestStateMachineRecoverFromSnapshot$' ./service/cluster` and package vet passed.
This checks callback state and canonical bytes, not live Raft or authority to start a node.

**Phase 5 Parquet export:** `TestPrivateParquetStream` checks the real private file before
and after a terminal transport failure. Its bytes stayed identical to the first row group's
prefix even after a second full group arrived on a page marked EOF. Cleanup left the directory
empty. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3
-run '^Test(PrivateParquetStream|ParquetStream)$' ./cmd/iceflowctl` and CLI vet passed.
The receive callback was scripted; this establishes no server or crash-recovery behavior.

**GET-only integration:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make smoke-catalog`
passed after the public-route and client lookup changes. The daemon fixture used temporary TLS
material and made no data request. The separate metadata RPC and CLI fixtures exercised outcome
reads against fixture storage, not Azure. The current corpus gate result is in Production blockers.

**Phase 6 cross-partition `RETURNING`:** `make test-pg-returning-reference` passed all three
fixtures with the prepared PostgreSQL 18.0 `ICEFLOW_TEST_PG_BIN`, `GOPROXY=off`,
`GOFLAGS=-mod=readonly` and no external DSN. `TestReferencePartitionReturning` compares the
pinned transcript through the cascading drop, and checks committed values and leaf placement
independently after each group of mutations. Tagged conformance vet passed. This reference-only
test postdates the last blueprint run and does not change typed corpus coverage.

**Phase 8 tagged reads across evolved restore:** parent tag scans with three `marker` predicates
matched Arrow filtering of the child's unfiltered tag rows for restores over populated and empty
heads. A direct PyIceberg 0.12.0 filtered tag scan on the restored child failed during planning:
`marker` belongs to the tag's schema, not the current schema used for predicate binding. Do not
count the Arrow comparison as a successful filtered Iceberg scan on the child. With the prepared
`ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1
-tags iceflow_iceberg_interop -run '^TestForwardEvolvedRestore$' ./service/catalog` passed.

**Phase 6 decimal index after deleting all rows:** `TestIndexDecimalScan` now compares four
retained views against native DuckDB counts. In the empty view it distinguishes tombstones
for every previously present key from a miss for a never-present decimal. Older views are
probed after constructing the final run. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
make test-index-scan` and tagged index vet passed after the aggregate run below. This is local
SSTable evidence, not an Iceflow DELETE or authority to skip a production scan.

**Phase 1 filesystem observation under descriptor pressure:** in a disposable Darwin child,
`ObserveSpace` returned zero counters and retryable `TemporaryUnavailable` with cause `EMFILE`
at the descriptor limit. With one descriptor freed, the observation succeeded; the following
staging attempt could use that descriptor for the directory, failing only at file creation.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run '^TestDescriptorLimit$'
./service/internal/staging` and package vet passed after the aggregate run below. The parent
process limits were unchanged; this is not a usable-quota measurement.

**Phase 4 fixed-field rename and reorder:** `TestSchemaBindings` passed under `-race` with
PyIceberg filtering by the fixed[16] column's old and new names and projecting only `id`.
The NULL, duplicate, exact-match and last-byte-miss cases agreed across both metadata versions.
From `service/testing/duckdb`, use the prepared `ICEFLOW_ICEBERG_PYTHON` and
`ICEFLOW_DUCKDB_EXTENSIONS` with `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test
-race -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchemaBindings$'
github.com/element-of-surprise/iceflow/service/catalog`. This postdates the aggregate run below
and checks reader semantics, not Iceflow predicate pushdown or a deployed schema edit.

**Phase 7 public client lookup after a deadline:** `client.TestGetTransactionResult` follows
one failed execution call with a same-key lookup miss and a later committed, rows-expired receipt.
Each explicit lookup dispatched only the outcome-only RPC. `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=3 ./client`, package vet and the blueprint API report passed
after the aggregate run below. The interceptor scripted all three answers; no server ran.

**Phase 3 ownership snapshot ceiling:** the private ownership adapter's stream reader accepts
a different 64 MiB image when EOF accompanies the final data. If EOF instead accompanies
the first excess byte, both the matching-prefix and growing-buffer paths return `InvalidArgument`
and no image. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3
-run '^TestSnapshotStreamLimit$' ./service/cluster` and package vet passed after the aggregate
run below. This is stream assembly only; it does not decode a snapshot or start a NodeHost.

**Phase 2 public route separation:** after the aggregate run below, the public wire contract
gained `TestPublicEndpoint`. The ten unary calls and one server stream were each refused on
both TLS listeners: unregistered on admin, rejected by the fixture authenticator on public.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run '^Test(Public|Admin)Endpoint$'
./service/transport` passed, as did transport vet and the blueprint API report. No real identity
provider or application handler was exercised.

**Earlier aggregate pass:** after the pagination, qualified `RETURNING` and expiration readback
changes, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint` exited 0 on Darwin/arm64.
It compiled 39 root test packages, passed the selected contracts (some cached), and verified
provenance and assertions for 151 regression groups and 109 isolation specs. Static accounting
still reports 24 panic stubs. The three fixture runs below are separate evidence: blueprint
vets the tagged PostgreSQL test but executes none of those three native/reference gates.

**Phase 5 pagination boundary:** the native DuckDB fixture distinguishes a valid typed empty
page from an unsupported unsigned count, including an oversized offset behind `LIMIT 0`.
From `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test
-race -count=3 -run '^TestProjectionPage$' .` and offline `go vet .` passed. This tests
the source-free projection path, not cursor pagination or a deployed RPC.

**Phase 8 partition delete across expiration:** `TestMetadataOnlyExpiration` passed offline
with `-race`. The PyIceberg readback checks exact filtered file paths as well as rows on
both sides of the delete, and the Go fixture confirms the source warehouse is unchanged.
Reproduce from `service/testing/iceberg` with the prepared `ICEFLOW_ICEBERG_PYTHON` and
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop
-run '^TestMetadataOnlyExpiration$' .`.

**Phase 6 qualified UPDATE `RETURNING`:** the private PostgreSQL 18.0 gate now also compares
`returning.sql:339–343` with `returning.out:827–836`, including the five `b` labels in order.
Only `old.b` returned the previous value; a second session confirmed the sole committed row
before and after the update. `make test-pg-returning-reference` passed both fixtures offline
with the prepared `ICEFLOW_TEST_PG_BIN`, `GOPROXY=off`, `GOFLAGS=-mod=readonly` and no external
DSN. This is separate from the typed corpus and exercises no Iceflow mutation.

**Phase 6 zero-column `RETURNING` reference:** `make test-pg-returning-reference` passed offline
with `ICEFLOW_TEST_PG_BIN` set to the prepared PostgreSQL 18.0 binary directory, `GOPROXY=off`,
`GOFLAGS=-mod=readonly` and no external DSN. It compares `returning.sql:328–337` against
`returning.out:804–826` and independently counts committed rows after the refused insert,
successful insert and delete. No typed adapter case, Iceflow write or production gate changed.

**Phase 8 compaction time travel:** `compaction_readback.py` now checks PyIceberg's timestamp
selection, not just the snapshot log. At the replacement's exact millisecond, exclusive and
inclusive child lookups selected the two-file append and one-file replacement respectively;
the inclusive parent lookup still selected the append. With the prepared `ICEFLOW_ICEBERG_PYTHON`
and `ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make
test-iceberg-compaction` passed. This is fixture history, not a deployed catalog or physical deletion.

**Phase 5 ternary filter counts:** the native `TestSourceFreeCount` fixture now pairs each
decisive final operand with a control that leaves the filter UNKNOWN. The compiled OR and
negated AND filters kept or excluded DuckDB's implicit row as expected; `CheckOutput`
accepted each native batch and rejected the opposite counts even when changed together.
From `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test
-race -count=3 -run '^TestSourceFreeCount$' .` passed. This fixture uses no catalog or RPC.

**Phase 4 integer promotion:** PyIceberg equality on the Go-built INT64 preview returned
one INT64 row for each INT32 endpoint and an empty INT64 column for `-2147483649` and
`2147483648`. With the prepared native assets and `GOPROXY=off`, the `TestProtectedSchemaEdit`
selection and the final `TestSchema(Bindings|Pointer)` command of `make test-iceberg-metadata`
passed under `-race`. This checks reader semantics, not Iceflow predicate pushdown or deployment.

**Prior aggregate pass:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint`
exited 0 on Darwin/arm64 with Go 1.27.5 after the changes below. It compiled 39 root test
packages, passed the selected contracts (including uncached coordinator, CLI and portable
snapshot tests), and verified provenance and assertions for 151 regression groups and 109
isolation specs. The tagged PostgreSQL partition-trigger fixture was vetted, not executed
by this command. Its private reference run and the native reader gates remain separate evidence.

**Phase 6 partition-trigger reference:** `make test-pg-partition-update-reference` passed offline
with `ICEFLOW_TEST_PG_BIN` set to the prepared PostgreSQL 18.0 binary directory, `GOPROXY=off`,
`GOFLAGS=-mod=readonly` and no external DSN. It compares pinned `update.sql` transcript spans
and checks committed leaf placement through an independent session after each stage, including
a trigger that suppresses a move and a join that matches each moved row three times.
This separate reference gate neither changes the typed corpus nor implements Iceflow triggers.

**Phase 1 staging across process exit:** `TestScopeProcessExit` now seals a full-reservation
file, confirms the charge is still held, closes it and reuses both the sole scope slot and
the full byte reservation. After the child exits without closing the replacement, the parent
finds only the replacement payload. Its fresh scope neither adopts nor removes that file.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-staging` passed under `-race`.
This distinguishes explicit cleanup from process exit; it does not establish crash recovery.

**Phase 7 same-key lookup:** `TestLookupPreservesVerifiedReceipt` uses one coordinator and three
distinct fixture credentials for an outcome lookup, refused row replay and catalog-reported expiry.
Each made one lookup with the exact credential, caller, owner, key and mode, and none invoked the
executor. The committed outcome survived the replay refusal and the later expiry. `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5 ./service/transaction` passed. The catalog
was scripted: this tests forwarding, not authentication, server-time expiry or durable storage.

**CLI export destination collisions:** `TestLocalExportDanglingLink` exercises a dangling
symlink present at open and one created after writing the private file. Both returned
`os.ErrExist` through `errors.Is` and left only the original link with its target still absent.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5 -run '^TestLocalExport'
./cmd/iceflowctl` passed on Darwin. This tests local publication and cleanup, not crash durability.

**Phase 6 composite index counts:** `TestIndexBinaryScan` now probes three distinct text/BLOB
splits of the bytes `61 00 62`. A trailing NUL in the text matched twice, a leading NUL in
the BLOB matched once, and putting all three bytes in the text with an empty BLOB missed.
The SSTable lookups matched independent native DuckDB scans. `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off make test-index-scan` passed under `-race`. This is local equality evidence, not
production authority to skip a scan.

**Phase 3 maximum snapshot lookahead:** the portable register probe refused a twelfth byte
even when it arrived with EOF. When the lookahead instead returned zero bytes and
`io.ErrClosedPipe`, recovery returned that exact error. Both cases checked the entire prior
probe state and disallowed another read. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
make test-cluster-snapshot` passed under `-race`; no NodeHost started or restarted.

**PostgreSQL partition reference:** `pg-update-list-partition-ancestor` now includes the ordered
four-row baseline at `update.sql:605` (`update.out:933–940`) before the trigger-dependent moves.
The 18-action case preserves the exact physical leaf names, column order and row values.
`go run . verify` in the conformance module and `make test-private-corpus-reference` passed offline
with the prepared PostgreSQL 18.0 binaries and isolationtester and no external DSN. The typed
harness still refuses `CREATE FUNCTION`; neither trigger execution nor Iceflow mutation was tested.

**Evolved restore filter readback:** the historical file's full bounds let PyIceberg skip it
for `id = 2`; the counts-only replacement remained in the plan but returned no match.
Both versions returned two rows for `id = 1`. This held for restores over populated and empty
heads. With `ICEFLOW_ICEBERG_PYTHON` set to the prepared interpreter, `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop
-run '^TestForwardEvolvedRestore$' ./service/catalog` passed. This tests local reader behavior,
not Iceflow pushdown or a published restore.

**Phase 8 filtered expiration readback:** `protected_expiration_readback.py` now checks exact
planned file paths and projected values for inherited, newly appended and absent IDs at the
same retained snapshot in parent and child metadata. With the prepared `ICEFLOW_ICEBERG_PYTHON`
and `ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make
test-iceberg-expiration` passed all four commands, including the protected preview and
registered writer fixtures that use this reader. No physical deletion was exercised.

**Phase 5 native cursor replay:** `TestNativeCursorWindow` now edits the first response's
nested schema and scalar before comparing an authorized replay with the independently
constructed expected page. The closed-database case still replayed the unmodified page
but could not fetch the next window. With the prepared `ICEFLOW_ICEBERG_PYTHON` and
`ICEFLOW_DUCKDB_EXTENSIONS`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make
test-cursor-projection` passed all six fixtures under `-race` (31.549s). Tagged catalog vet
also passed. This test-only change postdates the aggregate run below.

**Earlier aggregate pass:** From the root on Darwin/arm64 with Go 1.27.5,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint` exited 0 after the
Phase 5 ternary fuzz seeds and PostgreSQL target-alias assertions were added. It compiled
39 root test packages, passed the selected suites (some Go results were cached), and verified
151 regression groups and 109 isolation specs against the local corpus. It did not repeat
the timed fuzz campaign, tagged native readbacks or PostgreSQL reference execution.

**Phase 5 three-operand truth proofs:** `FuzzTruthProof` now generates flat ternary AND/OR
calls, including seeds with a decisive final operand. The independent evaluator folds all
operands over each of nine assignments to two nullable columns. Offline `go test -parallel=1
-run '^$' -fuzz '^FuzzTruthProof$' -fuzztime=20s ./internal/decimalsum` passed 89,628 executions;
the package also passed under `-race`. This checks the soundness of positive proof claims, not
their completeness or native DuckDB evaluation.

**Phase 4 filtering on an added optional field:** `TestProtectedSchemaEdit` exercised PyIceberg
predicates on `note` while projecting only `id`. Across all 14 ADD types in the baseline fixture,
`IS NULL` preserved the original IDs and their multiplicities; `IS NOT NULL` returned no rows
with the same typed projection. With the prepared `ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop
-run '^TestProtectedSchemaEdit$' ./service/catalog` passed. This tests preview readback, not
publication, deployed schema evolution or Iceflow predicate pushdown.

The registered `TestSchemaBindings` fixture also exercised the new predicates on `add-on-decimal`:
the parent had two rows written before decimal widening and two after. All four matched `note IS NULL`
and none matched `IS NOT NULL`. The same fixture required rewrite capture of that parent to remain
unsupported. `TestSchemaPointer` separately checked the cold read of the winning metadata after
installed, dropped and fenced publications against fixture storage. Both passed under `-race`
in 89.675 seconds using the final `test-iceberg-metadata` Makefile command with the prepared
Python and DuckDB assets. This is not a production schema publication or recovery claim.

**Phase 6 cascade mask ownership:** with the only direct root in the right table, the left
result selected two indirect rows but the left input remained all false. The fixture checks
every direct mask on return, including resource-limit refusals, and again after modifying
each successful result mask. From `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=5 -run '^TestMaterializedCascadeImages$' .` passed.
This exercises read-only selection over staged rows, not a database mutation.

**Phase 7 resolution deadline:** the scripted catalog now waits for the coordinator's own
budget to expire in `TestCoordinatorResolutionDeadline`. `Lookup` preserved a pending receipt
and `Resolve` preserved an indeterminate outcome with its evidence reference, each alongside
`DeadlineExceeded`. Each made one catalog call and left the shared caller context live.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=10
-run '^TestCoordinatorResolutionDeadline$' ./service/transaction` passed. This tests evidence
forwarding, not durable outcome resolution or permission to retry a write.

**Phase 1 native space observation:** `TestObserveSpaceDirectory` now checks two trusted
symlink-plus-`..` paths with opposite results from lexical cleaning. The public observer
returned ordered space counts for the existing directory and zero `Space` with `fs.ErrNotExist`
for the missing one. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5
-run '^TestObserveSpaceDirectory$' ./service/internal/staging` passed on Darwin. No mounts or
limits changed; this is a path-resolution check, not quota or enforcement evidence.

**Phase 6 parallel cascade rules:** the native read-only fixture supplied two distinct stored
foreign keys with identical child and parent fields. The exact limits of eight scanned pairs,
seven work units and four selected rows passed. Reducing either scan or work by one returned
`ResourceExhausted` without masks; repeating a rule ID instead returned `InvalidArgument`.
From `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race
-count=5 -run '^TestMaterializedCascadeImages$' .` passed. No mutation or publication ran.

**Phase 2 competing local exports:** `TestLocalExport` staged two different payloads for one
absent destination in a temporary directory. The second opener published first. The first
opener then either got `os.ErrExist` on publication or discarded its partial output. Cleanup
left one name containing the winner's bytes. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -race -count=10 -run '^TestLocalExport(DirectoryMove)?$' ./cmd/iceflowctl` passed.
This is a deterministic filesystem schedule, not an RPC, crash-durability or deployment test.

**Phase 4 filtering after a floating field name is reused:** PyIceberg filtered the double now
called `f`, projecting only the original float (now `single`). NaN and NULL selected different
rows. The float NaN payloads survived projection bit-for-bit; filtering for negative infinity
returned a positive-infinity float, while filtering for positive infinity returned no rows.
The `TestStagedParquetInterop` command below passed on this Go-staged file. This is independent
reader evidence, not an Iceflow query-engine NaN or pushdown claim.

**Phase 3 maximum snapshot and delayed EOF:** the portable register probe accepted its 11-byte
maximum frame when EOF arrived on a separate read. When that same read returned one excess
byte and no EOF, it refused without reading again or changing the previously recovered state.
Both cases required a one-byte read buffer at the boundary. Offline `make test-cluster-snapshot`
passed under `-race`; this exercises the test probe, not the ownership adapter or a live NodeHost.

**Phase 8 compaction manifest sequences:** PyIceberg compared the replacement manifest's
creating snapshot ID and sequence to the child, and its minimum sequence to both the parent
sequence and the live entries. A tombstone below that minimum retained its original sequence.
The offline `TestCompaction(Preview|Pointer)` command from `make test-iceberg-compaction`
passed under `-race` with the prepared Python and DuckDB assets. This checks manifest readback,
not snapshot-summary totals, physical deletion, or production compaction authority.

**Phase 4 float promotion and equality:** after a float column was widened to double and renamed,
PyIceberg filtered the old and new Parquet data using the new field name. The fixture compares
the returned binary64 bits, distinguishing both signs of zero, the promoted minimum binary32
subnormal, and the native double one ULP above 1 (which did not match equality at 1). From
the root with the prepared `ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop -run '^TestStagedParquetInterop$'
./service/tableio` passed. These are PyIceberg predicate results, not Iceflow predicate pushdown.

**Phase 8 inherited manifest after expiration:** the protected reader located the original
manifest exactly once in the retained append, opened it through the child metadata's FileIO,
and checked that its sole live entry still named the historical data file. The manifest's
adding snapshot ID and the entry's snapshot ID both remained the expired ID, although that
snapshot was no longer selectable through the child. Offline `make test-iceberg-expiration`
passed with the prepared `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`. This is
fixture readback, not deletion authority.

**Phase 2 final query page versus RPC status:** `TestExecuteQuery` delivered a page marked EOF,
checked that its child context was still live, and then received either exact `io.EOF` or a
permanent `Unauthorized` error with no page. Neither result canceled the caller context or
shut down the connection. `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=10 -run '^TestExecuteQuery$' ./client` passed. The transport
was scripted; no authorization provider or production behavior changed.

**Phase 1 staging at the descriptor ceiling:** after retrying file creation with two free
descriptors, `TestDescriptorLimit` confirmed a new open failed with `EMFILE`. The open staging
file still wrote four bytes, sealed to the expected size and digest with a one-byte buffer,
and read the bytes back. Scope close removed the file and directory and refunded the ledger.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5 -run '^TestDescriptorLimit$'
./service/internal/staging` passed on Darwin. Only disposable children lowered their limits.

**Phase 6 cascade roots at the same offset:** the native fixture starts at row zero in each of
two tables. The roots are adjacent; two hops and six work units selected exactly the four cycle
rows, leaving the disconnected pair untouched. With depth one or work five, the helper returned
`ResourceExhausted` and no partial masks. From `service/testing/duckdb`, `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5 -run '^TestMaterializedCascadeImages$' .`
passed. This checks selection from staged images, not a DELETE or publication.

**Phase 8 compaction and correlated NULLs:** `id IS NULL AND marker IS NULL` planned zero
original files and one merged file, yet returned no rows at either snapshot. The filter uses
`marker` even though the scan projects only `id`. The focused compaction preview and pointer
tests passed under `-race`; to reproduce with the prepared Python and DuckDB assets, run the
`TestCompaction(Preview|Pointer)` command from the `test-iceberg-compaction` Makefile target.
This is PyIceberg readback, not Iceflow query pushdown or permission to delete the originals.

**Phase 3 snapshot recovery:** extended `TestStateMachineRecoverFailure` with two final reads that
also signal stop. The valid replacement returned the exact Dragonboat abort; the identical pending
image returned an error preserving `io.ErrUnexpectedEOF`. Both made one read and left the pending
ownership and canonical bytes unchanged. Reproduce with `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=3 -run '^TestStateMachineRecoverFailure$' ./service/cluster`.
This exercises the adapter directly, not a live NodeHost or process restart.

**Phase 4 mixed-precision scan:** the staged interoperability fixture now captures the original
decimal(9,4) file path before widening and renaming. After append, PyIceberg planned only the
new file for the 38-digit minimum, but both exact paths for `-1.0001` and `IS NULL`. It returned
one minimum, one `-1.0001`, and two NULLs respectively, all as decimal(38,4). The offline
`make test-parquet-staging` command below passed with these checks. These two files were written
by PyIceberg; the evidence does not establish Iceflow predicate pushdown or catalog write support.

**Phase 4 staged decimal readback:** `service/testing/iceberg/staged_fixture.py` checks both planned
file paths and typed Arrow results after the column rename. PyIceberg pruned the file above its
maximum, retained it for an absent in-range value, and returned the exact maximum and NULL for
their respective predicates. To reproduce from the root, set `ICEFLOW_ICEBERG_PYTHON` to the prepared
`files/interop-python/bin/python` in the session assets and run
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-parquet-staging`. Both packages passed.
This is local reader interoperability, not Iceflow query pushdown; the aggregate does not run this tagged gate.

**Phase 5 standalone CLI comparison counts:** `examples/count-comparisons.textproto` ran against
the populated `items.csv` seed and a header-only seed through the standalone client and local TLS
service. `TestLocalProcess` checked exact CSV headers and counts (`5,5,4` and `0,0,0`). From
`service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -count=1
-tags iceflow_local_demo -run '^TestLocalProcess$' ./cmd/iceflow-local` passed. This is separate
from `smoke-flat-query` and tests local read behavior, not deployment.

**Aggregate gate passed:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint` exited
0 after the staging descriptor, client terminal-status, cluster recovery and coordinator replay
tests were extended. It compiled 39 root test packages and passed the selected suites for all four.
All 2,617 handwritten exports had API mappings; 1,136 lacked a counted production consumer. The
corpus verifier checked 151 regression groups and 109 isolation specs. The session log is
`files/blueprint-after-replay-denial.log`. The native interop and PostgreSQL reference runs are separate.

**Phase 5 comparison nullability:** two red regressions showed that equality between total predicates
allowed a zero COUNT in a keyed group and left room for a third DISTINCT key after OFFSET 2.
`predicateDomain` now uses the bounded `NeverNull` proof on each comparison operand; it stays
conservative if either proof fails. The querybound, decimalsum, model and CLI packages passed under
`-race`. In `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test
-race -count=1 -run '^TestMaterializedRows$' .` verified the native count of three, rejection of a
forged two and zero on empty input. The aggregate pass above and native RPC smoke pass below
both include the fix.

**Phase 8 expiration file identity:** PyIceberg compared the old metadata's first-snapshot files
with the same snapshot in the parent, and the parent's current files with the same snapshot in
the child. Neither comparison lost, substituted or duplicated a file. The standalone delete
fixture retained one of two historical files; the protected append retained its original file
alongside one new file. Offline `make test-iceberg-expiration` passed with the prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`. This is scan evidence, not deletion authority.

**Native query RPC smoke gate passed:** offline `make smoke-flat-query` exited 0 with the prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`. The catalog test package completed in
158.032 seconds: `TestNativeFlatRPC`, `TestNativeJoinedRPC`, `TestNativeParquetRPC` and
`TestNativeSchemaRPC` all passed over local TLS after the comparison-nullability change. The
session log is `files/smoke-flat-query-total-comparison.log`. This exercised fixture
storage and grants, not the catalog-only daemon or a deployed database.

**Phase 7 coordinator replay:** `TestCoordinatorReplayCancellation` now exercises public preparation
and execution with exact operation and byte limits. Its scripted catalog cancels the caller before
returning a clean miss, a denial with no identity, a pending receipt, or that receipt with an
error. In each case the expected command and credential reached replay exactly once and no
operation was dispatched. Only the clean miss returned cancellation; the denial stayed
`Unauthorized` and the pending receipt retained its principal, attempt and state.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=5 -run '^TestCoordinatorReplayCancellation$' ./service/transaction`
passed. This tests coordinator forwarding and lifetime, not authentication or production writes.

**Phase 1 staging under a per-file kernel limit:** after one file hit `EFBIG`, a sibling on the
same ledger reserved the remaining capacity and wrote its full 12-byte payload. Closing the first
file freed exactly its own reservation; the sibling still sealed its original bytes and retained
its charge until close. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=5
-run '^TestFileSizeLimit$' ./service/internal/staging` passed on Darwin. Only disposable child
processes changed their limits. This is not a full-disk or instance-wide physical quota test.

**Phase 2 sibling stream cancellation:** `TestQueryStreamCancel` opens a sibling on the same
client, connection and parent before interrupting a blocked receive. After `Close`, the sibling
received its own response and EOF; parent cancellation instead canceled both stream contexts.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=10 -run
'^Test(QueryStreamCancel|ExecuteQuery)$' ./client` passed. This tests client lifetime over a
scripted transport, not delivery over the network or an authorization decision.

**Phase 3 snapshot-save fault precedence:** `TestStateMachineSaveSnapshot` now closes the stop
channel inside the writer while it either writes short or accepts the first full chunk and returns
a wrapped `sm.ErrSnapshotStreaming`. The first error retained `io.ErrShortWrite`; the second was
the exact Dragonboat sentinel. Each made one write and preserved installed state and canonical
bytes. `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3 -run
'^TestStateMachineSaveSnapshot$' ./service/cluster` passed. The change clarifies the adapter's
existing behavior; it does not exercise a live Raft stream or change generation authority.

**Phase 6 depth-zero cascades:** with all six fixture rows selected directly, `CascadeDeleteMasks`
returned both complete masks at depth zero and work eleven. Lowering only work to ten returned
`ResourceExhausted` and no masks: an edge to an already-selected row still counts. From
`service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=3
-run '^TestMaterializedCascadeImages$' .` passed. This reads staged rows and does not execute a DELETE.

**Private adapter replay passed after the comparison-nullability change:** offline
`make test-adapter-private-reference` passed in 1029.832 seconds with the prepared
`ICEFLOW_TEST_PG_BIN`, `ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`.
`TestPrivateLocalReadCase` cleared the external DSN and compared the local read adapter's replies
and committed-state observations against its own socket-only PostgreSQL 18.0 server.
The session log is `files/adapter-total-comparison.log`. This runs local read cases, not upstream
mutation cases; the standalone CLI test above checks the specific comparison-count example.

**Private corpus replay passed:** `pg-returning-simple-mutations` covers the blocks through
`returning.sql:87` and the separate target-alias block at lines 182–186. The exact upstream INT4 and INT8 setup rows feed the `IN` and `EXISTS`
subplans and the join partner returned by UPDATE and DELETE. The inheritance block checks
that parent-addressed mutations omit the child-only `fc`, direct child reads retain it, and the
child is present but empty before DROP. The four alias inserts returned serial 4, failed with
`undefined_table`, returned serial 5, and returned only `f3=42`. There are 37 autocommits,
27 result assertions and one failure. The view-rule and PG18 OLD/NEW blocks remain unmapped.
Offline `go run . verify` passed (151 groups, 109 specs), followed by
`make test-private-corpus-reference` in 137.022 seconds with the prepared PostgreSQL 18.0
binaries and isolationtester. The aggregate run above predates the alias block; this private
reference replay exercised no Iceflow mutation.

**Aggregate rerun passed after the COUNT fix:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
make blueprint` exited 0. It compiled 39 root test packages, passed the selected suites including
`internal/querybound`, and verified provenance and assertions for 151 regression groups and 109
isolation specs. All 2,617 handwritten exports had API mappings; 1,136 still lacked a counted
production consumer. The log is `files/blueprint-151-count-unknown.log` in the original session
directory. The tagged DuckDB and PyIceberg checks below are separate runs.

**Phase 4 rename-swap readback:** the same PyIceberg filter on `renamed` and projection of `marker`
now run against the immutable parent and the Go-generated schema preview. Literal `2` matched only
the parent (`marker = 91`); literal `91` matched only the preview (`marker = 2`). Even the empty
results exposed only `marker`. With the prepared `ICEFLOW_ICEBERG_PYTHON`, `CGO_ENABLED=1
GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -tags iceflow_iceberg_interop
-run '^TestProtectedRenameOverlay$' ./service/catalog` passed. The preview published nothing.

**Phase 8 filtered compaction scans:** `compaction_readback.py` now checks both candidate file
counts and projected IDs through the child metadata at the retained parent and replacement snapshots.
`id = 1` returned both duplicates (two files before, one after); `id IS NULL` returned one NULL
from one file in each. The absent in-range `id = 0` planned one file in each but returned no rows,
and `id > 1` planned none. The offline `make test-iceberg-compaction` passed with the prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS` on the unpartitioned and identity-partitioned
fixtures. This checks PyIceberg's reads, not a deployed query planner or permission to delete files.

**Phase 5 COUNT validation:** the validator accepted `1` for `COUNT((p OR NULL) AND NULL)` and
`COUNT(DISTINCT ((p AND NULL) OR NULL))`. Both arguments are NULL for every value of `p`.
`AlwaysUnknown` now requires the existing proof to exclude both TRUE and FALSE within one shared
64-node budget. Both regressions failed before the fix and passed afterward. Reproduce with
`GOPROXY=off GOFLAGS=-mod=readonly go test -race -count=1 ./internal/decimalsum ./internal/querybound ./service/model ./cmd/iceflowctl`.
The five-second `FuzzTruthProof` run also passed (27,619 executions). These are validator checks;
both the aggregate and private adapter reruns above include the fix.
The independent native check now passes: `TestMaterializedRows` compiled both expressions over a
column comparison taking TRUE, FALSE and NULL. DuckDB returned zero for each count on that fixture
and on typed empty input. `CheckOutput` accepted both batches and, on the nonempty one, rejected
changing either zero alone to one. From `service/testing/duckdb`, run
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -run '^TestMaterializedRows$' .`.
This exercised local compiled queries, not a deployed service.

**Previous aggregate run:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint` exited
0 with the nullable Boolean key bounds and the 151-group corpus. It compiled 39 root test packages,
verified provenance and assertions for 151 regression groups and 109 isolation specs, and passed
the selected suites through the portable snapshot test. All 2,616 handwritten exports had API
mappings; 1,136 lacked a counted production consumer. The original session log is
`files/blueprint-151-nullable-keys.log`. Do not rerun this gate solely for the earlier pending status.

**CLI Boolean row ceiling:** `TestNullableKeyStream` checks exact CSV bytes for a scripted two-page
query. Once the first FALSE is emitted, the single remaining slot accepts NULL; an overlong terminal
page emits neither of its rows. `GOPROXY=off go test -race -count=1 -run
'^Test(NullableKeyStream|JoinedStreamBound|StreamQueryLimit|StreamCSV)$' ./cmd/iceflowctl` passed
offline. No transport or deployed query ran.

**Forward restore time travel:** with the prepared `ICEFLOW_ICEBERG_PYTHON`, `GOPROXY=off go test
-race -count=1 -tags iceflow_iceberg_interop -run '^TestForward(Data|Evolved)Restore$' ./service/catalog`
passed. The PyIceberg readback now checks exclusive and inclusive selection at the overwrite's exact
timestamp on the child, and inclusive selection through both older immutable metadata paths. It
ran for same-schema and evolved restores from populated and empty heads. No restore was published.

**Phase 8 compaction accounting:** `make test-iceberg-compaction` passed offline with the prepared
Python and DuckDB extensions. In `compaction_readback.py`, PyIceberg reads every replacement manifest
with tombstones included and independently totals files and rows by ADDED, EXISTING and DELETED status.
All six counts matched the corresponding manifest-list record. This is fixture metadata evidence,
not deployed maintenance or permission to delete historical data.

**Mutation `RETURNING` reference:** `pg-returning-simple-mutations` covers the complete simple block
at `returning.sql:1–21`. All seven autocommits, the three computed replies and the three following
SELECTs are preserved. DELETE returned ID 3 while the table retained IDs 1 and 2. Offline `go run .
verify` and `make test-private-corpus-reference` passed for 151 regression groups and 109 isolation
specs. The aggregate pass above includes this manifest; no Iceflow mutation ran.

**Private adapter replay passed:** after tightening the nullable Boolean key bounds, the offline
`make test-adapter-private-reference` exited 0 in 782.130 seconds. The local read adapter's query
results and committed-state observations matched private PostgreSQL 18.0. Full output is in the
original session's `files/adapter-after-nullable-key-bounds.log`. This is not the 150-group corpus
replay or a deployed Iceflow read.

**Staging descriptor pressure:** with zero, one, then two descriptors free in a disposable Darwin
child, the same one-slot scope failed at directory open, failed at file creation, then created and
wrote a file using the entire ledger capacity. Both refusals preserved `EMFILE` and were retryable.
`GOPROXY=off go test -race -count=5 -run '^TestDescriptorLimit$' ./service/internal/staging` passed.
The parent process's limits were unchanged; this tests neither a host-wide limit nor crash cleanup.

**Phase 5 native Boolean key witness:** `TestNullableKeyBounds` compares frozen plan bounds with
independent, fixed DuckDB SQL. `DISTINCT (p AND NULL)` returned FALSE and NULL, grouping by
`p OR NULL` returned TRUE and NULL, and offset two removed both groups. Each result reached its
calculated ceiling. From `service/testing/duckdb`, `GOPROXY=off go test -race -count=1 -run
'^Test(NullableKeyBounds|MaterializedRows)$' .` passed. The compiler still requires direct GROUP BY
fields; the SQL witness does not claim support for computed grouping keys on an Iceflow query path.

**Phase 5 Boolean key bounds:** the shared query row-bound calculation previously allowed three
distinct keys for `p AND NULL` and one surviving group after `GROUP BY (p OR NULL) OFFSET 2`.
The regressions reproduced both overestimates before the change. The bounded truth proof now
gives ceilings of two and zero respectively, retaining NULL as a key. The `internal/querybound`,
`internal/decimalsum`, `service/model` and `cmd/iceflowctl` packages passed offline under `-race`.
This change postdates the aggregate run below and tightens response validation, not query execution.

**Phase 3 terminal snapshot faults:** the adapter preserved pending ownership and its saved bytes
when a wrapped abort accompanied the last bytes of a valid replacement, and when a wrapped streaming
failure followed a complete matching image. The test now compares against an independent byte copy
so in-place corruption cannot change its expected answer. Both recovery tests passed offline with
`GOPROXY=off go test -race -count=1 -run '^TestStateMachineRecover(Failure|FromSnapshot)$' ./service/cluster`.
No NodeHost ran.

**Phase 6 cascade with no roots:** `TestMaterializedCascadeImages` checks six supplied rows and five
matching pairs with no direct selection. At the exact edge limit both tables received independent
all-false masks; one fewer edge returned `ResourceExhausted` and no masks. From `service/testing/duckdb`,
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -run '^TestMaterializedCascade(Images|Rules)$' .`
passed. No mutation, publication, or authority provider was involved.

**Aggregate rerun passed:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint` exited
0 after the Phase 2 stream denial and the upsert corpus changes. It compiled 39 root test packages,
verified provenance and assertions for 150 regression groups and 109 isolation specs, and passed
the selected tests through the portable cluster snapshot gate. Full log in the original session:
`files/blueprint-150-stream-denial.log`. The private PostgreSQL replay and tagged Parquet and
expiration fixtures have separate results below.

**Phase 2 query stream denial:** `TestExecuteQuery` now delivers one page and then a gRPC permission
denial from the interceptor. `Recv` returned no second page and preserved the typed permanent denial
while releasing the stream. The caller's context and connection remained usable. Reproduce with
`GOPROXY=off go test -race -count=10 -run '^(TestExecuteQuery|TestQueryStreamCancel)$' ./client`
(passed). No server or authorization provider was involved.

**Phase 4 decimal metrics:** `make test-parquet-staging` passed offline with the prepared
`ICEFLOW_ICEBERG_PYTHON`. `staged_fixture.py` checks the PyIceberg data-file metrics after import
and rename, independently of the Go metrics: field 1 retains all four positions and one NULL,
with a 16-byte negative lower bound and a three-byte positive upper bound. The expected bytes
come from exact integer coefficients, not floating-point or decimal-context arithmetic.

**Upsert reference coverage:** `make test-private-corpus-reference` passed offline against private
PostgreSQL 18.0. `pg-update-conflict-returning` now checks all seven `RETURNING` replies in 16
autocommits, including `update.sql:121–131`: the fresh insert reports zero `xmax`, while its conflict
update reports the current transaction's `xmax`. Both report the expected table and current `xmin`.
The existing corpus replay instructions below apply; no Iceflow mutation or deployment gate changed.

**Phase 8 expiration readback:** `make test-iceberg-expiration` passed offline with the prepared
`ICEFLOW_ICEBERG_PYTHON` and `ICEFLOW_DUCKDB_EXTENSIONS`. In both the metadata-builder and protected
preview fixtures, an explicit PyIceberg scan of the expired ID refused with `Snapshot not found` for
that ID instead of returning empty or current rows. The original parent still served the historical
rows. Only the shared fixture changed; this is not production deletion evidence.

**Private read-adapter comparison passed:** after the distinct Boolean count validation change,
`make test-adapter-private-reference` exited 0 offline. `TestPrivateLocalReadCase` took 1026.983 seconds;
its query replies and independent committed-state observations matched private PostgreSQL 18.0.
The completed run's log is `files/adapter-after-distinct-bool.log` in the original session.
This is the local read fixture, not a production adapter or the 150-group PostgreSQL corpus gate below.

**Partitioned `RETURNING`:** `pg-update-partition-system-returning` adds the complete upstream
system-column scenario at `update.sql:531–560`. `TestPrivateCorpusReference` passed on PostgreSQL
18.0 with 150 regression groups and 109 isolation specs. The failed insert and failed row movement
left both leaves unchanged; the successful move reported both new leaf names. The aggregate
blueprint pass below predates this manifest addition. No Iceflow mutation was exercised.

**Phase 4 float field identity:** `make test-parquet-staging` passed offline under `-race` with
the prepared `ICEFLOW_ICEBERG_PYTHON`. PyArrow checked both field IDs in the Go-staged file.
PyIceberg imported it, reordered the columns and reused the FLOAT's old name for the DOUBLE.
The scan preserved the expected widths, NULLs, signed zeros, subnormals, infinities and NaN
payloads. This is a local file interoperability result, not a deployed schema change.

**Aggregate blueprint gate passed:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint`
exited 0 after `AtMostOneBoolean` was mapped to `decimal-sum-filter` in `blueprint.json`. The earlier
attempt had stopped at `contracts`. The retry compiled 39 root test packages, reported zero unmapped
handwritten exports, verified the 149-group/109-spec corpus, and finished the selected suites through
the portable snapshot test. Full log: `files/blueprint-distinct-bool-mapped.log` in the original session.
No live Azure, real NodeHost or private PostgreSQL run is implied.

**Native distinct Boolean counts:** `TestMaterializedRows` passed offline under `-race` in
`service/testing/duckdb`. On three rows where `p` was true, DuckDB counted zero distinct
non-NULL values for `p AND NULL` and one for `p OR NULL`; both counts were zero on empty input.
The frozen query accepted both native batches and rejected a count of two in either column
of the three-row case. This exercises local materialized rows, not an RPC or a deployed read.

**Distinct Boolean counts:** the shared result validator previously accepted an impossible two
for `COUNT(DISTINCT (p AND NULL))` and its `OR` counterpart. It now excludes that result while
allowing zero for all-UNKNOWN inputs. The query-bound, decimal-filter, model and CLI tests passed
under `-race`; `FuzzTruthProof` passed 61,480 executions against a three-valued truth-table oracle.
This changes result validation, not query execution or authorization.

**Native DuckDB module:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-duckdb-native`
passed uncached on Darwin/arm64 after the nullable Boolean key-bound change and the zero-root cascade
cases. All three untagged packages passed (`duckdb`, `cmd/project`, `internal/localdb`). This aggregate
run used no race detector; the focused Boolean and cascade runs used `-race`. Tagged Iceberg scans and
deployed reads or writes are outside this gate.

**Logical disk accounting:** `TestRefusalMetrics` now checks two independent ledgers on one meter.
The second could reserve 11 bytes while the first was full at 70; collection reported 81, then
11 after the first refund, and zero after both ledgers released their grants. The disk and staging
packages passed offline with `go test -race -count=1 ./service/internal/disk ./service/internal/staging`.
This verifies a telemetry total, not physical usage or an instance-wide quota.

**Phase 5 native COALESCE:** `TestCoalesce` now checks a typed division-by-zero fallback on both
sides of the NULL boundary. A preceding integer zero suppresses the fault; replacing zero with NULL
produces no batch. An unreachable argument of the wrong type is still rejected. From
`service/testing/duckdb`, `GOPROXY=off go test -race -count=1 -run '^Test(Coalesce|IntegerArithmetic)$' .`
passed. This was local source-free execution, not an RPC or a deployed read.

**Phase 3 snapshot save:** the private ownership adapter stopped after two writes when the writer
accepted part or all of the second MiB and reported an abort. Both cases preserved the exact
accepted prefix, Dragonboat's abort sentinel and the source ownership state. Reproduce offline with
`GOPROXY=off go test -race -count=1 -run '^TestStateMachine(SaveSnapshot|RecoverFromSnapshot)$' ./service/cluster`.
No NodeHost ran and no partial snapshot was installed.

**Multi-root cascade selection:** from `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly
GOPROXY=off go test -race -count=1 -run '^TestMaterializedCascade(Images|Rules)$' .` passed.
In the four-row cycle, two opposite direct roots selected exactly the cycle at depth one and work six.
Cutting either limit by one returned `ResourceExhausted` and no partial masks. This tests
read-only selection over supplied images, not a DELETE, commit or production constraint check.

**Phase 2 query stream cancellation:** the public client's held-receive and startup tests passed
ten uncached repetitions under `-race`. `TestQueryStreamCancel` distinguishes closing the stream
from canceling its parent while `Recv` is in flight; neither closes the caller-owned connection.
Replay with `GOPROXY=off go test -race -count=10 -run '^(TestExecuteQuery|TestQueryStreamCancel)$' ./client`.
The gRPC interceptor exercises no server, authentication provider or deployed query.

**Phase 8 deletion recovery:** `TestMaintenanceResumeLostReply` passed alongside `ResumeSealed` and
`SweepInterrupted` in the uncached race-detected catalog run below. A reply lost after catalog
completion did not undo the deletion or trigger the next one. A fresh manager dispatched only the
remaining seal and left an unsealed orphan untouched. The fault is at the manager/catalog boundary,
not at Azure.

**Earlier aggregate run:** `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make blueprint`
exited 0 after the ordered DATE, snapshot, Parquet Boolean and balance/write-skew changes. It
compiled 39 root test packages, verified provenance and assertions for 149 regression groups and
109 isolation specs, and passed its selected suites, including the portable snapshot progress
test. Session log: `files/blueprint-after-skew.log`. The tagged native and private PostgreSQL
fixtures ran separately; the aggregate did not exercise live Azure or a real NodeHost.

**Native Parquet import metrics:** `make test-duckdb-iceberg` passed offline with the prepared
Python and DuckDB extensions below. `export_fixture.py` checks PyIceberg's imported record count,
per-field value and null counts, and exact bound bytes against the known rows. Physical order
is `(label, id)`, the reverse of field-ID order. No production reader or writer changed.

**Write-skew reference controls:** the collector requires `s1` to finish before `s2` starts for
the sequential control and binds overlap effects to the named writers. Reordering the reports alone
is harmless. The private PostgreSQL 18.0 control gate and race-detected skew history checks passed.

**Balance reference controls:** the collector now checks the recorded event order as well as reads,
effects and verdict. `make test-pg-serial-skew-reference` passed on private PostgreSQL 18.0. The
balance control and interval checks also passed under `-race`; no Iceflow transaction was executed.

**Parquet Boolean bounds:** `make test-parquet-staging` passed after specializing Boolean endpoint
collection. `TestFlatColumnMetricsBoolean` covers absence versus equal and mixed bounds; the existing
staged manifest fixture still checks the mixed bounds. No stored representation or read authority changed.

**Portable snapshot recovery:** `make test-cluster-snapshot` passed under `-race` with the new
`TestProbeSnapshotProgress`. The register probe accepted a fragmented maximum value after repeated
bounded stalls, but preserved its old state when the final byte carried a stream fault. No NodeHost ran.

**Ordered DATE reads:** the tagged `TestLocalProcess` in `service/testing/duckdb/cmd/iceflow-local`
passed offline with `examples/date-page.textproto` over both CLI read paths. The README includes the
stream command for the existing date seed. This standalone TLS fixture uses no Azure account.

**Catalog names:** `internal/catalogname.Valid` checks ASCII bytes and decodes non-ASCII runes in one
pass. `FuzzValid` matched the previous grammar over 26,068 fuzz executions, distinguishing malformed
UTF-8 from literal U+FFFD. The model gate and race-detected authorization package passed offline.

**Native DATE results:** `FromUTC` now checks exact whole epoch days directly. The helper and root
DuckDB engine suites passed under `-race`; the separate module's native `TestProject` passed with
both civil endpoints and NULL. This change does not affect text parsing or timestamp projection.

**Civil date parsing:** the date-only parser no longer revalidates midnight UTC after `time.Parse`.
The calendar and tagged local CSV date cases passed under `-race`, including pre-epoch century
boundaries. `BenchmarkParseDate` measures the helper alone; the timing in `PLAN.md` is not query throughput.

**CLI token input:** `TestBearer` in `./cmd/iceflowctl` passed under `-race`. A maximum-length token
with CRLF is accepted; with trailing data the parser consumes one excess byte, returns no token and
leaves the rest unread. This used synthetic stdin only; no parser or authorization change was needed.

**Nested partition UPDATE:** the private PostgreSQL 18.0 corpus passed with all 17 actions in
`pg-update-list-partition-ancestor`. The intermediate partition rejected a change outside its
inherited bound; two ordered reads confirmed the separate root update kept its row in `list_part1`.
The trigger section starting at `update.sql:596` remains unported, not a passing movement test.

**Default partition UPDATE:** `TestPrivateCorpusReference` passed with `pg-update-default-partition-bound`
(`update.sql:515–529`). PostgreSQL refused a direct update across the default child's bound without
changing committed state, then accepted an update within that bound. No Iceflow writer ran.

**Indexed DISTINCT:** the full `TestPrivateCorpusReference` passed with `pg-indexed-distinct-pairs`.
The four result sets and their `y,x` labels also match the pinned transcript directly. The case
observes `distinct_tbl` after all eight autocommits, including its drop. No Iceflow adapter ran.

**Query stream startup:** the public client test now covers a deadline while opening, sending and
half-closing the query RPC. Each failure returned no stream and canceled only its child context.
`go test -race -count=1 ./client/...` and client vet passed offline. No server or credentials were used.

**Parquet column bounds:** `endpointRows` skips a redundant maximum comparison for values at or
below the current minimum. The offline `make test-parquet-staging` gate passed under `-race`.
`BenchmarkStringEndpoints` compares descending, constant and ascending common-prefix strings;
the phase 4 plan records the before/after results. No manifest format or authorization changed.

**Placement ordering:** `TestBidBeforeNearTies` and the existing placement vectors passed under `-race`
in `./service/cluster`. The new fixture checks 144 ordered bid pairs near the top of the score and
weight ranges, including exact ties and cross-products separated by one. No NodeHost was started.

**Local Blob listing:** `TestLocalPrefixSnapshot` now lists again from the first visitor after nine
out-of-order creates and one replacement. The nested call sees the new versions in raw-name order;
the suspended outer call finishes its original snapshot. The offline race-detected `TestLocal` suite
in `./service/blob` passed with `-tags iceflow_local_demo`. No Azure account or service was used.

**Maintenance nominations:** a result listing's first descent can now reject a location repeated from
the sorted managed listing before allocating a map. The 4,096-nomination benchmark fell from about
219 KB to 584 bytes per refusal. The listing oracle, sweep and nomination-bound tests passed under `-race`;
these are offline checks, not deployed deletion evidence.

**SQL adapter decimal bound:** `TestProjectionDecimalCounts` passed under `-race` in `service/testing/adapter`.
It covers both a projected literal SUM and a SUM used only in HAVING over an equality-constrained field.
At scale four, one unit of `0.0001` separates acceptance from refusal with no plan at the 4,096-row
bound. This checks SQL translation, separately from the native execution below.

**Native decimal SUM:** from `service/testing/duckdb`, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off
go test -count=1 -run '^TestDecimalSum$' .` passed with a full 4,096-cell input. The equality-filtered
field sum fit at the last safe coefficient, and the next magnitude was refused without a result batch.
This fixture used local DuckDB, not a deployed service or the conformance adapter.

**Decimal SUM bounds:** `TestRepeatedFitsBoundary` checks the coefficient cutoff at and around the
adapter's 4,096-row ceiling and at `math.MaxInt`. Both `./internal/decimaltext` and `./internal/decimalsum`
passed under `-race`. Their independent `FuzzFromWords` and `FuzzTruthProof` runs passed with
`-parallel=1 -fuzztime=30s` (1,204,813 and 87,603 executions respectively). No query engine ran.

**Multi-column UPDATE:** the full `TestPrivateCorpusReference` passed with `pg-update-defaults-and-alias`
extended to 36 actions. The last extension checks row expansion, two assignment/name errors and unchanged
committed state on refusal, and long-text lengths before and after a correlated column swap. The physical
plan at `update.sql:94-99` / `update.out:176-194` remains unselected; the following executed UPDATE and
SELECT are covered. No adapter or deployed writer ran.

**Null-safe comparisons:** `TestPrivateCorpusReference` passed against the private PostgreSQL 18.0
cluster with `pg-null-safe-distinct-comparisons` in the manifest. It ran all 17 actions in the new
group, including the four nullable-column and eight constant comparisons, and recorded `disttable`
after each action. No Iceflow adapter ran. The remaining coverage counts are in `PLAN.md`.

**History input boundary:** `TestHistoryInputSize` covers exact-limit acceptance, first-excess refusal and
the unread suffix in the shared conformance reader. From `service/testing/conformance`, the offline
`go test -race -count=1 ./...` and `go vet ./...` passed. This tests evidence decoding, not database isolation.

**Schema-evolution gate: passed.** `make test-iceberg-metadata` exited 0 in shell `26318`; all six
commands passed, including the final native DuckDB field-ID binding and interrupted pointer tests.
Use the same offline Python and DuckDB inputs as for restore below. No result remains to collect.

**Protected UPDATE gate: passed.** `make test-protected-update` exited 0 in shell `26314` with the
prepared Python and DuckDB inputs below. Admission and registered pair/pointer fixtures passed under
`-race`; the separate protected UPDATE and cascade fixtures passed without it. No run remains to collect.

The skew history row comparison no longer clones its expected map. The three-row benchmark dropped from
256 B and two allocations to zero; a direct regression covers duplicate IDs hiding an absent equal-valued
row. The conformance unit suite passed under `-race`, as did the private PostgreSQL serializable skew control.

Phase 7 now has an offline interval cross-check for all three committed-history evaluators. The new
`TestSkewHistoryIntervals` matched the two-writer evaluator on 192 histories. It passed under the race
detector alongside the balance and referential interval tests. This added test evidence, not a database
implementation or a trace collector; none of these interval tests executes transactions.

The referential history regression now checks error classification as well as refusal. In particular, a
missing child observation is not proof that the delete saw an empty child table. The race-detected unit and
interval cases passed, as did `TestReferenceRelationControls` against private PostgreSQL 18.0.

In `service/testing/conformance/adapter.go`, the decoder previously accepted an omitted, null
or empty observed table name. All three cases failed as expected before the fix in `TestDecodeAdapter`:
the decoder returned success when the test required a refusal. After the fix the offline conformance module
tests, vet and formatting checks passed. A valid request already rejected these replies later via its exact
table inventory; this closes the decoder gap, not a previously passing end-to-end comparison.

**Earlier integration pass.** The full offline `make test-adapter-private-reference` rerun
(shell `26211`) exited 0 in 904.312 seconds with the decoder change and failure timing enabled. Query
replies and independently observed committed rows matched the private PostgreSQL reference for the fixture.
No comparison job remains to collect. This is not a production adapter or a release result.

**Earlier integration failure:** the first post-change `make test-adapter-private-reference` run exited 2
after 1,113 seconds. In the eight-statement `cross` batch of `local-join`, the fixture reported
`local outcome command: context deadline exceeded`; two subprocess kills and a nonempty temporary directory
were also reported. The child exited before returning a reply for this batch: there is no row mismatch
or decoder rejection to diagnose from this result. The earlier full pass predates the table-name check.

**Focused diagnostic: passed.** A temporary Go test overlay ran the original eight `cross` statements as
one request with the paired fixture, both independent table scans per statement, every outcome lookup and
an empty-work-directory check. A wrapper timed completed CLI calls: 24 queries took 23.18 s combined
(1.75 s maximum), 24 outcome lookups 3.29 s (0.63 s maximum), one snapshot 1.00 s and two descriptions
1.03 s. The whole test, including fixture setup, took 391.613 s; that is not the request duration. No lookup
stalled in this run. These measurements do not establish why the earlier batch timed out. Neither source
nor deadlines were changed by the overlay. The later full rerun, not this diagnostic, established the new pass.

**Earlier adapter checkpoint:** the full fixture driver's `compare` closure in
[`local_case_test.go`](service/testing/conformance/local_case_test.go) now reports the case ID, one-based batch
number across the run, action count and elapsed adapter request time on error. The timer excludes oracle reads.
Tagged vet and the decoder regression passed. No query, state check or deadline was changed. Continue
with an independent offline plan item; there is no pending adapter retry. If the timeout recurs, use the
batch and child diagnostic together, distinguishing the one-minute child budget from the two-minute parent
request and the 20-minute suite deadline. The successful rerun does not explain the earlier timeout.

## Recent changes and evidence

| Area | What to carry forward |
|---|---|
| Storage and operations (phases 1, 8) | Offline writer-codec artifacts reproduced in two fresh builds; catalog trial tests passed. Catalog-only and local server smoke tests passed. A candidate format and GET-only daemon are not a production dispatcher or a recovery fence. |
| API and ownership (phases 2, 3) | Client, authentication, TLS, transport and lifecycle contracts passed locally. The portable register snapshot gate and its 28,179-execution fuzz run passed. Separately, `service/cluster`'s `FuzzSnapshotStreamPrefix` passed 16,687 executions checking ownership snapshot byte assembly, aliasing and terminal errors. Neither fixture started a NodeHost or tested crash recovery. |
| Table I/O (phase 4) | `service/tableio/restore_registry.go` shares one lookup map for historical-ID checks, preserving missing vs. duplicate classification. The reverse-order fixture used about 37 KB instead of 55 KB. Parquet staging, restore, expiration, manifests, compaction and merge interoperability gates passed locally. |
| Reads (phase 5) | `service/testing/adapter/result.go` uses fixed scratch for PostgreSQL `bytea` output; a 256 KiB cell fell from about 1.066 MB to 0.533 MB allocated per observation. Cursor projection and native flat, grouped and windowed stream fixtures passed. |
| Writes and transactions (phases 6, 7) | The seeded DELETE fixture checks the exact empty-inventory byte ceiling and refusal one byte below it. Index baseline, SSTable and native scan gates passed; the count oracle also passed 17,435 fuzz executions. These fixtures do not establish serializable production writes. |
| Conformance oracle | The reference observer distinguishes PostgreSQL `json` and `jsonb`, including JSON `null` vs. SQL NULL. The integrated private corpus gate, including isolation transcripts, passed. Role/privilege, notification and grouping-dependency gates passed separately. The character-result gate runs serially to avoid overlapping `initdb` resource pressure. None of these PostgreSQL results is an Iceflow result. |

## Offline reproduction

`make test-duckdb-iceberg` passed offline using both prepared `iceberg` and `avro` extensions and the
Python environment below. A cold historical scan failed without its manifest while the current scan
still returned its own rows. A warmed scan is not a check that the underlying objects still exist.

`make test-iceberg-manifests` passed offline under `-race` with the prepared Python below. Substituting
a different partition's same-sized Parquet file returned no rows, including from the otherwise valid
partition. This is a full-scan fixture, not a partition-pruning or deployed-storage result.

`make test-iceberg-compaction` passed all five commands offline under `-race` with the prepared Python
and DuckDB inputs below. The preview rejected a file with the right distinct rows and total count but
wrong multiplicities. Cold reads checked the physical file count as well as unchanged rows.

`make test-iceberg-restore` passed uncached under `-race` with the prepared Python and DuckDB inputs
below. It includes foreign-key checks in both directions, loss of permission to read an unchanged peer,
and cold reads after installed, dropped and fenced pointer outcomes. No deployed restore was exercised.

From the repository root, `CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make contracts` compiled 38 test
packages without executing them. All 73 mapped requirements had linked test declarations; 1,136 exports
lacked a counted production consumer and 24 panic stubs remained. This is not a behavioral or release pass.
The subsequent `make vet` and `make fmt-check` both passed on the same Go sources. Vetting the Azure and
cluster probe tags did not run those probes or establish live-environment evidence.
`CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make build` also passed, including the separate
conformance CLI and cluster test binary. The tagged Azure and cluster binaries were linked, not run.

For the phase 3 portable ownership handoff, the following passed without starting a NodeHost:

```sh
CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 \
  -run '^Test(BootstrapCheckFresh|BootstrapStore|ActivationStore|PublicationStore(Fixture|Funding)?|AdmissionStore)$' ./service/cluster
```

Phase 5 cursor delivery and cleanup: `make test-cursor-page` passed, then the native `service/catalog`
tests selected by `-tags iceflow_iceberg_interop -run '^TestProtectedFlat(Capacity|Handles|Shutdown)$'`
passed uncached under `-race` with the prepared Python below. Cancellation at handoff returned no page;
a failed release retained the slot until successful cleanup. These are local fixture bounds, not deployed quotas.

The phase 6 native DELETE fixtures passed under the race detector on both sides of Prepare, including
loss of the fixture publisher's grant before Commit. From `service/testing/duckdb`, use the prepared
extension directory below and run:

```sh
CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 -tags iceflow_duckdb_interop \
  -run '^TestNativeDelete(BeforePrepare|Declaration|Prepared|RenewedPrepare|PublisherDenied)$' \
  github.com/element-of-surprise/iceflow/service/catalog
```

Phase 2's uncached race run covered `TestReadRepeatedSourceRevocation` and `TestWriteUsesCurrentGrants`
in `./service/authorize`, and `TestReadRootBorrow` and `TestCacheRuntimeGet` in `./service/catalog`.
The cache refused a hit after revocation. These local fixtures did not change the fresh-Blob-only policy.

New standalone gate: `make test-pg-stats-reference` passed all 56 upstream statistics schedules against
the complete PostgreSQL 18.0 transcript. Set `ICEFLOW_TEST_PG_BIN` and `ICEFLOW_TEST_PG_ISOLATIONTESTER`
as below. It creates its own private cluster; do not add it to ordinary shared-DSN manifest execution.
A fresh connection now checks cleanup before cluster teardown; the rerun found neither prepared
transactions nor runner schemas after all 56 schedules.

`make test-iceberg-expiration` passed offline with the prepared Python and DuckDB inputs below. It checks
metadata-only expiration, retention selection, protected previews and catalog pointer outcomes. Removing a
snapshot from successor metadata did not revoke a protected historical read or authorize physical deletion.

`GOFLAGS=-mod=readonly GOPROXY=off make smoke-durable-read smoke-write-recovery` reran all ten named
catalog fixtures successfully. The first target uses the race detector; the second runs the native
DELETE fixtures from the DuckDB module. Lost replies are not evidence of noncommit, and GET-only
processes need catalog proof to settle an outcome. This exercised no deployment authority.

The phase 8 catalog sweep and deletion contracts passed offline under the race detector, including
interruption after a confirmed seal. To repeat without a live storage account:

```sh
CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -race -count=1 \
  -run '^(TestMaintenance(Resume(Sealed|LostReply)|Sweep(RepeatedListing|CanceledListing|Interrupted)?|NominationBound)|TestGC(Fence(TombstoneSweep|Deletion)|CompleteDeletion(Absence|LeaseSpent)?|SealedDeletions))$' ./service/catalog
```

`make test-pg-restart-reference` passed both immediate-restart and prepared-cascade cases with the pinned
`ICEFLOW_TEST_PG_BIN` below and `GOPROXY=off`. These cases check PostgreSQL recovery of committed vs.
uncommitted transfers and visibility across prepared transaction resolution; no Iceflow process was restarted.
The separate `make test-pg-decoding-restart-reference` also passed using that build's `test_decoding`
plugin. Both fast and immediate shutdown preserved the unread commit; the immediate case checkpointed
consumed slot positions before new work. This does not test power loss or Iceflow durability.

`make check-dispatch-writer-trial` passed with `ICEFLOW_OFFLINE_BUFME` pointing to the original session's
`files/window10-bufme/bin/bufme`, its plugin directory first on `PATH` and `GOPROXY=off`. The checked-in
dispatch outputs matched and all four catalog tests passed in the generated overlay. No writer format was adopted.

The phase 1 Blob name checks passed independently from both directions: 34,392 wire-decoding fuzz
executions and 3,965 encoder round trips. To replay, run each fuzzer separately in `./service/internal/blobname`
with `GOFLAGS=-mod=readonly GOPROXY=off go test -parallel=1 -fuzztime=20s` and `-fuzz '^FuzzDecodeWire$'`
or `-fuzz '^FuzzEscapeRoundTrip$'`. This exercised no Blob service and changed no authorization checks.

The local CSV seed reader's line-ending and field-count tests passed alongside 12,486 fuzz executions.
To repeat just that parser check (not a full table import):

```sh
CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -tags iceflow_local_seed -count=1 -parallel=1 \
  -run '^(TestLocalSeedRecordEndings|TestSeedRecordWidth)$' -fuzz '^FuzzSeedRecordEndings$' -fuzztime=20s ./service/tableio
```

Use the toolchains declared in each module, a C compiler, and populated module and fixture caches. From the
repository root, the last decoder change needs no database:

```sh
(cd service/testing/conformance && CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off go test -count=1 ./...)
```

For the next adapter comparison, set `ICEFLOW_TEST_PG_BIN` to the absolute PostgreSQL **18.0** binary
directory, `ICEFLOW_ICEBERG_PYTHON` to the prepared interoperability Python executable, and
`ICEFLOW_DUCKDB_EXTENSIONS` to the prepared extension directory. Then run:

```sh
CGO_ENABLED=1 GOFLAGS=-mod=readonly GOPROXY=off make test-adapter-private-reference
```

On the original machine these inputs are under the Copilot session `69cc2c2d-d608-4fd9-bb80-5abae229d265`
in its `files/` directory: `pg18-reference-build/binroot/bin`, `interop-python/bin/python` and
`duckdb-extensions`. The separate `make test-private-corpus-reference` also needs `ICEFLOW_TEST_PG_ISOLATIONTESTER`
set to the absolute `pg18-reference-build/postgresql-18.0/src/test/isolation/isolationtester` executable
and the pinned corpus in `service/testing/conformance/.cache/upstream`. Do not substitute an external DSN.

## Production blockers

**Conformance inventory (2026-12-29):** from `service/testing/conformance`, `go run . verify` passed on
the pinned offline corpus (153 regression groups, 109 isolation specs); `go run . gate` exited 1 as designed.
It reported 124,929 unclassified source lines in 283/406 files and 319,218 unselected transcript
lines in 265/390 files. Production adapter results, isolation histories, crash/restart schedules
and real Azure fencing/GC evidence are still missing.
The six feature labels without an adapted group were authorization, cache, durability, fencing, recovery
and restore. For independent corpus work, `go run . gate -regions` lists exact uncovered spans. Review the
source and matching expected transcript together before adapting a group. Neither selecting spans nor a
passing PostgreSQL reference run supplies missing production Iceflow histories or Azure evidence.

| Blocked path | What is missing |
|---|---|
| Recovery fencing | Production dispatcher, predecessor and rollback workload contexts, and per-target outstanding-send accounting. A matched disposable audit marker is not a storage fence. |
| Deployed protected reads | Shared durable control admission and verified closure/lifetime providers. The GET-only daemon supplies neither. |
| First production write | Deployed generation and process-incarnation authority, funded control dispatch, lifetime protection and final publication fencing. An observed installed pointer cannot prove an abort. |
| Single-clear enrollment | Authenticated live-section enrollment and funded recovery. An expired section can consume the clear slot and strand recovery; production enrollment remains removed. |

Keep authorization fresh-Blob-only. Do not provision infrastructure, substitute permissive providers, or
open deployment or release gates based on local evidence.
