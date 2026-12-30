# Copilot instructions

## Repository scope

For current progress, use the [eight-phase delivery status](../PLAN.md#delivery-status) and
[manual resume procedure](../CHECKPOINT.md#start-here-on-a-manual-resume). Distinguish the last portable
aggregate from later targeted tests and known strict-mode failures. The offline write drills
do not change fresh-Blob-only authorization or satisfy the deployment and release gates.

Iceflow is a planned Go service for transactional Iceberg tables and SQL analytics
with Azure Blob Storage as its only authoritative persistent storage. The root
module is a compilable API blueprint: generated APIs, real composition/transport
wiring, and explicit `panic("not implemented")` leaves. It is not a working
database. The separate `service/testing/conformance/` module and blueprint accounting tool are
runnable; a production Iceflow conformance adapter does not exist yet. The separate
`service/testing/cluster/` module is a test-only Phase 3 preimplementation gate, not
a cluster implementation. `service/cluster` implements only a private,
deterministic placement and ownership core, a private Dragonboat state-machine
adapter that applies it, a private single-shot client that proposes to and
reads it through a NodeHost, a private, caller-driven publisher that
publishes a pending proposal through the catalog Store's one-attempt
`PublishOwnership` and activates or rejects it from that attempt's verified
outcome, a private, caller-driven activator that replicates a generation's initial
ownership into a shard its read found inactive, with at most one `ActivateGeneration` proposal of the
catalog's own evidence, between two fresh checks of the same expected activation, and a
private, caller-driven admitter that observes, with one linearizable
read and the catalog's authenticated lineage, whether the local process is the
active owner of every table of an existing-table write set on an unrebased current
catalog view and keeps each table's own epoch for a recheck, or returns a complete
write redirect or an unsupported-write-set error. A private single-shot membership reader
returns a caller-owned copy of one linearizable Dragonboat `SyncGetClusterMembership`
answer for a shard; it neither validates nor changes membership and is an observation,
not proof of a generation, quorum, leader or process incarnation. A private, caller-driven
bootstrap checker, the first cluster consumer of the catalog's `CheckActivationMembers`
through a private interface, brackets one membership read with two fresh observations of
one expected activation and requires the configured local voter to be exactly a signed
voter, the read to report exactly the signed voters at their signed Raft addresses with no
observer, witness or removal, and both observations to return the same complete set. This
strict initial check intentionally refuses any reported configuration that differs from the
signed voters, reads no configuration history and does not interpret the configuration change
ID, so it cannot show that the membership never changed, and its success
records only that the observations agreed, not generation identity, an authorized quorum,
liveness, incumbency or permission to start, join, reconstruct, activate or write. The activator establishes only the
activation's catalog provenance: its caller must already have established the exact,
authorized, live generation quorum and its incumbency, which no route, static member
list or successful check establishes. The admitter's observations are not write
permits, authorization or the final publication fence; nothing outside tests
constructs the publisher, the activator, the admitter, the membership reader or the
bootstrap checker, and the
package's `Manager`, including `Admit`, `Recheck` and `Members`, remains a placeholder. The catalog Store also has a read-only
`CheckActivation` that observes, with fresh generation and authorization reads, that a
generation's initial activation snapshot and its table owners are still current and its
authorization window certainly holds at server time; it authorizes no process or write,
and only the unwired activator calls it. Its `CheckActivationMembers` makes that same single
observation and returns the generation record's signed bootstrap voters, owners of tables or
not, with every field exact. That is a catalog input for a future generation authority check,
not the check: it shows no current membership, liveness, quorum, possession or incumbency,
instructs no start, join or reconstruction and permits no write, and only the unwired
bootstrap checker calls it; the production authority, quorum and incumbency checks remain
unimplemented. DESIGN.md's
[generation authority and NodeHost lifecycle](../DESIGN.md#generation-authority-and-nodehost-lifecycle)
contract is proposed only, and its
[PLAN.md gate](../PLAN.md#generation-authority-and-nodehost-lifecycle-gate) is unmet:
a successful check, configuration, a membership read or an injected nil or true result is not
authority; Dragonboat's `DeploymentID`, `NodeHost.ID()`, Raft addresses and CA-trusted
certificates are not a generation or an incumbent incarnation; and signed bracketed IPv6
endpoints and their parsing must not be rewritten to suit the pinned TLS client.
`service/internal/disk` is only an in-memory accounting core for the shared
disposable-disk quota: one `Ledger` charges and releases caller-declared byte
reservations. Composition constructs one Ledger from the temporary storage limits and
passes it only to the public cache, so it bounds no combined use; usable-quota
measurement, filesystem enforcement, instance-wide cleanup, crash recovery and
all-owner wiring remain unimplemented; a release records accounting only and proves no cleanup.
`service/internal/staging` owns one private local file per `File` in a directory that
its caller has already proven exclusively its own: `New` reserves the whole logical-byte
ceiling before creating a random 0600 name in an owned `os.Root`, and `Close` releases
the grant only after the file close, name removal and root close all verifiably succeed.
`NewScope` creates one random 0700 directory, once and without retry or adoption,
through an anchored `os.Root` of a trusted existing parent; `Scope.NewFile` creates
count-bounded Files there through `parent.OpenRoot`, and `Scope.Close` closes them in
creation order, then nonrecursively removes only its own empty directory and closes the
parent once. It bounds logical bytes, not block allocation or volume quota; a `File`
cleans only its own file and a `Scope` only its Files and directory, and outside
tests the public cache creates one Scope when its disk tier is enabled, while table I/O creates
Parquet files in a caller-supplied Scope. `File.Seal` irreversibly ends appends through every copy and hashes
the tracked appended bytes afresh in reads of at most 32 KiB, returning their size and
SHA-256 as caller-owned `Content`, and `File.SealWith` does the same in reads into a
nonempty caller-lent buffer instead, allocating none; `SealWith`'s only production caller
is `service/cache`'s private entry, which the public cache constructs with its load's
charged scratch buffer for each verified disk fill or publish. The Parquet encoder calls
`Seal` on its staging output; neither seal proves fsync, durability, operating-system
immutability or authority. On Linux and Darwin only,
`ObserveSpace` reads the total, free and available space counters of a directory's
filesystem through one `O_RDONLY|O_DIRECTORY` descriptor, one `Fstatfs` and one close;
it establishes no usable quota or enforcement and has no production caller. Service,
instance-directory and crash cleanup, native DuckDB and Raft limits, hostile-filesystem
safety, process-incarnation and other authority, and NodeHost startup remain
unimplemented. `service/cache`'s public `Cache` is implemented over the catalog's
read roots, as DESIGN.md's [public cache runtime](../DESIGN.md#public-cache-runtime)
and [read roots and borrows](../DESIGN.md#read-roots-and-borrows) describe.
`catalog.Store.Protect` admits a cursor through `Pin`'s own path, refusing durable-read
and writer pins as unsupported before any I/O, and returns a `ReadRoot` that solely
owns its registration and its admission's captured closure membership and stores no
credential; each `ReadRoot.Borrow` authenticates a fresh credential, checks current
grants and durably renews the registration for one fixed expiry that nothing extends,
and `ReadRoot.Close` waits for every borrow before one shared `Release`. `cache.New`,
`Get`, `Publish`, `Evict` and `Close` are real:
every `Get`, hit or miss, borrows afresh from its caller's root; fills are verified
memory first, with an optional disk tier in one fresh staging `Scope` charged to
`DiskBytes` and composition's shared Ledger, and bounded by `Entries`, `Handles`,
`Flights` and `Waiters`; `sync.Flight` coalesces each fill generation, its
synchronous `Do` called from owned Default-pool request jobs and its I/O run on a
joined Limited producer pool; borrow handoff and retention keep a root's `Close` from
releasing while a fill reads under it; `Publish` is post-upload warming that grants
no read authority; eviction is first in, first out, and failed cleanups stay owned.
`DescribeTable` now calls `Protect` and `Get` through `tableio.Manager.ReadSchema`
for a bounded read of the selected snapshot's exact Iceberg metadata. Nothing
outside tests calls `Publish` yet, and the cache's tests
use fake Blob, policy, control and clock fixtures. Its private `entry` seals one caller-owned
staging `File` and accepts it only if the sealed size and SHA-256 equal a trusted,
confirmed `model.ObjectRef`'s; only then does it own the File's cleanup. It grants
at most its own bound of independently closable read-only handles, whose retained
readers fail after their own Close and which their acquiring context's cancellation
does not close, and after eviction and the last pin it delegates removal and refund
to `File.Close`, keeping a failed cleanup observable and retryable. Outside tests
the public cache constructs it, and nothing outside tests invokes the private,
synchronous `fetch`, whose open, reference check, bounded drain and body close the
cache's fills reuse. `fetch` calls a caller-supplied `blob.Store`'s `Get` exactly
once with the caller's context and a trusted, complete key's exact location, requires
the returned reference's exact location and digest and a nonnegative size, streams
the body through one fixed 32 KiB buffer into a fresh, caller-owned staging `File`,
accepts only an exact `io.EOF` after exactly that size, closes every non-nil body
exactly once and only after a clean Close passes the verified size to `newEntry`.
Every failure returns no entry and leaves the File, its bytes and its whole charge
with the caller, and a failed Close keeps the File unsealed. It has no time bound
and proves no authorization or deletion protection: its caller must authorize the
read and keep a durable root protecting the object until it returns. It takes no
registration and has no admission, coalescing, index or instance-wide limit.
The package's private `budget` bounds, with the pinned base `sync.Semaphore`, the
logical handles acquired through it across entries; only the private index below
constructs it, one per public `Cache`, sized by `Args.Handles`, and a direct
`entry.acquire` or another cache's budget takes none of its slots, so it bounds no
handles across caches. `newBudget`
takes one required positive limit. `acquire` refuses a nil entry and a done context,
then reserves a slot without waiting, failing a full budget with a retryable,
warning-level `ResourceExhausted`, and only then calls the entry's own `acquire`,
whose bound and refusals still apply; a refusal releases that reservation and is
returned unchanged. Its handle holds the slot until the entry handle's first Close
returns, success or failure, and every later Close retries a pending cleanup and
returns its error unchanged without releasing another slot, so a slot can be reused
while a failed cleanup keeps the File and its whole charge. It has no queue or
fairness, takes no budget lock across an acquisition, read or Close, owns no entry
or File and starts no goroutine.
The package's private `index` is a caller-driven owner of already-verified entries,
each resident under its complete `model.ObjectKey`: the exact, unnormalized location
and the digest, whose all-zero value is ordinary. Each public `Cache` constructs one
from `Args.Entries` and `Args.Handles`. `newIndex` takes two required positive
counts, the most entries that it owns at once and the slots of the one `budget` that
it constructs and through which every lookup acquires. `offer` transfers an unpinned,
unevicted entry only when it returns true and no error; an exact-key duplicate returns
false without touching either entry, even at the bound, and no refusal, including a
full index's retryable, warning-level `ResourceExhausted`, transfers ownership or
changes the candidate: one that the index already owns stays the index's, a
caller-owned one stays the caller's with any eviction it owed, and no nil, zero,
evicted or cleaned-up candidate becomes usable. After a transfer the caller
must not use the entry or its File again. `lookup` is local: a miss returns the nil
handle and no error and shows no object absent, and a hit grants no authorization,
registration or object lifetime. `evict` detaches the resident entry at once and makes
one cleanup attempt outside the index's lock; the index keeps owning a retired entry,
and counting it against its bound, until it observes the cleanup succeed, while open
handles keep reading and a failed cleanup stays pending for an explicit `reap` or
`close`. `close` refuses later offers and lookups, returns a cleanup failure unchanged
or a retryable, warning-level `TemporaryUnavailable` while a pinned entry remains, and
nil only once it owns nothing. Its lock precedes the entry's and the File's and spans
no candidate inspection, read or cleanup, and cancellation interrupts no lock wait or
cleanup. For the public cache it also claims places for loads in progress, and its
one eviction policy retires the resident entry that became resident earliest first;
it has no expiry or LRU policy, starts no goroutine, and cannot detect an entry offered to two indexes or one object named by
two locations.
The package's `ownership_model_test.go` is only a test-only,
finite interleaving model of the immutable-cache ownership rules under trusted
fixture authorization, confirmation, atomicity and capacity. It exhausts the
enabled interleavings within each of four fixed fixtures, not every combination
of callers, keys, events and capacity; it calls no cache
API and runs no `sync.Flight`, whose pinned `Do` and `DoChan` ignore their
context. The package's `flight_runtime_test.go` holds only fixed, table-driven,
test-only probes, not a production coalescer: they run the actual Flight over
the private entry and real staging Files, each build as a job on the probe's
own Limited pool, which all of that probe's builds share, under a bounded
producer context and joined by its callback before that returns, sharing only
a borrowed entry. Only the cancellation and capacity probes run each waiter on
the Default pool under its own context, where it acquires its own handle; the
key and recovery probes receive and acquire on the test goroutine, and the
shutdown probe receives only through the teardown join and acquires no handle.
`DoChan`'s result channels never close, so the probe's teardown joins every
call's single result, without a bound and whatever its cleanup context, before
it evicts an entry or closes a File; only the test timeout bounds that join,
and receiving a result does not join the Flight's own goroutine. Its pool
bounds only its own builds, not the Flight's goroutines or any instance-wide
count; it is not the public cache's Flight use. The public cache's production
authority and lifetime providers, live Azure, physical or combined disk quota,
native I/O and combined-load gates remain unmet.
`service/transport`'s `Server.Serve`, `StopAdmission` and `Close` are implemented
over its two actual gRPC servers, as DESIGN.md's
[transport lifecycle](../DESIGN.md#transport-lifecycle) describes: one entry gate,
checked before authentication, refuses later calls on both endpoints with a
retryable status without canceling or waiting for calls already admitted; `Serve`
binds both endpoints once and returns without waiting for their calls; and one
retained close operation stops both servers concurrently and joins their handlers,
jobs and listeners. The gate is not write authorization or a publication fence, and
nothing preempts work that ignores cancellation. Its tests run in-process over
in-memory and loopback listeners; `config.LoadTLS` loads the transport's TLS
configuration.
`config.CatalogClock` forms the catalog's server clock policy from the required
`resources.clock` declaration, trusted deployment assertions that nothing
measures, and `config.LoadSignatures` reads the trust roots' single `PUBLIC KEY`
PEM blocks for `service/catalog/signature`, an Ed25519-only JWS verifier whose
`kid` is the lowercase hexadecimal SHA-256 of the key's DER
SubjectPublicKeyInfo. `service.Application` admits every context-bearing call
through one gate before it touches a dependency; `Shutdown` closes the gate
permanently, cancels and joins admitted calls, shuts down the frontends together
and, only if they succeed, closes the cluster manager, engine, cache and catalog
in that order, stopping at the first failure and never replaying a close; a
failed `New` releases what it built in the same order, as DESIGN.md's
[Application lifecycle](../DESIGN.md#application-lifecycle) describes. The
catalog's publisher, closure and control-dispatch providers remain missing, with
the authority, Iceberg-format and durable-recovery prerequisites DESIGN.md
names, so `service.New` refuses to compose after it builds the clock policy and
signature verifier, before startup reaches the TLS loader, and this is not an
operational database bootstrap. `iceflowd -catalog-only` explicitly selects a
GET-only metadata application and reaches the TLS transport; `make smoke-catalog`
exercises this profile. The opt-in projection frontend and its bounded
one-table reads run over fixture storage in `make smoke-flat-query` and
`make demo-flat-query`, not in the catalog-only daemon. The latter demo
accepts `ICEFLOW_DEMO_PLAN` and prints the real CLI response. See the
[local quickstart](../README.md) and [daemon runbook](../DESIGN.md#running-the-catalog-only-service).
Do not satisfy those providers, or the placeholder
frontend and backend closes, with permissive or no-op stand-ins.

[DESIGN.md](../DESIGN.md) defines formats, APIs, protocol invariants, and package
boundaries. [PLAN.md](../PLAN.md) defines delivery gates and Go methodology.
Distinguish proposed service behavior from functionality present in the harness.
Dependent service features must satisfy the documented preimplementation gates.

For Go design or implementation, use the
[methodology routing table](../PLAN.md#go-design-methodology) before writing.
When available, read `~/.claude/skills/base-design/SKILL.md` and the applicable
skills' design/misuse sections, then self-check their checklists. The concrete
rules are integrated into DESIGN.md; they are not just external skill references.
Verify skill API names against the target module's pinned dependency before use.
For example, the harness retains the older `chans.Get(ctx, ch) (T, bool)`.
The root module pins `base` at `v0.0.0-20261013035405-b9bd7fb99d6a`, whose
result-aware API includes `ResultOKCanceled`; its Go requirement is 1.26.9.
The root module and modules that require it use Go 1.27.5 or newer for the standard library `uuid` package
and the corrected `database/sql` row-close lock.
Do not copy either module's API assumptions into the other.

## Build, test, and formatting commands

### Root API blueprint

Use the root `go.mod` toolchain. From the repository root:

| Purpose | Command |
| --- | --- |
| Complete blueprint gate, including the nested harness, the portable cluster model and the cache runtime contracts | `make blueprint` |
| Compile service packages | `go build ./...` |
| Compile all root test packages without running them | `make contracts` |
| Type-aware API, consumer, and requirement report | `make api` |
| Require 100% non-external production consumer accounting | `make api-strict` |
| Run accounting-tool regressions | `go test ./cmd/blueprint` |
| Run one implemented wiring contract | `go test -run '^TestResolvePreservesIndeterminate$' ./service/transaction` |
| Run RPC error status conversion contracts | `make test-errors` |
| Run configuration loader, option, file/decoder, conversion, credential, resource-limit and clock declaration contracts, and without the race detector the TLS and trust-root loading tests | `make test-config` |
| Run `config.LoadTLS`'s contracts with the race detector: path checks, missing and irregular files, the 4 MiB per-file bound for each role, cancellation, native PEM acceptance and refusals, fresh result ownership, and actual TLS 1.2 and 1.3 server-auth, trusted mTLS, missing or untrusted client and below-floor handshakes over in-memory connections. It makes no deployment certificate-policy, transport-composition, operational-startup or database claim | `make test-tls` |
| Run `config.LoadSignatures`'s trust-root contracts and the whole `service/catalog/signature` package with the race detector: path checks, missing, linked and irregular files, the 4 MiB per-file bound, exactly one header-free `PUBLIC KEY` block of an Ed25519 SubjectPublicKeyInfo with only ASCII whitespace outside it, including a malformed first block that `pem.Decode` would skip, cancellation and fresh results; then genuine Ed25519 verification under `EdDSA` and the configured key's `kid` only, refusals of other algorithms, key IDs, inputs and signatures and of an empty, zero or nil verifier, and key ownership. Locally generated fixture keys only: no deployment trust, key provisioning, rotation, revocation or recovery-authority claim | `make test-signatures` |
| Run Azure Blob adapter contracts through actual SDK clients over fake and in-memory TLS transports, plus loopback TLS after joining either a normally exited sender or one killed with its reply held | `make test-blob` |
| Run the in-memory `service/internal/disk` reservation accounting contracts with the race detector. They make no production-wiring, filesystem-enforcement, cleanup or crash-recovery claim | `make test-disk` |
| Run the ledger's and the `service/internal/staging` file and scope owners' contracts, `File.Seal`'s and `File.SealWith`'s included, in one race-detected command, against real KiB-bounded temporary files and directories and the actual ledger, with private descriptor, root and parent fault seams, and `ObserveSpace`'s lifecycle and conversion contracts over a private source seam, with real temporary-directory observations on Linux and Darwin hosts. They make no production-caller, block-allocation, usable-quota, filesystem-enforcement, full-disk, native DuckDB or Raft limit, instance, service or crash cleanup, sealed-file durability or operating-system immutability, process-incarnation, hostile-filesystem or authority claim | `make test-staging` |
| Run frozen protobuf model contracts | `make test-model` |
| Run `service/cache`'s finite immutable-cache ownership model, `TestModelCache...` only, with the race detector: the enabled interleavings within each of four fixed fixtures, not every combination, over two objects, two physical slots and at most three callers, against an independent oracle, with required reachability goals, a replayable counterexample for each single guard removal, and bounds that fail rather than truncate. Its selector also runs `TestModelCacheHandoff` and its counterexample test, a separate bounded model of the public cache's read-lease handoff over one object, two readers and at most two fill generations, whose oracle rejects unprotected I/O, a departing lease closed while it alone covered active I/O, duplicate generations' I/O, a lease retained after its I/O joined and a delivery under a lapsed lease, each of seven guard removals yielding a replayable counterexample. Neither model calls a cache API or makes a Flight, Blob, staging, handle, quota, authority or native I/O claim | `make test-cache-model` |
| Run `service/cache`'s private sealed-file entry contracts, `TestNewEntry` and `TestEntry{Acquire,Read,Evict,Concurrent}` only, with the race detector, over real KiB-bounded staging Files in private temporary directories and the actual ledger, with a private backing wrapper for scheduled read and cleanup faults: size and digest verification against a trusted reference through a lent seal buffer, cleanup ownership on success only, per-entry handle bounds, closed-handle reads, cancellation, eviction, pinned retention, retryable cleanup and refund. It makes no `Cache` facade, index, Flight, root-handoff, Blob confirmation, authority, instance-wide handle, physical quota, durability or native I/O claim | `make test-cache-entry` |
| Run `service/cache`'s fixed, table-driven Flight runtime probes, `TestFlight{Key,Cancel,Capacity,Recovery,Shutdown}` only, with the race detector: the actual pinned `sync.Flight` over the private entry, real KiB-bounded staging Files and the actual ledger, with each build a job on the probe's own Limited pool, shared by all of its builds, under a bounded producer context and joined by its callback before that returns. Only its cancellation and capacity probes run waiters on the Default pool under their own contexts, each acquiring its own handle; its key and recovery probes receive and acquire on the test goroutine, and its shutdown probe receives only through the teardown join and acquires no handle. It covers complete-key sharing and separation, waiter cancellation while the build is held and `ResultOKCanceled` once a result is buffered, Default-pool progress while a Limited slot is held with the probe's own peak of running builds, fresh work after a shared failure or after eviction and cleanup, and a close under an already-ended cleanup context that joins every accepted job and result before it disposes of any File or entry. Its teardown joins every `DoChan` result, since those channels never close, without a bound and whatever its cleanup context, before evicting an entry or closing a File; only the test timeout bounds that join, and a received result does not join the Flight's goroutine. It is not the public cache's coalescer and makes no `Cache` facade, index, production waiter cancellation or shutdown, root-handoff, Blob confirmation, authority, instance-wide limit, physical quota, DuckDB or native I/O or combined-load claim | `make test-cache-flight` |
| Run `service/cache`'s private, synchronous Blob-to-entry fetch contracts, `TestFetch` only, with the race detector, over a private fake `blob.Store` and scripted bodies, real 96 KiB-ceiling staging Files in private temporary directories, the actual ledger and actual entry reads, eviction and cleanup: one exact-location `Get` under the caller's context, reference location, digest and size checks, one fixed 32 KiB scratch buffer, an exact `io.EOF` after exactly the size, short, long, stalled and forged bodies, the File's ceiling, cancellation, exactly one body Close, a failed Close that keeps the File unsealed, a deliberate compound read-and-Close fault, and on every failure no entry and the caller's retained File, bytes and charge. It runs no Flight and makes no `Cache` facade, index, coalescing, root-registration or root-handoff, authorization, authority, live Azure, Blob SDK or transport, instance-wide limit, physical quota, native I/O or combined-load claim | `make test-cache-fetch` |
| Run `service/cache`'s private shared handle budget contracts, `TestBudget{New,Acquire,Close,Concurrent}` only, with the race detector, over actual private entries on real KiB-bounded staging Files, each in its own private temporary directory and charged to its own actual ledger, with the private backing wrapper for scheduled cleanup refusals and held reads and cleanups: limit and context refusals, exact shared exhaustion and reuse across entries with a retryable, warning-level refusal, rollback of the reservation after a nil entry, a done context and an entry's own bound or eviction refusal shown by a later acquisition, a slot that stays in use after the acquiring context's cancellation, a refused cleanup returned unchanged with the File and its charge kept while a replacement takes the freed slot and a repeated Close that cleans up without freeing that slot, and joined Default-pool schedules in which the slot stays in use behind a held read and a held cleanup. It makes no `Cache` facade, production caller, instance-wide handle budget, queue or fairness, index, Flight, fetch, root-registration or root-handoff, authority, descriptor or physical quota, native I/O or combined-load claim | `make test-cache-budget` |
| Run `service/cache`'s private cache entry index contracts, `TestIndex{New,Offer,Lookup,Unusable,Evict,Close,Concurrent}` only, with the race detector, over actual private entries on real KiB-bounded staging Files, each in its own private temporary directory and charged to its own actual ledger, with the private backing wrapper for scheduled cleanup refusals and a held cleanup: positive entry and handle bounds and refusals of nonpositive counts and a done context, transfer only on success, exact-key duplicates returned false without cleanup even at the bound, other digests and unnormalized locations as keys of their own, refusals of a full index, a done context, an owned, nil, zero, pinned or evicted candidate, after which the owned resident entry stays the index's and every other non-nil, nonzero candidate that the test owns stays unchanged with the test, readable and charged unless the test evicted it, local misses that take no slot, hits through the one shared budget with an entry's own bound and a full budget refused with no handle, permanent refusals by a nil or zero index, pinned and refused evictions that miss at once while the open handle reads and keep the File and its charge until a cleanup succeeds and the index's place until it observes that cleanup, a same-key replacement that survives the old entry's retirement, a close that refuses later work, returns a refused cleanup unchanged or a retryable, warning-level `TemporaryUnavailable` while a handle pins an entry and nil only once every cleanup is observed, and joined Default-pool schedules in which a cleanup held at its backing's Close blocks no same-key or other-key offer, lookup or read. It makes no `Cache` facade, production caller or root, instance-wide handle budget, eviction policy or LRU, configured memory or disk limit, cross-index alias detection, Flight, fetch, root-registration or root-handoff, authority, physical quota, instance wiring, native I/O or combined-load claim | `make test-cache-index` |
| Run the public cache and catalog read-root integration contracts with the race detector: `service/catalog`'s `TestProtect`, `TestReadRoot...` and `TestCacheRuntime...` against an actual `Store` over the in-package fake Blob, policy and control fixtures and injected clock, covering capture, durable-read and writer pins refused before any I/O, borrow authentication, current-grant checks, durable renewal, fixed expiry, refusals, close-before-release joins and an actual `Cache` whose hits re-admit their callers, whose handoff lets one root release while a held Blob body still serves another and whose last root cannot release before the body's Close joins; then `service/cache`'s `TestNew` and `TestCache...` over a fake `blob.Store` and fake leases, including a spill seal that rereads into its load's still-charged scratch buffer. Fake fixtures only: no live Azure, production authority or lifetime provider, combined or physical disk quota, native DuckDB I/O, combined-load, liveness or crash claim | `make test-cache-runtime` |
| Run the whole `service/cache` package with the race detector; it adds no claim beyond the cache gates above | `make test-cache` |
| Check persisted protobuf records, hashes, and fixtures | `make test-persisted` |
| Run the catalog package contracts with the race detector: the snapshot codec, persisted records, and the Blob-backed runtime, including the read-only activation observation and its bootstrap voters and the read roots with their public cache integration, over in-package fake Blob, policy, and control harnesses. They make no live Azure or production policy-provider claim | `make test-catalog` |
| Run the private `service/cluster` placement and ownership core and the portable tests of its Raft ownership adapter, Raft client, ownership publisher, ownership activator, ownership admitter, membership reader and bootstrap checker, over a fake NodeHost and, for the publisher, activator, admitter and bootstrap checker, a fake catalog and, in `TestPublicationStore`, `TestActivationStore`, `TestAdmissionStore` and `TestBootstrapStore`, an actual catalog `Store` over a strict private test fixture of its providers, Blob backend and control dispatcher, with the race detector. It makes no Manager, live Raft group, membership, generation quorum or incumbency, recovery, production-provider, live Azure, production write-admission or final-fence claim, and it runs no real NodeHost; the membership reader's real-NodeHost evidence is the tagged `TestRaftOwnership`'s reads through it and the tagged `TestOwnershipRuntime`'s bootstrap checks, which also read through it; those checks, which have passed in one Linux run, are the bootstrap checker's only real-NodeHost evidence | `make test-cluster` |
| Compile and vet the Linux-only real-NodeHost `TestRaftOwnership` and `TestOwnershipRuntime` without running them | `go test -c -tags iceflow_cluster_runtime -o /dev/null ./service/cluster` and `go vet -tags iceflow_cluster_runtime ./service/cluster` |
| Explicitly regenerate persisted binary fixtures | `make generate-persisted-fixtures` |
| Run public/admin Go client wiring contracts | `make test-clients` |
| Run the `service/transport` contracts with the race detector, including the `Serve`, `StopAdmission` and `Close` lifecycle through the actual TLS gRPC servers over in-memory and loopback listeners; `make test-auth` also runs the package, so `make blueprint` does not list this target. It makes no TLS-material-loading claim, which `make test-tls` covers, and no trusted-provider, `Application.Shutdown`, which `make test-service` covers, operational-bootstrap or database claim | `make test-transport` |
| Run the `service` package with the race detector: `Application` admission precedence for every context-bearing method, refusal after `Shutdown` begins, cancellation and join of admitted calls, frontends signaled at once and joined before the cluster manager, engine, cache and catalog close in order, stop-on-failure without replay, one shared operation with each caller's own cancellation or deadline, `Limited`-pool pressure and partial-construction cleanup, over strict private teardown steps and a fake catalog. It constructs no actual frontend or backend and makes no `service.New` composition, provider, transport-ordering or operational-startup claim | `make test-service` |
| Static analysis and formatting | `make vet fmt-check` |
| Regenerate values, init facade, and protobuf APIs | `make generate` |

`make api-strict` intentionally fails while placeholder-backed exports lack
consumers. Do not add dummy references, tests, or broad exemptions to make it pass.
`blueprint.json` maps API roots and their data shapes to design sections, planned
consumers, and actual test declarations; update it with API changes.
An external-only client requirement may omit planned repository consumers only
when every API root has its own documented external role.

`service/cluster/raft_runtime_test.go` and `publication_runtime_test.go` carry the
`iceflow_cluster_runtime` build tag so ordinary root tests stay portable. Their
`TestRaftOwnership` runs the actual adapter and Raft client on three real
Dragonboat NodeHosts and reads their membership through the membership reader, and
`TestOwnershipRuntime` the ownership activator,
publisher and admitter through that client, and the bootstrap checker through
membership readers, on three more, over an actual catalog
`Store` and `TestPublicationStore`'s strict private fixture. Each uses its own shard, fails
rather than skips off Linux and runs only through `make test-cluster-runtime`,
under the same environment rules as the
[cluster gate module](#separate-cluster-gate-module). After survivors agree on a
new leader, complete one proposal before their next linearizable read: Dragonboat
3.3.8 drops reads as not ready until the leader has committed an entry of its
term, which is how `TestOwnershipRuntime`'s first Linux run failed. Before its
activator reads the fresh shard, the fixture's `replica.barrier` instead registers
and closes one Dragonboat client session with `SyncGetSession` and
`SyncCloseSession`, entries no adapter applies, so the activator observes a
genuinely inactive shard; never seed ownership, sleep, retry or reuse that session
for readiness. With that activation schedule, the whole target passed once on
linux/arm64, in its first Linux run. With `TestRaftOwnership`'s later membership
reads, it passed once more there, in their first Linux run. Those runs predate the catalog's
`CheckActivationMembers`, whose shared activation observation changed the catalog source that
`TestOwnershipRuntime` runs. With that change and the test's later bootstrap
checks, each made once with all three voters live before any NodeHost stops and
required to leave the shard, every adapter's applied-update and recovered-image
counts, the current pointer and the catalog unchanged, the whole target passed
once more there, in their first Linux run, from source whose Go and build
inputs are byte-identical to the source at the time this Linux run was recorded, apart from the later
`service/internal/disk` and `service/internal/staging` packages and their
`Makefile` and `blueprint.json` entries and the later cache ownership model,
private cache entry, Flight runtime probe, private cache fetch, private cache
handle budget and private cache entry index and their `Makefile` entries, which
that target neither builds nor runs. A passing check there
authorizes nothing, and the test's later quorum controls exercise the admitter
and publisher, not the checker.
`make build` and `make vet` compile and vet them. Give the root Raft fixture no
public test hooks.

Root behavioral contracts are ordinary, unskipped `_test.go` tests.
Placeholder-backed contracts intentionally fail if executed. Use `go test -c`,
not `go test -run '^$'`, for compile-only checking: the latter still executes
initialization and `TestMain`. The checker compiles packages into separate,
collision-free temporary paths. A successful blueprint gate is not a successful
behavioral test suite, 100% API use, or evidence of database correctness.

### Separate conformance module

Use the Go version declared in `service/testing/conformance/go.mod` and a C compiler:
`pg_query_go` requires cgo. Run commands from `service/testing/conformance/`, because the runner
resolves `cases.json`, `upstream.lock.json`, and its default cache relative to the
working directory.

```sh
cd service/testing/conformance
```

| Purpose | Command |
| --- | --- |
| Compile the CLI without leaving a binary | `CGO_ENABLED=1 go build -o /dev/null .` |
| Run all Go unit/model tests | `CGO_ENABLED=1 go test ./...` |
| Run one test without cached results | `CGO_ENABLED=1 go test -run '^TestParseActions$' -count=1 .` |
| Static analysis | `CGO_ENABLED=1 go vet ./...` |
| Check formatting without modifying files | `gofmt -l ./*.go` |

The Go unit/model tests are offline and use temporary fixtures. Corpus commands
are separate:

```sh
CGO_ENABLED=1 go run . fetch
CGO_ENABLED=1 go run . verify
CGO_ENABLED=1 go run . inspect
CGO_ENABLED=1 go run . gate
```

`fetch` downloads the pinned archive and extracts its selected corpus into ignored
`.cache/upstream/`; it also accepts `-archive /path/to/postgresql-18.0.tar.bz2`.
`verify` checks provenance and assertions; `inspect` prints grouped typed actions.
`gate` deliberately exits nonzero while coverage and production-path evidence
are incomplete.

Reference execution requires **PostgreSQL 18.0 exactly**, a disposable local
Unix-socket instance, its DSN in `ICEFLOW_TEST_PG_DSN`, and `isolationtester` built
from the pinned PostgreSQL source. The runner creates and drops isolated schemas.
For cases marked `fresh_database`, it also requires `CREATEDB` and creates and
drops a randomly named database so the original public schema stays untouched.

```sh
CGO_ENABLED=1 go run . reference \
  -isolation-tester /path/to/postgresql-18.0/src/test/isolation/isolationtester \
  -report .cache/reference.json
CGO_ENABLED=1 go run . compare \
  -target /path/to/iceflow-conformance-adapter \
  -report .cache/comparison.json
```

`compare` also needs the PostgreSQL DSN and an actual Iceflow adapter executable;
it currently covers differential regression only. Reference results cannot
substitute for Iceflow results or establish ACID compliance.

### Separate cluster gate module

`service/testing/cluster/` is a standalone, test-only module. It requires the root
module through `replace ... => ../../../`, so it builds against the root toolchain,
`service/context`, `service/errors` and dependency graph, and it pins released
Dragonboat `v3.3.8`. Do not switch it to Dragonboat master or v4, a fork, edited
dependency sources or a compatibility shim; the root `go.mod` pins the same release
for `service/cluster`'s adapter and client, and both stay on it. Its `go.mod` and `go.sum`
record the gate's resolved graph, which the root graph can change. From the
repository root:

| Purpose | Command |
| --- | --- |
| Run the portable bounded ownership/recovery model with the race detector | `make test-cluster-model` |
| Run `service/cluster`'s `TestRaftOwnership` and `TestOwnershipRuntime`, then the whole module, with the race detector, including the Dragonboat probes; Linux only | `make test-cluster-runtime` |
| Compile and link the module's tests without running them | `cd service/testing/cluster && go test -c -o /dev/null .` |
| Static analysis | `cd service/testing/cluster && go vet ./...` |

`make build` and `make vet` include the compile-only and vet commands, and
`make blueprint` includes `test-cluster-model`. That target selects only
`TestModel...` tests, which need no network or Dragonboat runtime; name new model
tests accordingly and keep the Dragonboat probes `TestNodeHost` and `TestQuorum`
outside the selector.

`TestNodeHost` runs one real NodeHost, and `TestQuorum` four, each with Pebble
LogDB in its own temporary directory. Both fail, rather than skip, off Linux:
Dragonboat 3.3.8 rejects port 0, and the fixture's random loopback-port policy
(49152-65535, a fresh NodeHost directory per attempt and at most four attempts,
retried only on `EADDRINUSE`) is established only for Linux. Run
`make test-cluster-runtime` only in a disposable Linux environment with a C
compiler and cgo for `-race`, an isolated network namespace without published
ports, enough disk-backed temporary build space for the root dependency graph (a
512 MiB tmpfs `/tmp` was too small), and a prepopulated module cache with
`GOFLAGS=-mod=readonly GOPROXY=off`. The repository contains no VM or container
setup. A model or compile-only result on another platform is not a runtime pass.

`TestQuorum` runs one three-voter shard whose replicas are on separate NodeHosts in
one process through a stop of the replica last reported as leader, survivor
leadership observed in a later term, ordered removal, observer admission, catch-up
and promotion of a fresh replica, a commit that needs the replacement's vote, and
refusal by one live voter of three. Its NodeHost stops are graceful shutdowns
inside one process, not process crashes, network partitions or production
failover; it transfers no snapshot, and Dragonboat 3.3.8 documents observer
support as experimental. Leader updates are local readiness hints, not leadership
guarantees, and do not show that a stop caused an election: commits,
linearizable reads and membership reads are its evidence. Its refusals accept only
`ErrTimeout` or `ErrClusterNotReady` for a valid fresh-deadline request to an
initialized live replica that just served the same shape of request. Each request
is made once and never retried, and a refused proposal does not show that it never
commits.

The model exercises DESIGN.md's ownership, assignment and generation recovery rules
on a finite fixture under the trust, clock, catalog-atomicity, quorum and
process-identity assumptions stated in `model_test.go`. Exceeding a bound must
fail, never truncate, and each guard-removal case must still produce a concrete
counterexample trace.
Neither part establishes multi-voter Raft behavior beyond `TestQuorum`'s schedule,
process crash, partition or restart behavior, real Azure Blob or JWS behavior,
production recovery or any deployment voting, failure-domain, recovery-key,
failover or clock policy.

## Architecture

### Existing conformance harness

The harness separates provenance, transaction adaptation, and execution evidence:

- `upstream.lock.json` pins the archive and inventory of file hashes/line counts.
  `cases.json` maps source and expected-output spans to feature IDs, adaptation
  rationales, expected failures/results, and tables whose committed state is observed.
- SQL is parsed into generated PostgreSQL AST nodes. Each autocommit statement
  becomes an atomic action; each explicit transaction becomes one ordered action.
  PostgreSQL reference execution uses serializable transactions and independently
  checks committed state after failures. Native isolation execution compares the
  complete upstream output, including every permutation.
- The external target receives versioned JSON containing typed AST actions, not
  raw SQL or expected answers. Its observations are compared with the checked
  PostgreSQL baseline. Coverage accounting and release evidence remain separate
  from successful reference execution.

### Service blueprint

The dependency flow is transport/authentication -> application service ->
query/mutation -> transaction coordination -> catalog/Blob and Iceberg I/O.
Keep Azure SDK types inside the Blob implementation, DuckDB out of the catalog,
and mutable catalog pointers out of the query engine.

`service/service.go` is the application/composition root; supporting implementation
packages live under `service/`. `client/client.go` defines the Go `client.Iceflow`
facade, and `client/admin/` provides the administrative facade. Protobuf sources
and generated RPC code belong in `proto/` and `proto/admin/`, not `api/`, client
directories, or `v1/` directories. Clients use caller-owned connections and do not
import the service composition root or bootstrap. Their RPC failures are restored by
`service/errors.FromStatus`, which never exposes status text; callers branch on the
restored category/type and read redirects or constraint IDs with `errors.Details`.

`service/model` owns dependency-neutral identities, generated immutable catalog
values, frozen protobuf boundaries, and generated outcome unions. It prevents a
catalog/transaction import cycle. Query result schemas preserve ordered duplicate
labels; they are distinct from Iceberg schemas with stable field identities.
The generated init facade lives in `service/init/init.go`; handwritten registrations are
in `service/init/bootstrap.go`. Keep custom facade additions in separately accounted
source files, not hidden by generated/framework inventory exclusions.

DuckDB supplies disposable compute; iceberg-go manages table metadata and files.
Immutable catalog snapshots, Iceberg metadata, Parquet data, and constraint indexes
are published through the sole pointer `catalog/current.pb`, using finite leases
and ETag CAS. All catalog changes share one bounded publication lane; multi-table
writes are atomic only within one owner.

Serializable ACID and constraint/FK enforcement are release requirements on every
mutation path, including evolution and restore. Early table primitives must not
expose unchecked writes before the applicable end-to-end gates pass.

Dragonboat selects table write owners; all instances may serve reads. Non-owner
writes return typed redirects rather than being proxied. Readers pin and register
snapshots before I/O so deletion-fenced GC cannot remove live data. Local spill,
staging, cache, and Raft state are disposable. Indexes and caches must preserve
full-scan semantics and never become independent sources of truth.

## Key conventions

### Go documentation

- Write GoDoc as part of the code change, not as a follow-up. Every new or
  modified handwritten Go type, function, and method must have a GoDoc comment.
  Document exported constants, variables, fields, and interface methods too.
- Place `//` doc comments immediately before their declarations, start with the
  declared identifier, and use complete sentences. New packages need a package
  comment beginning with `Package <name>`. Use GoDoc links for referenced symbols.
- Describe the contract, not just the implementation. Include relevant error,
  ownership, lifetime, cancellation, concurrency, and unit semantics without
  promising behavior the code does not provide. Wrap Go comment prose at 120
  columns.
- Update documentation whenever a signature or behavior changes. Before handing
  off work, check the GoDoc for every added or modified declaration; missing or
  stale GoDoc means the change is incomplete.
- For generated declarations, maintain documentation in the source schema or
  generator rather than hand-editing generated Go files.

### Conformance changes

- Preserve exact source/expected spans and hashes, transaction boundaries,
  failure timing, and adaptation rationales. Pin changes must keep the fetcher
  constants and lock file consistent; retain `POSTGRESQL-LICENSE`.
  `fetch -write-lock` explicitly rebuilds the inventory; `stamp` fills new span
  hashes and refuses to overwrite changed hashes. Neither generates answers.
- Every enabled feature requires all applicable upstream assertions and
  permutations. Unknown/unported regions, missing backends, and unsupported AST
  nodes fail rather than skip. The pinned parser is PostgreSQL-17-based; parsing
  success alone is not feature support, and newer syntax must not be rewritten
  away to manufacture a pass.
- Comparisons preserve column types/labels, NULL versus empty string, duplicate
  rows, failure location, and post-action committed state. Sort query rows only
  without `ORDER BY`. `isset.String` represents nullable scalar observations.
- Keep the adapter protocol strict: one JSON document, no duplicate or unknown
  fields, matching case/version/backend identity, explicit completed cleanup,
  and bounded output. Future adapters must exercise real typed RPCs and normal
  admission/publication, not execute SQL directly against DuckDB.
- The harness imports `github.com/gostdlib/base/context` and `base/errors`
  directly, wraps command-boundary failures with `errors.E`, and joins cleanup
  errors rather than hiding them.

### Service implementation

- Follow `PLAN.md`'s Go Design Methodology. Generate service-owned `service/context/` and
  `service/errors/` with `github.com/gostdlib/base/genproject`, and `service/init/` with
  `github.com/gostdlib/base/init/geninit`. `main` initializes/closes through
  Iceflow's `service/init/`, never importing `base/init` directly. Service errors use
  `errors.E`, central typed categories, and permanent markers; retries must not
  inspect message text. RPC handlers return `errors.ToStatus`, whose gRPC code follows
  the error type (DESIGN.md's Error Taxonomy), so classify at creation; a new `Type`
  needs a wire `ErrorKind` and a code there before it crosses the transport.
- Use `base/concurrency` and service-context facilities instead of raw goroutines,
  standard `sync`, or `x/sync`. Use `Group`, typed `Pool[T]`, bounded pools, and
  `sync.Flight` with independent waiter cancellation. Parked readers/watchdogs
  use the underlying `Default()` pool rather than holding Limited slots; producer
  I/O and renewal/control work need capacity independent of waiters. Channel
  cancellation must account for already-received or undelivered resources,
  especially `chans.ResultOKCanceled`, without publishing expired results.
- Constructors use value-threaded `Option func(options) (options, error)` with
  `With*` functions before the constructor, a variadic named `options`, and a
  `resolveOptions` helper: defaults -> ordered application -> final validation.
  Required-args structs have a called `validate()`; context stays first and options
  last. Declarations stay on one line, shortening names or using args above 140
  characters; call sites may wrap and Go comments target 120 columns.
- Generate immutable snapshot values and tuple lookup identities; wrapping a
  map/slice does not copy it or make nested pointers immutable. Keep private
  overlays mutable and freeze/copy ownership at publication boundaries.
  Closed Go result variants use generated unions with guarded accessors and
  explicit unset errors. Generated unions/tuple maps are not wire encoders.
- Use `isset` only for meaningful absent-versus-zero distinctions, assign
  `Set`/`Unset`, and guard presence-sensitive `V()` reads. Unset values marshal as
  null, not omission. Use `sizes.KiB`/`MiB` for binary byte limits; `sizes.Byte`
  means eight bits. Do not convert row/worker counts or decimal Azure limits.
- Public APIs accept typed protobuf plans, not SQL. Generate from the proto
  directory with `bufme`, not `protoc` or `bufme --grpc`. Use one source per
  directory: public `proto/iceflow.proto` and admin
  `proto/admin/admin.proto`; persisted messages belong in `proto/storage/`,
  the semantic projection of catalog-internal requests in `proto/command/`,
  deployment configuration messages in `proto/config/`, and the private Raft
  ownership log entries and snapshots in `proto/raft/`.
  gRPC stubs go into `*_vtproto.pb.go`.
  All executable DuckDB paths require `safe.Query`; dynamic queries use
  `sqldb.Builder` and bound arguments. Production `safe.NewUnsafe` is prohibited.
  Resolve stable field IDs to collision-free engine aliases: quoting does not
  make DuckDB case-sensitive.
- Write Iceflow-owned data/control files as protobuf, not JSON, including
  catalog records, results, and fixture manifests. Do not add JSON or base64
  envelopes around protobuf. Use JSON when an external integration requires
  JSON; preserve native formats such as Iceberg metadata JSON, Avro, Parquet,
  and the selected SSTable format rather than converting them to JSON or proto.
  Hash stored objects as exact bytes. Semantic hashes use the separately
  specified canonical protobuf projection contract, not an assumption that
  deterministic protobuf marshaling is portable canonicalization.
- Output namespaces include both transaction ID and attempt ID. Lease acquisition
  IDs are unique per physical request and cannot be replayed; Azure acquisition
  retries use `MaxRetries: -1`, not zero. Publication retries and ambiguous outcomes
  must follow the documented fencing protocol rather than generic mutation replay.
- Custom service setup/teardown is registered before `Service`; dependent shutdown
  work needs explicit ordering because registered closers run in parallel.
  Attach initialized context clients at the generated insertion points, and log
  through `context.Log(ctx)`. Missing required clients cannot become successful
  no-ops, and shutdown cannot turn an ambiguous publication into an abort.
- Apply the [Go test methodology](../DESIGN.md#go-test-methodology) to tests in
  either module: same-unit/shape tables, `Success: `/`Error: ` row names,
  `for _, test := range tests`, `wantErr`, `t.Context()`, and `t.Parallel()` with
  documented exceptions. Retain the existing direct-loop style rather than adding
  `t.Run`; use fakes, not assertion/mock frameworks. Typed-error assertions name
  the caller branch they protect; conformance error-code comparisons remain required.
