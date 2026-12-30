# Iceflow Design

## Status

Proposed design for the first implementation. This document refines
[`PLAN.md`](PLAN.md) into concrete storage formats, package boundaries, APIs,
transaction semantics, and failure behavior.
ACID compliance with serializable transactions and enforced integrity
constraints is a release requirement, not a claim that this proposed design
is already an implemented or verified database.

The root Go module combines the [API blueprint](PLAN.md#api-blueprint) and
unimplemented operations with runnable paths. The catalog-only daemon serves metadata from
an existing signed catalog. The [local query demo](README.md#run-a-query-locally) executes
bounded reads over fixture storage; separate offline drills exercise writes and recovery.
Neither is a deployed protected scan or an authorized production writer. See the
[eight-phase delivery status](PLAN.md#delivery-status) for what has been verified and what remains open.

The persisted-format contract uses protobuf for all Iceflow-owned data/control
files. External integrations keep their required native formats, including
Iceberg metadata JSON and binary Avro/Parquet/SSTables. Stored-object digests
cover exact bytes; semantic hashes use explicitly specified canonical protobuf
projections, not an assumption that ordinary deterministic marshaling is portable.
The schemas and format fixtures are distinct from the production catalog
encoder/validator, and neither discharges the outstanding storage/protocol proof gates.

## Goals

Iceflow provides:

- SQL reads and joins over Iceberg tables.
- Transactional append and copy-on-write table mutations.
- Atomic visibility of changes to one or more tables for Iceflow clients.
- Serializable ACID transactions with enforced NOT NULL, CHECK, UNIQUE,
  PRIMARY KEY, and FOREIGN KEY constraints.
- Explicitly deferrable key/FK constraints and same-owner cascading changes.
- Rebuildable Blob-backed key indexes, deduplicated immutable fetches, and a
  disposable versioned write-through hot cache.
- Concurrent-writer conflict detection.
- Query execution that can spill to disposable local disk.
- Live forward-only read cursors without holding catalog locks while streaming.
- Recovery when a process restarts with an empty local filesystem.
- A versioned gRPC and protobuf API.
- Pluggable authentication with Microsoft managed identity as the first
  supported credential source.
- Per-table read, write, and read-write authorization.
- Delegated namespace-create, table-restore, and REFERENCES capabilities.
- Active-active reads with one Dragonboat-selected write owner per table.
- Ownership redistribution when an instance joins, drains, fails, or leaves.

Azure Blob Storage is the only authoritative persistent system. The service
does not require a database, metastore, REST catalog, Spark cluster, or durable
local volume.

## Non-Goals

The first release does not provide:

- A standard Iceberg REST catalog.
- Safe writes from clients that bypass Iceflow.
- General interoperability for catalog discovery. External Iceberg readers
  must be given an exact table metadata location.
- Arbitrary SQL DDL or DML.
- Row-level delete files or deletion vectors.
- Atomicity for external side effects outside Azure Blob Storage.
- An unrestricted multi-tenant SQL sandbox.
- Durable Raft consensus across a simultaneous whole-cluster restart.
- Transparent forwarding of writes received by a non-owner.
- Durable cursor continuation or cursor failover after an issuing process restarts.
- Cross-owner cascading writes, disabled/unvalidated constraints, or arbitrary
  SQL in constraint definitions.

## Decisions

### Azure Blob compatibility

The transaction protocol uses immutable objects and an ETag-guarded replacement
of one Blob. It does not require rename operations, directory semantics, or
ADLS Gen2 hierarchical namespace. It therefore targets both flat-namespace
Azure Blob accounts and HNS-enabled ADLS Gen2 accounts.

All objects involved in one Iceflow catalog live in one storage account and
container. Cross-account or cross-container commits are out of scope.

### Custom catalog

Iceflow implements a small Blob-backed Iceberg catalog. It does not use
Iceberg's Hadoop catalog because correctness must not depend on filesystem
rename behavior.

The catalog has one publication pointer, `catalog/current.pb`. Catalog
snapshots, Iceberg metadata, Parquet files, and auxiliary index objects are
immutable. Constraint definitions and index references publish with the table
state, never through an independent pointer. Separate mutable
Blob control records coordinate lifetimes, transaction outcomes, and the
global publication lane; they are not alternative publication points.

### Query engine

DuckDB is embedded as disposable compute. It reads exact Iceberg metadata
locations, executes SQL, and spills to local temporary storage. DuckDB does not
own durable metadata and its transaction manager is not used as the Blob commit
protocol.

### Service interface

Public and cluster-administration interfaces use versioned gRPC services
defined with protobuf. Generated code is produced with `bufme`; `protoc` and
`bufme --grpc` are not used.

Non-owner writes return a typed gRPC redirect containing the current owner
endpoint and ownership epoch. The server does not proxy the request.

### Authentication and authorization

Authentication is provider-based. The initial provider validates Microsoft
Entra ID access tokens acquired by a client through managed identity. Managed
identity itself is the client-side token acquisition mechanism; the gRPC server
receives and validates a bearer JWT.

Table ACLs and delegated capabilities are versioned in catalog snapshots.
Data permissions are read, write, and read-write; namespace-create,
table-restore, and REFERENCES grants are separate capabilities. Authorization
denies by default.
Grant changes use the normal catalog transaction and require no process or
cluster restart.

Each RPC authenticates at admission and authorizes against current catalog
ACLs, including when reading historical data. New RPCs observe a newly
committed ACL immediately. An admitted read keeps that authorization only for
its bounded registered lifetime. Writes reauthenticate and reauthorize against
the current catalog during commit;
an ACL change therefore prevents an old writer from publishing after access is
revoked.

### Cluster coordination

Dragonboat provides one ephemeral Raft group for live membership and table
ownership decisions. All instances may serve reads. A table has exactly one
published write owner.

Dragonboat uses an in-memory state machine. Dragonboat still requires a LogDB,
WAL, and snapshot directories while a process runs; those directories live
under Iceflow's disposable local root and are never uploaded to Blob. A
restarted process joins with a new replica incarnation rather than attempting
to recover lost Raft state.

Replica replacement uses a surviving quorum. Majority-state loss or total
restart requires the authorized predecessor/successor transition defined in
Generation recovery protocol; startup membership alone grants no recovery
authority. Blob generation/epoch/incarnation fencing precedes activation.
Reads do not require old Raft state.

### Mutation model

The first release uses copy-on-write:

- Appends add new Parquet data files.
- Updates, deletes, and merges replace data files.
- No positional deletes, equality deletes, or deletion vectors are emitted.

V1 rewrites the entire table for updates, deletes, and merges. Candidate-file
pruning is a later optimization, gated on file-level predicate correctness
tests.

### SQL boundary

The public API never accepts raw SQL in version 1. Reads and writes use typed
protobuf plans. Iceflow resolves logical tables through the pinned catalog,
authorizes them, and compiles the plan into a `github.com/gostdlib/db/safe.Query`
plus bound arguments.

All executable DuckDB paths accept `safe.Query`, never `string`. Static SQL is
created with `safe.NewSafe`, whose type accepts only compile-time string
constants. Dynamic SQL uses a `gostdlib/db/sqldb.Builder` configured with
DuckDB's question-mark placeholders and ANSI double-quoted identifiers.

`safe.NewUnsafe` is prohibited in production Iceflow packages. The final DuckDB
adapter checks `Query.IsSafe()` and rejects unsafe queries even if one reaches
the adapter.

## System Architecture

```text
                           Azure Blob Storage
                    +--------------------------------+
                    | catalog/current.pb          |
                    | catalog/snapshots/*.pb       |
                    | transactions/*/attempts/*      |
                    | control/*; maintenance/*       |
                    | tables/.../attempts/<tx>/<n>/  |
                    |   metadata/*; data/*.parquet   |
                    |   indexes/<constraint-id>/*   |
                    +---------------+----------------+
                                    ^
                                    |
                      immutable writes + lease/ETag CAS
                                    |
+-----------------------------------------------------------------------+
| Iceflow instances                                                     |
|                                                                       |
|  gRPC API <-> authn/authz                                             |
|      |                                                                |
|      +--> Dragonboat Raft --> membership and table ownership          |
|      |                                                                |
|      +--> transaction coordinator --> Blob-backed catalog             |
|      |             |                         |                         |
|      |             +--> iceberg-go ----------+                         |
|      |                                                                |
|      +--> query coordinator --> DuckDB                                |
|                                  |                                    |
|                                  +--> Azure Iceberg/Parquet reads      |
|                                  +--> local temporary spill/staging    |
+-----------------------------------------------------------------------+
```

## Blob Layout

```text
<prefix>/
  catalog/
    current.pb
    snapshots/
      <catalog-snapshot-id>.pb
  transactions/
    <transaction-id>/
      identity.pb
      status.pb
      attempts/<attempt-id>/
        intent.pb
        uploads/<location-sha256>.pb
        objects.pb
        validation.pb
        proposal.pb
        result.pb
  control/
    lifetimes.pb
    publication
    genesis/<authorization-id>.pb
    genesis/receipts/<sha256>.pb
    recovery/<authorization-id>.pb
    generations/<generation>/<sha256>.pb
    roots/<manifest-sha256>.pb
  tables/
    <namespace>/
      <table>/
        attempts/<transaction-id>/<attempt-id>/
          data/
            <data-file-id>.parquet
          metadata/
            <immutable metadata/manifest name>
          indexes/<constraint-id>/
            <run-id>.sst
            <manifest-id>.pb
  maintenance/
    gc-lease
    candidates/<manifest-sha256>.pb
    sweeps/<sweep-id>.pb
```

Raft logs, votes, terms, membership, and state-machine snapshots are not stored
in this Blob layout.

Names are generated before upload and are never reused for different content.
An immutable write uses `If-None-Match: *`. If an object already exists during
a retry, Iceflow accepts it only when its length and SHA-256 digest match the
expected object.

Blob "directories" are naming prefixes only. Correctness never depends on
listing order, directory creation, or rename.

`transaction_id` is the deterministic, catalog-scoped identity defined below.
`attempt_id` is a positive uint64 counter scoped to that transaction, encoded
as canonical decimal without leading zeroes; it is not globally unique.
The pair identifies a never-reused attempt. Each attempt's protected namespace
is the explicit set of slash-terminated
`tables/<namespace>/<table>/attempts/<transaction-id>/<attempt-id>/` prefixes
for its effective output tables, plus its
`transactions/<transaction-id>/attempts/<attempt-id>/` control prefix.
These layout-relative examples are stored as full canonical Blob-name prefixes,
including the configured warehouse prefix. Persist the complete prefix set in
the immutable intent and registration before any upload and freeze it for that
attempt. An unexpected output table fails; changed effective targets require
fenced resolution and a newly admitted attempt, not an in-flight prefix expansion.
Upload intents, final inventories, Parquet writers, Iceberg FileIO, and index
writers all use this same allocation rule. Reject output outside those prefixes.
Catalog candidates retain their globally unique snapshot names and are
individually inventoried before upload; they are not inferred from table prefixes.

GC matches canonical Blob names against exact slash-terminated prefixes, not
substrings, numeric prefixes, or filesystem-normalized paths. Transactions A/1
and B/1, and attempts A/1 and A/10, have disjoint namespaces. Reusing an existing
file is a reference to an already-protected root, not moving or copying its name
into a new attempt. Closing an attempt never permits reuse of its prefixes.

### Blob control objects

In addition to immutable table and catalog objects, the protocol uses:

- `control/lifetimes.pb`: ETag-CAS registry and GC state, protected by a
  finite Azure lease on this same Blob.
- `control/publication`: finite Azure lease for the global publication lane.
- `transactions/<id>/identity.pb`: immutable principal/key/request-digest
  binding; attempt intents, inventories, validation receipts, proposals, and
  results are immutable.
- `transactions/<id>/status.pb`: ETag-CAS attempt/outcome index, updated only
  under the lifetime gate; reconstructible from intents and commit evidence.
- `control/recovery/<authorization-id>.pb`: immutable recovery authorization.
- `control/generations/<generation>/<sha256>.pb`: immutable generation proposal.
- `maintenance/sweeps/<sweep-id>.pb`: immutable deletion plan, referenced by
  the lifetime registry before any destructive call.

The registry contains `format_version`, monotonic `revision`, registrations
(`id`, `incarnation`, `kind`, `root_snapshot`, `output_prefixes`, `expires_at`,
`absolute_deadline`, plus `transaction_id` and `attempt_id` for writer roots),
and pending/completed sweep references. Large root sets
and candidate lists use immutable digest-addressed manifests. Registration
quotas bound registry size. Every referenced record has a SHA-256 digest.
Non-genesis current pointers and snapshots carry `request_digest`,
`proposal_digest`, and `attempt_id`; all pointers/snapshots carry
`generation_record` location/digest.
Snapshot digests are external to their own hashed body. The proposal digest
uses the exact projection defined in Canonical encoding and digest contract,
including the result/validation descriptors and publication lease ID. Insert
that digest into the candidate, hash the final snapshot bytes, then finish the pointer.
This ordering avoids hash cycles.
Each non-genesis snapshot also adds `parent_snapshot_sha256`; verify this
hash-linked ancestry from the freshly read current pointer, never infer a
commit merely from an uploaded candidate snapshot. Provision the mutable
control Blobs with conditional create before admitting requests; missing or
unsupported control state disables publication and destructive maintenance.
The Blob Store Abstraction exposes finite lease acquisition, renewal, release,
and lease-ID conditional writes for these protocols.

As an accepted v1 adjustment of the provider contract, with no new catalog v1
schema, journal or path, the catalog performs all of its Blob I/O through its
client of a control dispatcher that the composition implements. The dispatcher
is a mandatory, stateful, crash-recoverable domain that exclusively owns every
write to the scope's counted control prefixes; the catalog never writes control
state any other way. Without a dispatcher the service refuses to compose; there
is no permissive fallback to direct writes. The dispatcher owns the durable
pending effects: before forwarding a write it durably records the write's exact
scope, destination, condition, size, digest and recoverable bytes, never
credentials, and it enforces limits on pending operations and pending bytes. It
admits each write authoritatively, admits new growth only against a fresh
synchronized (linearizable) observation of the scope's retained control bytes,
and enrolls a work's completion budget atomically with its first write; the
capacity reserved for the work's later required and terminal writes stays
reserved. A client admits nothing until the dispatcher's shared recovery
completes, and closing a client or the catalog joins its calls and retains every
pending effect. Only the dispatcher settles an effect, and only when the write
is known never to have been sent, has physically completed, or provably can
never succeed under its original condition. Absence, caller cancellation,
listing membership, a failed reconcile request or a missing acknowledgement
never settles one. Recovery never replays a publication capability.

The first implemented dispatch path is a private, single-use cell for one
immutable transaction identity, not a `ControlDispatcher`. The provider's
`proto/dispatch` cell is outside the catalog's **counted prefixes** and uses
its own format. Canonical pools keep it under `dispatch/` in the same scope. It
requires a cell bound to the exact account and destination with exclusively
allocated capacity. A private pool can provision those cells from a single,
externally pre-funded, never-reset provider root dedicated to one scope.
One ETag CAS reserves a fixed allocation per transaction before a conditional
create at its deterministic provider location. A fresh client can finish a
partly provisioned cell, but cannot adopt a differently funded cell, resize
the allocation or reuse it for another transaction. Root and cells must have
exclusive, trusted provisioning; this is not a synchronized observation of
the catalog or a scope-wide `ControlDispatcher`. One ETag CAS on the empty cell enrolls the operation ID,
recoverable bytes and SHA-256, charges their length and reserves the declared
completion bytes. Only the acknowledged CAS winner may issue the identity's
`If-None-Match: *` create. A lost enrollment response may strand an unsent
intent; recovery cannot distinguish it from a delayed send.

After an acknowledged enrollment, a pooled sender reads the allocation root and
checks the other cells for its operation ID before the target request. Root
allocations only accumulate, and enrolled IDs are permanent. Of two competing
enrollments of the same ID, the later one therefore sees the earlier one, even
without a multi-object snapshot. Both can refuse, but they cannot both send.
A collision is an idempotency mismatch; a collision or failed scan leaves the
cell enrolled, not available for retry. This bounded scan covers identity and
initial status writes through one pool only.

The provider root can declare a tighter pair of limits on unfinalized grants:
a count and a byte ceiling. A grant reserves one possible pending create (the
two creates are sequential) and its entire funding against these limits.
This intentionally overcounts pending bodies to avoid a second journal or
cross-record admission race. Acknowledged, missing and ambiguous cells all
keep their envelopes until the root records final settlement; a backed status
write needs no additional envelope. Permanent allocation count and retained
capacity still apply separately. Older roots without this pair use those
outer limits. A partial or inconsistent declaration is refused.

Recovery reads the cell and the permanent identity, never resends, and records
a verified exact match by CAS without releasing the completion reservation.
That observation proves the desired bytes are present, not who wrote them.
Absence, conflicting bytes and failed verification leave the intent pending.
Neither the cell nor the identity may be reset, deleted or reused. Enrollment
derives the exact revision-zero status from the scope- and transaction-bound
identity, checks the reservation can cover it and leaves encoding room for
both operations and observations. After observing the identity, a fresh client
can spend that reservation once: a CAS records a distinct operation ID and
the initial status bytes and digest before sending a create-only `status.pb`.
Recovery can record that it observed those exact initial bytes; an already
advanced status is not that evidence and is never overwritten. The same CAS
that records the status observation retires the unused completion reservation.
The cell's balance is derived from its verified durable state, not from an
acknowledgement: both original body lengths remain charged and only the unspent
balance falls away. To make that surplus available across transactions the
pool reads its allocation and the verified final cell, then CASes the root to
charge only the two body lengths. An ambiguous reply never credits a delta:
a fresh allocation sees either the original charge or the final one. A
settled grant never recreates a missing cell. This does not permit cell
reuse or account for later growth of the mutable status. The path remains unwired: it does not
measure retained scope bytes, recover a whole scope or handle publication.

A caller-driven recovery pass can visit the identity allocations in one pool
root read. It completes missing **provider** cell creation, verifies enrolled
target effects without dispatching them, and settles surplus from verified
final cells. It stops on the first error, retains earlier progress, and does
not enroll a missing status on behalf of a caller. This pass is not a shared
startup barrier: allocations made concurrently may require another pass.
The private identity-domain wrapper gates allocations through all clients
attached to one instance until one caller-driven recovery pass succeeds.
A concurrent start is refused, a failed pass leaves admission closed, and a
new domain starts closed even over the same provider records. No process lock
or durable flag proves that another domain has stopped writing. This local
gate is not a cross-process barrier or the complete dispatcher.
In particular, taking a lease on the provider root cannot revoke a previously
sent `If-None-Match: *` on a different Blob. A successor can read the target
as absent after takeover and the original create can still apply afterward.
Neither a refund nor a retry follows from that observation. Before enabling
deployment admission, bind the counted namespace to one exclusive provider
domain and specify how recovery preserves the pending charge or establishes
a condition enforced at the original target. This is independent of the
GET-only reader's ability to report a completed receipt.

One candidate rule for **immutable creates only** is to keep each ambiguous
send's full charge, including when listing can already see its bytes. In the
one-root fixture of `TestRetainedChargeModel`, an unrelated create can then fit
without waiting for the old response. Counting a visible object twice can
refuse work that would fit; it must never result in a refund. The new grant
must also be conditional on the allocation root version used to compute it.
The model takes each peer's listing and root read in one step. Refunding the
absent old create, refunding an acknowledged grant before its target appears,
or letting two grants use the same stale root each lets physical bytes exceed
the ceiling. This is not the `ControlClient.Refresh` contract: an upper
bound is not a synchronized inventory. It neither handles mutable targets
nor establishes that all writers share the accounting root.

For cooperating canonical pools the root name is fixed: `dispatch/pool`
relative to the catalog scope, with permanent cells in `dispatch/pool.cells/`.
Neither a second root name nor a separate provider store is a configuration
option. A canonical scope prefix cannot contain an exact `catalog`,
`transactions`, `control` or `maintenance` segment: its independently funded
writes would fall inside a possible ancestor's counted inventory. This is
checked without listing or relying on which scope was opened first. The
`tables` segment is reserved too: under another catalog's attempt `indexes/`
directory, a nested `catalog/current.pb` would look like an index manifest
to the outer garbage collector. Each
attachment uses a fresh client from the pool's single trusted factory, not
a caller-supplied replacement. Its catalog view hides provider
records but rejects invalid listing results rather than filtering them away.
The prefix must leave room for the supported read upload (164 runes and six
segments), not just for a provider cell. Opening a pool never creates or
resets its funding. The local demo
provisions it only in the new session's volatile store. Provider records do
not count as catalog bytes but do use the local store's space and object
slots. This convention cannot stop another Azure principal from writing
directly, restoring an earlier version or provisioning a different backend.

For deployment, checking that a provider root names the scope is insufficient:
two different roots can both name it. A grant on the second root can consume
space still promised by the first. A production binding must work in the
reverse direction as well: exactly one never-rebound root for the counted
scope, with all provider and target clients addressing their bound accounts.
It must exclude bypass writes and rollback, deletion or recreation of the
root and its cells. An `az://` object location alone omits the account.
An immutable-create reservation includes its completion budget, pending
operation slot and permanent allocation entry, not just the body bytes.
An absent target releases none of them. Mutable status and registry
replacements are outside the model, even when their size delta is zero.

The private canonical-layout recovery path permits a narrower case than a
general upper-bound scan. With **exactly one** unobserved immutable identity
and only identity-initialization records, stable root and cell ETags bracket
all listing pages. Under the sole-writer assumption, the only possible
change between pages is that one create landing. The inventory therefore
describes a real instant whether or not it contains the object. Growth still
charges its whole pending body, its completion reservation, and all held
bytes. Listing the expected size and digest does not settle the create. A
listed pending identity may temporarily cost twice its bytes; fresh readback
and a successful observation CAS are required to remove that extra charge.
A grant that fails only because of those double-counted bytes is temporarily
unavailable. If it would still not fit without double counting, capacity is exhausted.
With **two** pending identities and no other changes, every listed object
still exists at the last page of the final List call: in particular no delete
or overwrite of a counted object may race the listing. After that call returns,
the pool GETs each omitted target, including one whose position fell on the
last page. A clean missing-object answer proves that target was also absent
at page end, even if it appears during the next GET. The listing is therefore
exact at page end. A listed candidate must match its enrolled size and digest.
A positive GET, ambiguous response or failed cleanup refuses the cut, as
does any change to the bracketed provider versions. Both pending creates stay
fully charged. `blob.MissingObject` distinguishes Azure's exact `BlobNotFound`
from a missing container, a generic 404, or a compound failure; the local
client identifies a negative lookup in its existing namespace explicitly.
`TestInventoryCutModel` demonstrates why per-position checks and checks
before final page receipt are too early. The model itself calls no Blob API.
Three pending identities or an absent initial status do not qualify. Legacy
pools keep their strict behavior. Only a fresh identity allocation may use
this extra headroom: first-attempt and cursor enrollments still require an
idle cut, even with spare capacity. A retryable refusal does not promise
progress: if the original sends were dropped, multiple unobserved targets
can block indefinitely. No branch retries the original target
write or grants authority to a deployment process.

Attached clients issue client-bound cell handles. Closing an attachment
refuses later operations through those handles, joins the attachment's
admitted operations without canceling them, and leaves durable effects and
the underlying stores for other clients. Canceling a close wait does not
reopen admission or finish the join.

An attached identity client accepts the catalog's `ControlWrite` envelope for two cases:
the identity's beginning create and its initial status create. It
checks the transaction, destination, use and condition, consumes exactly the
declared size to EOF, and checks the digest before enrollment. The status body
must equal the one derived from the enrolled identity. A Begin derives its
funding from the validated identity size plus the requested completion
reservation before opening a cell; it rederives the transaction ID from the
scope, principal and idempotency key with the same canonical hash as the
catalog. Malformed, misbound and underfunded beginnings
cannot consume permanent allocations. A backed status write requires an
existing funded cell and confirms the enrolled identity if not yet observed.
When `Identify` found the identity by readback, its status create uses the
zero-budget beginning form; it too requires the same already-funded cell
and can neither allocate nor enlarge it.
Apart from the first attempt's conditional status and registry replacements below, no other write is forwarded. This is not a complete `ControlClient`
implementation. The real `Store.Identify` has exercised this fresh-identity
path with fixture reads, trust and storage. Its refresh first reconciles
existing pool enrollments without resending target creates. An applied
identity whose reply was lost is reported as existing, not as a creation
acknowledged to this caller. Dropped identity or status creates remain
indeterminate and are never physically replayed by this profile; repeats after
successful initialization read back existing records. Later attempt and
publication paths are not established by this integration.

Fixture recovery also covers a target create that applies after its caller cancels
and its attachment closes. A fresh domain refuses admission while the target is
absent; after the original request applies, recovery observes it without replay.

The identity pool can report its own logical balances without allocating or
repairing anything. It reads the root and every named cell, then checks the
root and those cells again. Equal strong version tags (or the same absent
cell, under the no-deletion rule) bracket a common instant. A changed version
yields no report. The balances separate observed record bytes, unresolved
creates, unspent completion reservations, other funding held by allocations,
and free pool bytes. They do not measure other catalog records, later status
growth, provider storage costs, or bytes outside the pool, and grant no permit.
Separately, a streaming inventory lists `catalog/`, `transactions/`, `control/`
and `maintenance/` and sums the listed lengths. A failed page yields no total.
Neither pages nor prefixes share an atomic boundary; the inventory is not the
synchronized retained-byte observation needed to admit growth.
A stricter observation refuses to list while this pool has unresolved target
writes and brackets the listing with the same root and cell ETag checks used
for its balance. A concurrent enrollment invalidates the observation. This
protects against writes through this identity pool only; without exclusive
ownership of **all** counted mutations it still grants no admission permit.
Before allocating a new identity grant, the pool takes this stricter observation.
It counts listed bytes once, adds other grants' held bytes and unspent reservations,
and requires room for the requested grant within the configured ceiling. Allocation
uses the observed root's ETag; simultaneous grants cannot spend the same headroom.
An existing grant can finish without repeating the listing. This check does not
fence independent writers and is not enabled as production scope admission.

The next conditional write is attempt 1 replacing
the exact initial `status.pb`. It requires an observed initial status in a funded
cell, reads the target and compares both its bytes and its ETag with the required
predecessor, then reconstructs the proposed revision using the catalog's own
attempt allocation and encoding. The timestamp is input, not proof of server
time. A valid inspection reports the byte increase separately from the required
completion budget. The inspection alone authorizes nothing. For a settled
initialization, a pool root CAS enrolls the recoverable replacement bytes,
digest, operation ID, predecessor size and digest and original strong ETag,
and funds both the retained delta and the full 64 MiB completion reservation.
The pending count and byte ceilings cover one operation and the full new body
plus that reservation. Only the acknowledged CAS winner can perform the
cross-cell ID check and send once under the original `If-Match`, without a
lease on the status. Recovery never sends; it confirms exact bytes under a
different ETag and keeps all completion funding. Neither an unchanged
predecessor nor a different successor is confirmation.

The same pool supports one backed completion: replacing that exact admitting
status with the catalog's admission-failed terminal status. It checks a fresh
predecessor read, original strong ETag, typed reason, and exact reconstructed
revision. A single root CAS observes the admitting bytes and enrolls the
terminal write. No second allocation or growth listing is required. Each
first attempt reserves provider encoding room for an 8 KiB terminal enrollment
(including the condition and eventual observation); larger records are refused.
The sender checks the operation ID before the one conditional replacement.
Only observing the exact terminal bytes at another ETag retires the outstanding
reservation and pending envelope, leaving the identity and actual terminal
status lengths charged. If that replacement never arrives, recovery neither
replays nor refunds it. This does not resolve executing or publishing attempts.

**Proposed inline first-writer funding (not implemented).**

Use format 2 only in a **fresh, exclusively bound scope**, at the same
canonical `dispatch/pool` name. Do not initialize over an existing root,
rebind a scope, migrate a v1 promise or infer exclusive ownership from
process absence. Prefer one atomic enrollment of the complete conditional
request over creating an evidence sidecar: a sidecar adds another *object*
whose late mutation needs independent fencing, funding and recovery. One
Blob `Put` need not be one HTTP request; staged uploads require block writes
and a conditional block-list commit. Exclude every older binary, including
a rollback, from attachment to this scope. A v1 loader reports an unknown
format or over-limit root as corruption; its refusal is not an access fence.

Admission must reserve for a terminal **before** dispatching the writer
registry insertion. The newly admitted status's eventual ETag is not yet
known, nor are the eventual reason, observed pointer and ancestry. For a
first NEW writer without a capability, use the catalog's whole encoded
status ceiling (64 MiB), not the measured length of a sample terminal.
This only covers encodable outcomes: it does not guarantee that arbitrarily
large input can be encoded or that the required fence can be acquired.
Do not truncate a typed reason, substitute a digest for recoverable bytes
or invent a terminal decision when the supplied evidence is not encodable.
Funding the whole path at insertion is a deliberate stronger admission rule:
deferring the NEW reservation could leave a live registry row whose only
funded path is admission failure and removal.

An inline receipt must also retain the exact strong `If-Match`. Blob's
`ETag.Valid` checks syntax, not a byte ceiling. Require a producer contract
bounding the length of **future** status and registry versions (including
renewal, removal and clear conditions); checking the current
one, or guessing from Azure examples, does not bound its successor.
Without that contract, refuse this form of writer admission before it
changes any target. The provider root has its own independently enforced
encoded byte ceiling: reserve the fully populated receipt (including its
operation ID, condition, full body, SHA-256 and observation), all enclosing
protobuf length prefixes, and every other promised receipt and settlement.
Reuse the five `AttemptTerminal` wire fields, **not** v1's admission-failure
size policy or binding to the ADMITTING body. Format 2 must retain a
publication-specific NEW enrollment and its observation and bind the
terminal to the exact observed NEW bytes and version. A root ceiling equal to the catalog target ceiling is
insufficient. Without separately proven compaction these inline bytes
remain charged for the root's lifetime; a full scope refuses new work.
Do not silently replace exact conditions or pending bodies with digests.

For budgeting one **stationary first writer**, the candidate `WriterHistory`
submessage has seven optional effects. Fields 1–7 respectively retain
registry insertion, NEW, competing admission failure, admitted terminal,
writer-only removal, first clear (ticket-only or combined), and the
independently authorized recovery clear. The three unleased status effects
use the five-field `AttemptTerminal` wire shape. The four registry effects
use the six-field `TicketRenewal` wire shape including the gate lease ID and
**full replacement body**, without reinterpreting a v1 renewal as a clear.
Fields 8–14 respectively retain the strong status or registry version at
which each effect's desired bytes were verified or its losing condition
was proven spent. An observed flag means the former, not authorship. An
unobserved effect with a recorded fence needs independent positive evidence
of the permitted alternative at that version; a changed ETag on its own
cannot justify a transfer. For identical competing clears the observations
do not identify the sender. These are proposed field numbers, not a codec.

Reserve every field, including the confirmation-sized flag and version
for every effect, even when some paths are mutually exclusive. Insertion
and NEW have known lengths; price each other body at the catalog ceiling,
including the losing failure and the distinct second clear. Registry and
status versions may have different producer bounds. For this stationary
case the separately retained ticket installation/renewals, ADMITTING and
the preceding effects supply exact predecessors. A different predecessor
or post-insertion renewal needs new funding and an authenticated history;
do not reconstruct it from sizes. For comparison, place this submessage
at field 11 of the matching `FirstAttemptBegin` in a v1-shaped baseline,
leaving every v1 promise in place. The submessage is only one part of a
fresh root: reserve its enclosing lengths, other grants, standing scope
reserve and any earlier uncompactable histories as well.

This encoding reserve is not retained growth or transport capacity. Charge
net target growth against retained credit, and reserve the **whole** body
and a `pending_operations` slot for each independently outstanding logical
target request. This is not a bound on block staging or HTTP attempts.
For example, the Azure adapter splits a 64 MiB unleased status replacement
into sixteen 4 MiB blocks and one block-list commit. Only the commit
carries the status ETag. Spending that ETag bars a late commit, not a
late block. Do not refund staging on status observation or assume a
sequential adapter holds only one buffer across transport calls.
Transfer the existing attempt's pending terminal envelope only after NEW has
been observed and any outstanding admission-failure send has been durably
recorded as fenced by the consumed ADMITTING version. Otherwise fund both
independently or refuse the competing enrollment. Do not double-charge
one transferred 64 MiB promise. An admission-failure and a NEW write on the same admitting
ETag can race: at most one lands, but each outstanding request needs its
own slot and body until positively settled or fenced by the target.
Account separately for the registry insertion, NEW, terminal,
writer removal and ticket clear, respecting the alternative combined cleanup
and the preexisting attempt reservation; do not spend one credit twice.
The combined removal consumes the first-clear slot instead of sending a
writer-only removal followed by a clear. Do not send a competing cleanup
while insertion or another cleanup is unresolved. A distinct recovery
clear is the specifically authorized exception for a stranded first clear,
not an ordinary alternate cleanup. Only the ticket-only clear after observed
writer removal is eligible. A combined removal edits the registration as
well as the ticket; consuming the first-clear slot does not give recovery
authority over that registration. An unresolved combined removal can strand
the scope. No post-insertion renewal is in this
grant; fund it independently before dispatch or refuse it.
Include the cold-recovery representation and standing per-scope reserve
described below in this same format. Before any ticket can strand the
scope, permanently withhold from ordinary grants one additional pending
operation, a full registry-body envelope for the second clear, its distinct
operation ID and encoding room for both confirmed clear histories. Check
the reserve against each installation and any subsequent registry version
eligible for the two-clear protocol; do not assume a writer's own cleanup
promise funds the recovery request. The migration rules below remain
necessary for any future migration; this proposal implements none and
permits only fresh scopes.
Concurrent root changes must preserve outstanding promises. Crash or lost
acknowledgement never frees them merely because the sender is gone.
Large NEW, terminal and registry bodies can coexist; available root and
pending capacity may admit very few writers. Format 2 needs target readers
bounded by the catalog record ceiling and a separate root reader; do not
widen v1's 1 MiB target or root readers. Independently bound resident
memory (including clones and concurrent readers), I/O, latency and CAS
contention for whole-root reads and replacements. Before enabling this
format, demonstrate exclusive scope attachment, a bounded condition
producer, joint admission and restart at both enrollment and target CAS.
The 4 MiB-per-object local Blob fixture cannot demonstrate these at the
catalog ceiling. Its quoted hexadecimal version counter does provide an
18-byte ETag ceiling and refuses before wrap, but only within one volatile
namespace. It reserves no versions for terminal or cleanup writes.
A fresh process or namespace is not its durable successor;
this is not an Azure condition bound. Funding grants no ownership,
publication, handoff or recovery authority.

Across the tagged local namespace's
clients, at most eight `Put` calls stage bodies at once, each allocating at
most 4 MiB plus one EOF-probe byte. A full staging budget refuses a new put
before its body is read. On commit the buffer becomes the object's backing;
the 32 MiB stored-payload ceiling excludes its extra probe byte. Neither
ceiling bounds readers retaining old versions, process memory or Azure block staging.

**Existing v1 provider attachment.**

The private attachment uses a dedicated scoped Blob client for target reads,
leases and writes. It allows leases on the lane, lifetime gate and pointer
only, and refuses deletes. Its first reservation insertion requires matching
local acquisition receipts for both gate and lane, this attachment's canonical
incarnation, the enrolled publication identity's deadline, the current admitting
status and the exact unreserved lifetime registry. The only accepted changes
are advancing its revision and adding the reservation. Neither a new
installation nor a renewal can consume the last `uint64` registry revision:
the holder still needs one increment to clear. This admission rule does
not reinterpret a historical installation as corrupt. One root CAS charges
the registry's retained delta and the entire body's pending envelope and records
both bodies and the original ETag and gate lease. Only its acknowledged winner
may send once under those conditions. A receipt is not proof of a live lease;
the Blob adapter enforces the gate condition on the physical replacement.
Receipts are rechecked before the enrolling root CAS, never after it. When
this attachment cannot show them, for example while another of its
acquisitions of the same gate or lane is in flight, the dispatcher refuses a
well-formed reservation insertion or clear, or cursor insertion, renewal or
release, with a retryable `TemporaryUnavailable` before enrolling or writing
it; a malformed request stays a permanent refusal.
Recovery cannot reissue a ticket or use either persisted lease. `Store.Reserve`
has returned its ticket using this attachment, fixture-backed Blob, clock and
trust, including a lost response confirmed by exact readback. A dropped registry
write yields no ticket. No production attachment or general registry writer exists.

The same holder can release this initial ticket while the attempt is still
admitting. It verifies the exact installed registry and the gate and lane
receipts, then records the admission-failed status. After confirming that
terminal replacement, it enrolls a distinct, lease- and ETag-conditioned
registry clear. Only the reservation is removed and the revision advanced;
the exact replacement is reconstructible from the stored registry and bound
by its size and digest. The pool reserves provider encoding space for the
terminal record and clear before granting the work. Installation retains one
pending-operation and full-body envelope until exact clear readback; the
attempt's separate funding is retired by terminal status readback. A dropped
clear keeps the old registry charge and cannot be replayed, even after restart.
`Store.ReleaseReservation` has exercised this schedule on the fixture backend.
This clearance is not a cross-incarnation handoff. The pool's byte balance
can report zero pending, reserved and held bytes after the terminal status
was observed, while the installed registry delta remains retained and
the validated pool root still withholds a pending operation and its full-body
envelope. `loadRoom` returns these remaining operation and byte counts together
with the retained-byte balance and version from that same read.
Neither that balance nor a successful recovery entitles another holder to
remove the reservation.

<a id="proposed-first-writer-handoff-gate"></a>
**Proposed first-writer handoff gate (not implemented).** Limit the first
case to a first `DrainMember` whose reservation was actually installed, whose
holder recorded `ADMISSION_FAILED`, and whose latest installation or renewal
and terminal status were observed. Its registry still contains the reservation
but no writer registration. A holder that disappeared before recording the
failure is out of scope; an unconfirmed installation stays funded, not
reclassified as an unused ticket. Treat clearing the old reservation
and installing a new one as separate conditional writes. A crash between
them may leave an empty registry; the successor has no ticket until its own
installation is confirmed. This is not a way to resolve an executing or
possibly published transaction.

1. The successor must pass its own admission, acquire a fresh publication
   lane and enter the paired lifetime-gate/current-pointer section. Under
   exclusive scope binding, check the exact old identity, terminal status,
   latest observed ticket installation or renewal, and actual registry
   bytes and strong ETag. Even exact installed bytes at a version the ticket's
   installation or any renewal replaced do not establish the latest ticket.
   Apart from the old clear considered below, refuse an outstanding registry replacement or an
   unobserved immutable manifest, intent or other create: until its own target
   was verified it might still land. Preserve every unrelated registry field. A local
   receipt, the previous incarnation's disappearance, or a deadline passing
   does not establish any of these facts. Exclusive binding means all counted
   mutations pass through the same funding domain for the exact account,
   container and prefix, with no overlapping grants, outside writes, deletion
   or re-creation of registry or provider records. That is a deployment
   prerequisite, not evidence supplied by acquiring a lease.
2. With no clear yet enrolled, enroll a single removal against that ETag
   and the successor's own lifetime-gate lease **on the registry itself**. Only the acknowledged
   provider-root CAS winner may issue the target request. Use the clear
   encoding room, pending operation and registry-body envelope already
   reserved at installation. Do not copy the
   old holder's lease or use the lease on a different blob as a fence.
3. If a clear was already enrolled, distinguish an exact cleared successor
   at a changed ETag from the still-installed predecessor. The former can
   be observed by normal refresh without a send. For the latter, refresh
   fails and a normal successor cannot proceed. Only the separately
   admitted cold-recovery candidate below could replace it. The still-installed
   predecessor alone cannot retire the old send:
   it might still arrive. A replacement must remain safe even if that old
   request wins: preserve its historical enrollment, and separately fund
   and enroll the new operation before sending. Fence both at the **target**
   so at most one can apply. Do not rely on an expired lease ID remaining invalid: a
   fresh client can propose the old ID again. A successful conditional
   replacement changes the predecessor ETag even for the same bytes. An
   identical deterministic clear from either holder can establish the desired
   state, not which request applied. The existing schema has room for only
   one enrolled clear: do not overwrite that evidence or spend its pending
   envelope again. Refuse other bytes, unproved versions or exhausted
   evidence capacity; never replay the old request. No part of this argument
   fences an immutable create to another name.
4. Retire only the old reservation's charges after verified clearance.
   Today's combined replacement in `Store.Reserve` is not this two-write
   protocol: the limited dispatcher refuses installation over an occupied
   registry. Installation for a different transaction must use its own admitted identity, first
   attempt, funding and current registry predecessor. Before enabling this
   sequence, check revision room as well as bytes and operation counts.
   In this no-registration case, starting at the installed registry, three
   further revisions are necessary: old clear, successor installation and
   the successor's own clear. Two competing clears of the same version
   can consume only one target revision, but still need separate funding.
   The original holder may clear with only one revision left; the resulting
   empty registry is valid, not corrupt, but it cannot install a successor.
   Exercise competing successors, a delayed old target request, and
   loss on either side of both provider and target acknowledgements; check
   progress and retained charges after restart as well as which requests
   were actually sent. A fixture passing these cases is not deployment
   identity or publication authority.

The test-only `TestEnrollHandoffClearRecovery` shows why enrollment alone
cannot implement this gate. A provider CAS can consume the sole clear slot
without changing the target. If its caller then disappears, even a new
recovery domain retains the charge and refuses readiness. An attachment's
local lease receipts and a recorded successor identity do not establish an
admitted, unexpired Store call in the paired section. The enrollment probe
is excluded from the service build; it is not a clearance or takeover path.

**Cold recovery is a separate admission problem.** An unconfirmed clear
prevents a cold domain from becoming ready. An already-ready attachment
can still request leases, but Store calls that refresh the pool fail while
the clear remains unresolved. Neither readiness nor access to the raw target
client admits a recovery operator. Before adding a recovery entry point,
specify a separately authenticated recovery principal, its exclusive scope,
target ticket and first clear, its finite deadline, and how it obtains a
fresh lane and paired gate/pointer section without opening normal admission.
There is no such provider today. In particular, a signed generation
`AuthorizationBody` with the `recovery` origin in `control/recovery/<id>.pb`
names an issuer, validity interval, scope, member set and generation, not this
ticket, first clear, target registry version or recovery caller. Even a
valid generation signature does not admit a registry clear. Recovery must
not mint a publication ticket.

The deployment must define what the recovery deadline limits. An admission
deadline can refuse a *new send* based on a fresh authority check and a
conservative time bound. Revocation can race the interval between that
check and dispatch. It is not a deadline on *application*: a request already
dispatched before expiry can reach storage afterward. Neither the registry
ETag nor its lease carries the operator's identity or grant expiry. A
request whose lease ID is no longer active at evaluation fails its lease
condition; that condition is independent of the grant. The first clear
was not issued under the recovery grant at all.
Canceling that caller or revoking its credential is not proof that storage
rejected the request. If policy requires that no removal take effect after
revocation or expiry, this candidate does not implement that policy; a
target-enforced condition would be needed. In either case an unresolved
enrollment stays charged until settlement. Do not recover room from the
authorization clock.

A candidate for testing, **not an implemented recovery path**, is one
additional, separately funded clear for that same installed registry. Keep
the first enrollment intact. Bracket the observations with identical strong
provider-root versions; inspect the full inventory for any other unresolved
registry replacement or immutable create. A failed recovery pass does not
perform that inspection. Condition enrollment on the root version closing
the bracket. Within the recovery caller's own lane and paired section,
after successful fresh-ID acquisition on the
registry, require the latest observed installation or renewal bytes (for a
writer ticket, the subsequent verified writer-only removal bytes) at the
first clear's `If-Match`. The second request must carry that same ETag and
its own new gate ID. Never propose or renew a persisted lease ID. A successful acquisition
excludes the prior lease only at that instant; no reply proves that the
prior ID can never become active again. Both conditional requests must name
the same predecessor ETag and identical removal bytes, so once either
applies both are fenced by the version change. This requires strong,
non-reused versions and no rollback or re-creation.

The current one-clear format cannot represent this procedure. A new
version that older loaders refuse must provide encoding room, distinct
operation IDs and a standing per-scope reserve of one extra operation and
one full registry-body envelope, unavailable for ordinary grants. The
whole encoded provider root must also fit both confirmed histories,
including growth of enclosing message length prefixes; a free operation and
byte envelope do not imply this encoding room. Fund the operation, byte
envelope and encoding room
before the first enrollment can strand the scope: a full existing pool
cannot migrate by borrowing an outstanding grant. The provisioned byte
reserve must cover the installed body, not an earlier, smaller registry.
Refuse a new ticket whose body exceeds it before installation; enlarging
the reserve requires actual available capacity.

Changing the provider root's version does not withdraw permission already
spent on a physical send. A delayed old-format **root CAS** against the
earlier ETag cannot enroll after that change. A clear already dispatched
against the **registry** can still apply under its own original ETag and
lease after an old cold reader has refused the new format. Even a first
target dispatch can follow the change if the sender's last provider GET
was evaluated earlier and its old answer arrives later. A migration
must also account for an outstanding **cell grant**, not just enrollments
already visible at the cut. Its cell has its own ETag. A delayed cell CAS
can apply after the marker even though its old sender then refuses the
new root before dispatch. An immutable create that passed that check
earlier can still land. Carry forward those grants, envelopes and
histories under compatible rules or establish quiescence. An empty cell
at the cut and an old reader's refusal establish neither. Quiescence
here requires that no old-format caller can still issue a provider or
target mutation, including a cell observation CAS or a send based on an
earlier root read, and no mutation already issued can still apply.

In the existing single-clear format the loader checks the clear's original
condition and operation ID against its installation and renewal history before
using it for accounting. Even a recorded observation or exact current removal
cannot repair contradictory enrollment evidence. Conditions on other objects
are not registry versions.
The loader also checks that no renewal repeats a registry condition or an
operation ID of the installation, a renewal, or the attempt's allocation or
terminal write. Checking the separately loaded cell also excludes its two
initialization IDs. These checks do not replace the pool-wide send-ID scans.
A stored renewal or clear cannot name the installed lane lease as its
registry gate: the live attachment refuses that combination before dispatch.
Distinct IDs do not prove that either lease is currently held.
Before settling work from its starting root, cold recovery reads one settled
cell per attempt manifest. Only a read identity can back a ticketless attempt
manifest, and a ticketed one requires a publication-mode DrainMember. An
intent must name that identity's digest, request and mode and stay within
its admitted deadline. This does not authorize the recovering process.
The provider wire reader checks the representable range of both uint32
format markers and the pending-operation limit before protobuf conversion.
Observation flags encode only zero or one. A larger wire value is corrupt
metadata, not a way to select an older format or retire an enrollment.

Count both clear enrollments until verified settlement. An ambiguous enrollment issues
no target request; a short remaining lease budget can be refused, but no
local timing estimate ensures that the CAS and send will finish in time.
Only the acknowledged winner may send once; losing the winner before that
send is possible even if enrollment and send share one Go call. Exact
cleared bytes at a changed version can confirm the removal, not which
sender made it. On that observation retire both pending operations and
envelopes, restoring the extra capacity to the standing reserve, not to
ordinary room. Credit the retained delta once and preserve both histories
without attributing the write. Other bytes or an unproved version authorize
no credit. With both enrollments spent and the installed bytes still at the
original version, a cold domain stays unready. A late application can still
be observed; otherwise operations requiring refresh can be blocked
indefinitely. No operator remedy exists yet. Even two applied enrollments
with lost replies can suffice. An unchanged root does not fence a delayed
enrollment CAS. At a different non-reused version, retained history can
show the CAS did not enroll; that observation is not permission to resend.
Any fresh attempt requires new admission, funding, a new ID and a fresh
bracket. Do not use this protocol
for an immutable create: changing the registry version cannot fence a
request addressed to another object.

For a standalone cursor, the dispatcher can enroll the immutable, digest-named
root manifest containing only snapshot references in this scope. An enrollment
reserves the full body against retained and pending limits and shares the
permanent entry-count limit with transaction allocations. A second attachment
cannot resend the same manifest. Recovery moves its charge from pending to
retained only after exact readback. A manifest alone does not establish that
the snapshots are reachable or protect a cursor.

The standalone cursor path also accepts a leased registry replacement that
adds exactly one live reader of the calling incarnation, pointing at its
observed manifest and one complete snapshot reference in that manifest. A
root CAS enrolls the original ETag, gate lease and both registry bodies before
the conditional write. It charges the retained delta and reserves one pending
slot and a 32 KiB encoded release envelope. A new cursor insertion or renewal
must also leave one registry revision per remaining registration, including
those owned by other incarnations, one for any existing reservation, and one
for each sealed sweep not yet complete.
New ticket installations and renewals apply the same rule to the entire
proposed registry, including a registration present before this provider
attached. Reserving a revision does not authorize removal of that row.
Each individual release increments the revision and removes one registration;
the rule does not reinterpret earlier enrollments. Registry growth while a cursor
is outstanding is bounded to leave room for its removal. Release removes
only this registration: even if another cursor has arrived, reinserting the
original reader into the proposed successor must reconstruct the exact hashed
predecessor. A backed replacement first confirms preceding pending registry
mutations against that same predecessor, so it cannot overwrite their only
readback evidence. A dropped release remains charged. The limited dispatcher
does not overlap enrolled cursors with an outstanding publication ticket:
ticket completion still requires the exact installed registry. It refuses the
second installation rather than letting a cursor invalidate that evidence.
While a ticket is installed, `RenewReservation` can enroll up to 16
size-preserving registry renewals, each with its original ETag and gate lease.
Only the expiry may advance, and never past that ticket's hard deadline.
The caller renews its lane lease separately; a registry readback grants none.
Terminal admission failure and clearance check the latest enrolled version,
not the initial installation. An unapplied renewal therefore permits neither
a replay nor clearance of an older version.

The Store keeps the ticket's issued ID, holder, transaction, attempt,
generation, hard deadline and exact identity reference in its local lane hold.
A caller cannot change the reserved generation or identity by editing a copy.
`ExpiresAt` is a local observation, not an identifier or a write permit.
Reserve and renewal check that expiry again after closing the catalog section,
before reporting success. If closing outlasts a newly installed reservation,
Reserve returns no ticket and releases the lane; the admitting attempt and
registry record still need handoff. This refusal does not establish that
Reserve had no durable effect.

A confirmed new reservation can also reclaim a superseded local hold after
the previous holder's registry clear applied without confirmation. It drops
only unclaimed holds recorded before its first lane acquisition; it neither
releases a newer holder's lease nor retries the old clear.

The same pending slot backs cursor renewal. New insertions also reserve 64
logical retained bytes for changes in timestamp, revision and framing widths.
Enrolling positive growth moves it from reserved to pending; only verified
readback moves it to retained or credits shrinkage to this cursor's reserve.
Only confirmed removal frees the remaining reserve. Earlier enrollments
without this grant accept size-preserving renewals only. Up to 16
durable renewal records retain independent request IDs, original conditions
and full successor bytes under the shared provider record ceiling. Replacing
the updated reader with its last enrolled value and decrementing the revision
must reconstruct the predecessor's digest and length. Only its expiry may
advance, never past the original absolute deadline. `ControlWrite.RenewReader`
identifies the reader even when two live cursors have the same capped expiry
and only the revision changes. The selector grants no authority. A pending
renewal cannot be replaced or released without exact
successor readback. These are fixture contracts for `Store.Pin`, `Store.Release`
and `ReadRoot.Borrow`. A memory-cache integration reads verified bytes once
and requires fresh renewal even on a hit; a dropped renewal returns no cached
handle. These tests do not demonstrate deletion, live Azure or production authority.

For the first `DrainMember` attempt, the private dispatcher can store a
manifest and intent naming only the attempt directory and no table work.
Both enrollments check the admitting status, exact installed reservation
and holder's gate and lane receipts. The intent also binds the ticket and
current head. These immutable files do not authorize registration, writer
execution, a cluster membership change or publication.

For a first durable read on the current head, the private dispatcher accepts
a manifest with exactly the attempt's own output directory, followed by one
create-only intent at the canonical transaction/attempt location. It checks
the admitted read identity and status, exact confirmed manifest, current
pointer bytes and ETag, snapshot, incarnation and deadline. Each immutable
create has independent pending funding; readback cannot authorize replay.
The registry insertion must match the intent's registration ID, holder,
snapshot, deadline and prefixes. Neither an intent nor a registered reader
alone finishes admission. The dispatcher checks the current reader under
the holder's gate before enrolling `ADMITTING` to `NEW` with its exact
execution evidence. The existing status budget funds both admission and a
later `READ_FAILED` transition with the registered holder's stop evidence.
`Pin` returns only after the conditional status replacement succeeds or its
exact bytes are confirmed. `Renew` can then renew the durable registration;
`Release` with a cause records failure before removing the reader. A dropped
status replacement keeps the registration and funding without replay.
For successful completion the same admitted reader can separately enroll the
result's create-only upload declaration and its exact protobuf payload under
the first attempt. The status enrollment checks the confirmed payload against
its declaration, reader, pinned base and current registry revision. Only the
terminal `READ_COMPLETE` readback settles completion funding and permits
removal. Outcome lookup can return this receipt, not the stored rows: v1
retains no proof authorizing their replay. These are fixture-backed catalog
operations, not execution of a query or a production dispatcher.

#### Control-record encoding and transitions

All control records use versioned binary protobuf. Registry registrations also
carry `state` (`live`, `closing`, `closed`) and `root_manifest` location/digest.
`output_prefixes` is a required array, empty for registrations with no output
namespace; writer registrations exactly match the immutable intent's prefix set.
A transaction status contains `revision`,
`request_digest`, `active_attempt`, and append-only attempt summaries with
`phase`, `outcome`, `base_etag`, `proposal_digest`, and `fence_evidence`.
Fence evidence records the newly acquired pointer-lease incarnation, observed
pointer ETag/sequence/digest, and verified ancestry interval. Sweep references
contain `plan_location`, `plan_sha256`, and `state` (`sealed`, `complete`);
completion never removes their no-reuse meaning.

`validation.pb` records its format/validator version, transaction/attempt
IDs, base snapshot digest, effective read/write sets, constraint-graph digest,
and validated final table metadata, definition, and index-descriptor digests.
Its state is `valid` only after all required checks finish. It contains no
row values and no proposal/final-catalog hash. The coordinator verifies exact
coverage of the candidate, including unchanged FK dependencies; an externally
supplied receipt or a receipt from another attempt cannot authorize publication.

Policy/ownership/generation-only receipts prove the UUID-to-metadata,
constraint-definition, and index-descriptor mappings are unchanged from the
verified committed base; they need not rescan unchanged rows. Index-only
maintenance additionally proves complete coverage/equivalence for changed
indexes over the same row metadata and definitions. Initial catalog construction
validates its entire starting state. No publisher may use a control-only receipt
for data, schema, or constraint changes.

Under the lifetime gate, `live -> closing` stops renewal and new execution.
Reader `closing -> closed` follows shutdown or conservative expiry. A writer
remains a GC root while closing until fenced terminal outcome evidence is
durable. A closed registration and a terminal attempt cannot become live
again. A new authorized retry gets a distinct attempt namespace/registration.
Control revisions and incarnation IDs never roll back or wrap; exhaustion
fails closed. Ambiguous control writes are resolved by acquiring a fresh
lease on that same Blob and reading its revision/content, never by blind
retry with a new ETag.

#### Persisted format v1

`proto/storage/storage.proto`, package `iceflow.storage`, is the normative
record schema. Every Iceflow-owned data/control file is binary protobuf, not
protobuf JSON or a base64 envelope. External objects retain their native formats:
Iceberg metadata JSON, Avro, Parquet and the selected SSTable format. The rules
below additionally define state, presence, ordering, references, authorization
and semantic hashing. Compilation of a `.proto` alone does not enforce them.

Every root record has `format_version = 1`. Readers reject unsupported versions,
unknown fields at every message depth, unknown enum values, unset required
oneofs/messages, invalid scalar domains and illegal field/state combinations.
Known UNSPECIFIED enum values are invalid where a choice is required. Proto3
default values do not establish required presence: meaningful distinctions use
`optional`, message presence or `oneof`. Empty repeated fields have their normal
protobuf semantics; they do not acquire a fictitious explicit-empty wire marker.
This contract does not implement catalog I/O or establish the runtime proof gates.

Shared types:

| Type | Exact representation |
|---|---|
| `U64`, `I64` | Native protobuf 64-bit integers; never converted through `float64`. `U64+` additionally excludes zero. |
| `U32`, `FieldID` | Native protobuf integers; a field ID is in `1..2147483647`. |
| `UUID` | Lowercase hyphenated UUID text; the all-zero UUID is not an identity. No particular UUID generation algorithm is implied. |
| `SHA` | Exactly 64 lowercase hexadecimal characters representing SHA-256. |
| `Time` | A present, valid `google.protobuf.Timestamp`, UTC years 0001–9999, with canonical seconds/nanos ranges. |
| `Ref`, `SnapshotRef` | Typed references defined in storage.proto. SHA covers the exact referenced bytes, not a reserialization. Snapshot sequence is zero only for genesis. |
| `Scope` | Azure account/container and the exact configured Blob-name prefix. |
| `iceflow.Principal` | Nonempty provider, tenant and subject components; Entra tenant/object IDs use canonical UUID text. Interpretation comes from the configured provider, never an untrusted record. |
| `TableID` | A present `iceflow.TableIdentifier` and stable table UUID. |
| `iceflow.Owner` | Nonempty node/endpoint, canonical process incarnation/generation UUIDs, positive replica ID, and an unsigned epoch. |
| `Member` | Nonempty node/endpoint/Raft endpoint, canonical incarnation, positive replica ID/weight. These are exact bootstrap voters, not a persisted copy of live Raft state. |
| `Object` | Location, exact-byte SHA, native byte length and a specified `ObjectRole`. Binary values elsewhere use protobuf `bytes` directly. |

An `Identifier` is a nonempty, exact-case UTF-8 namespace/table segment with no
slash or Unicode control character. A `Location` is a canonical
`az://<container>/<escaped-blob-name>` URI within the active catalog scope.
Container syntax accepts ordinary Azure names and the reserved `$root`/`$web`
names; whether a deployment may use them is a separate account-policy check.
Encode UTF-8 bytes once, with uppercase percent escapes; leave unreserved bytes
and structural slashes unescaped, except that complete `.`/`..` segments are
percent-escaped. Do not normalize Unicode, resolve dot segments, clean paths,
decode twice, or accept query strings, fragments, credentials, other containers,
or names outside the configured prefix. Blob-name prefixes in registries/intents
are decoded names, not URIs, and retain their required final slash.
Internal empty segments in a configured prefix are preserved, not collapsed.
The configured prefix still has no leading/trailing slash; generated object
names do not acquire a leading/trailing empty segment. Decoded `.`/`..` segments
remain literal Blob-name segments, never filesystem traversal instructions.

`ObjectRole` is one of `data`, `iceberg_metadata`, `iceberg_manifest`,
`iceberg_manifest_list`, `index_manifest`, `index_run`, `result`, or
`catalog_snapshot`. The last role is never a physical-GC candidate. The fixed
control records themselves do not recursively inventory their own uploads.

`CatalogTable` reuses the public `TableIdentifier`, `Owner`, `Grant`, `Principal`
and `Constraint` messages. ACL permissions must be READ, WRITE or READ_WRITE;
UNSPECIFIED is invalid. Grant sets, constraint sets and index-descriptor sets
follow the ordering rules below. An Iceberg schema remains in its referenced
Iceberg metadata rather than being duplicated in the catalog.

A stored `iceflow.Constraint` requires a resolved UUID `id`, a nonempty
per-table unique name and exactly one definition arm. Referenced field IDs are
positive and key lists nonempty. Foreign-key actions must be specified
NO_ACTION, RESTRICT or CASCADE. UUID/field, deferral, key/FK and row-local CHECK
rules remain mandatory. These are resolved definitions, not creation requests;
the separate public creation-ID contract is not implicitly decided here.

A stored CHECK uses `iceflow.Expression`. Its column arm must select `field_id`
with no cross-table binding; persisted checks never depend on a column name.
Its call arm uses the specified `iceflow.Function` enum, ordered arguments and
`distinct=false`. CHECK permits comparisons, boolean operators, arithmetic,
COALESCE, null tests and distinctness tests, not aggregates or external/volatile
functions. NOT/null tests take one argument; comparisons/arithmetic/distinctness
tests take two; AND/OR and COALESCE take at least two. Type checking and the
gate-approved immutable function subset remain required.

A literal uses `iceflow.Scalar` with a present type and exactly one value arm.
SQL NULL is the selected `null` message, not a missing value. Scalar primitive
UNSPECIFIED is invalid. Decimal precision is 1–38, scale does not exceed
precision, and fixed width is positive. The integer arm is a native signed
integer validated against its logical type's width. Float arms hold their
exact IEEE-754 bit patterns; CHECK literals must be finite. Decimal remains an
exact canonical unscaled signed-integer string fitting its precision. Binary,
fixed and UUID values use raw bytes, with fixed width/UUID length checked.
Text preserves code points and case. No base64/hex/JSON conversion is used
for these protobuf scalar values.

Typed DATE values are signed 32-bit days from 1970-01-01. TIME values are
microseconds since midnight in `0..86399999999`. TIMESTAMP values are signed
64-bit microseconds from 1970-01-01 in the timezone-free calendar; TIMESTAMPTZ
values are signed 64-bit microseconds from that instant in UTC. They use the
native `Scalar.temporal` integer and also govern persisted result cells.
Control-record timestamps instead use `google.protobuf.Timestamp`.

##### Record registry

Names below are messages in `iceflow.storage`. The `.proto` fixes every field,
tag, type and variant; this document fixes the required semantic validation.

| Blob path | Message | Purpose |
|---|---|---|
| `catalog/current.pb` | `CurrentRecord` | One genesis or published pointer; the latter wraps `PointerBody` and final object/proposal hashes. |
| `catalog/snapshots/<id>.pb` | `SnapshotRecord` | One genesis or published snapshot; the latter wraps `SnapshotBody` and its proposal digest. |
| `transactions/<id>/identity.pb` | `IdentityRecord` | Immutable scope/principal/key/request/deadline binding. |
| `transactions/<id>/status.pb` | `StatusRecord` | Revision, optional active attempt and append-only attempt summaries. |
| `transactions/<id>/attempts/<n>/intent.pb` | `IntentRecord` | Immutable base, registration, effective sets, graph/definition bindings and protected namespaces. |
| `transactions/<id>/attempts/<n>/uploads/<location-sha256>.pb` | `UploadIntentRecord` | One intended object; filename is `H(UTF8(object.location))`. |
| `transactions/<id>/attempts/<n>/objects.pb` | `InventoryRecord` | Complete created table data/metadata/index inventory. |
| `transactions/<id>/attempts/<n>/validation.pb` | `ValidationRecord` | Validated state/dependency bindings; never commit evidence. |
| `transactions/<id>/attempts/<n>/proposal.pb` | `ProposalRecord` | Typed preimage, immutable input references, digests and exact pointer bytes. |
| `transactions/<id>/attempts/<n>/result.pb` | `ResultPayload` | Bounded typed result batches with attempt identity. |
| `control/lifetimes.pb` | `LifetimesRecord` | Registrations, optional lane reservation and permanent sweep references. |
| `control/roots/<sha256>.pb` | `RootsRecord` | Protected snapshots, individual objects and output-prefix sets. |
| `control/genesis/<id>.pb` or `control/recovery/<id>.pb` | `AuthorizationRecord` | Versioned `AuthorizationBody` and optional policy-required signature. |
| `control/generations/<generation>/<sha256>.pb` | `GenerationRecord` | Authorized voters and proposed assignments, with genesis/recovery origin. |
| `control/genesis/receipts/<sha256>.pb` | `GenesisValidationRecord` | Empty-state validation bound to a generation, without a future snapshot hash. |
| `maintenance/candidates/<sha256>.pb` | `CandidatesRecord` | Immutable candidate objects with ETags and reasons. |
| `maintenance/sweeps/<id>.pb` | `SweepRecord` | Frozen roots/registry revision and candidate-manifest binding. |
| `tables/.../indexes/<constraint-id>/<manifest-id>.pb` | `IndexManifestRecord` | Complete metadata/definition/key-codec binding and ordered index runs. |

`control/publication` and `maintenance/gc-lease` have exactly zero content bytes.
They are conditionally created lease anchors with an empty protobuf payload,
not versioned record envelopes. Existing
anchors are never truncated or overwritten during startup.
`request_kind` follows the previously defined fully qualified RPC/internal K
syntax. Initial status may contain an empty `attempts` array with no active
attempt. A generation requires at least one authorized voter; ETags, decoded
pointer bytes and verified ancestry are nonempty.

Nested message invariants:

- `TableState` binds a table UUID to metadata, constraint-set and index-descriptor
  digests. `ValidatedTable` requires at least one before/after image. An absent
  before/after denotes a create/drop, not an empty table.
- `Registration.attempt` groups transaction, attempt and optional intent.
  Writers and durable reads require the intent; ordinary cursor readers have
  no attempt message. Result lookup requires an attempt with no intent.
  Transaction/attempt pairs cannot be partial.
  Registrations with an intent protect at least their attempt-control prefix;
  those without an intent have an empty output-prefix array. A read-only intent
  has an explicitly empty effective-write set, no reservation, and exactly its
  one attempt-control prefix.
- `Reservation` binds the ticket, holder and lane-lease incarnation to an
  active transaction attempt with immutable hard expiry.
- `SweepReference` names a sealed or complete plan; completion never removes it.
- `Candidate.object` has a nonempty ETag and specified unreferenced/result-expired
  reason. Catalog/control/evidence objects are forbidden, and result-expired
  candidates must have result role.
  The worker verifies that each candidate path has the declared eligible role.
- `KeySchema` has ordered field IDs, `iceflow.DataType` values and requiredness,
  binary collation, a reject/omit null policy and `semantics_version=1`.
  Order is significant, fields are distinct/nonempty,
  and types are the non-floating scalar types allowed by the index gate.
- `IndexRun` has a positive distinct-entry count and raw-byte minimum/maximum keys.
  Both encoded keys are nonempty, even for an empty string key. A singleton's
  bounds are equal; a run with multiple keys has strictly increasing bounds.
  This consistency check does not verify the keys inside an SSTable.
  Runs retain oldest-to-newest
  precedence. Empty complete indexes may have no runs. Key bounds and entry
  counts are untrusted until the complete run is verified and decoded.

##### Attempt status and evidence

Each `AttemptStatus` has its positive attempt ID, phase/outcome enums,
`may_publish` and timestamp. Conditional messages group the bindings:
`execution` holds the intent, registration ID and base ETag; `capability` holds
the proposal reference/digest and publication lease ID; `result` holds its
reference and expiry. The remaining messages are `reason`, `commit_ack`,
`fence_evidence`, `read_completion` and `read_stop`. Their presence must match
exactly the state table below; they are not optional diagnostic bags.

`reason` is the shared `iceflow.ErrorDetail`, with category, kind, permanence
and optional constraint/redirect details. Its kind maps to the service error
type, including Canceled, Internal and Unauthenticated; Unknown is invalid.
No cause, stack, token, row, or arbitrary error message is persisted here.
A redirect has the same table/owner shape as the public typed redirect.
Do not invent a category/type pairing matrix different from `service/errors`;
recognized classification pairs retain their meaning across this boundary.

Persisted phase `admitting` precedes the execution state machine's `new`.
Allocate an attempt by appending an `admitting`/`pending` entry and setting
`active_attempt` in one gated status CAS. Attempt numbers start at one and
increase without reuse; exhaustion fails. A duplicate key attaches to that
entry, including while admission is incomplete. Admission may write immutable
intent/root records, but execution cannot start until the intent, registration,
and transition to `new` are confirmed and mutually consistent.

| Mode/phase | Legal outcome and requirements |
|---|---|
| Either mode, `admitting` | `pending`, `may_publish=false`; no execution/registration/proposal/result evidence is claimed by the status entry. |
| Either mode, `new` or `executing` | `pending`; intent, registration ID and base ETag are required; `may_publish=false`. |
| Publication, `prepared` or `committing` | `pending`; the admitted fields, proposal reference/digest and publication lease ID are required; `may_publish=true`. Install this durable index before any use of that publication capability. |
| Publication, `stopping` or `resolving` | `pending` or `indeterminate`; admitted fields remain; a possibly published attempt retains its complete proposal/capability fields and `may_publish=true`. |
| Publication, `terminal` | `committed`, `definitively_uncommitted`, or `conflicted`; admitted fields remain. Committed requires its proposal/result/expiry and exactly one matching commit-ack or fenced-ancestry proof. Both negative outcomes require complete fence evidence; definitively uncommitted also requires a typed reason. |
| Read-only, `stopping` or `resolving` | `pending`, admitted fields, `may_publish=false`; no publication proposal/capability. |
| Read-only, `terminal` | `read_complete` with result, expiry and read-completion evidence, or `read_failed` with typed reason and read-stop evidence. Neither is a catalog-publication outcome. |
| Either mode, `terminal` before completed admission | `admission_failed`, typed reason, `may_publish=false`, no admitted/proposal/result fields. A terminal gated status prevents a stale admission from later activating. This is not a negative publication verdict. |

`active_attempt` identifies the sole nonterminal entry and is absent when none
exists. Existing attempt entries cannot be removed/reordered, and terminal
outcomes cannot change. Every terminal entry has `may_publish=false`, after its
required proof is durable; any proposal/capability fields already recorded are
retained permanently. The flag alone is never evidence of noncommit. A successful
committed/read-complete entry, or a conflicted entry, has no failure `reason`.
In nonterminal stopping/resolving publication entries, `may_publish` is true
exactly when the complete recorded proposal/capability fields are present;
`indeterminate` requires those fields. A new attempt is allowed only under the existing
same-key/deadline rules after all prior execution/I/O has stopped, its
registration is closed, and any possible publication is terminally resolved.
A committed or completed-read identity can never execute again.

- `CommitAck` is `{publication_lease_id: UUID, pointer_etag: string,
  pointer_sha256: SHA, snapshot: SnapshotRef, sent_at: Time,
  received_at: Time, server_time: Time}`. It attests a successful exact-byte
  pointer PUT, not an arbitrary HTTP response; all bindings match the proposal.
- `FenceEvidence` retains the lease ID, pointer ETag, exact raw `pointer_bytes`,
  their SHA, ordered ancestry and observation time. Decode those bytes as
  `CurrentRecord` only after verifying their exact-byte hash; never reconstruct
  the observation by re-encoding a decoded pointer. The fresh, single-dispatch lease fences the old
  capability. Ancestry is ordered current-to-base, with verified links through
  the intent's base. Committed requires a matching candidate on that chain;
  either negative outcome requires its absence. Changed base ETag implies
  conflict only with valid competing ancestry, never missing/corrupt history.
- `ReadCompletion` is `{registration_id: UUID, incarnation: UUID,
  root_snapshot: SnapshotRef, registry_revision: U64, completed_at: Time}`.
  The result was durable and that same registration live when completion was
  recorded under the gate. The result's identity/header must match the attempt.
- `ReadStop` is `{registration_id: UUID, incarnation: UUID,
  registry_revision: U64, stopped_at: Time}` and asserts joined/stopped I/O,
  not publication fencing.

Result descriptors and outcome evidence remain after payload expiry. An expired
payload never removes the identity or changes an outcome. `committed_at` in an
immutable snapshot is the publisher's logical candidate timestamp, not proof of
the physical CAS instant. Sequence defines commit order. Retention must use
conservative confirmed observation/completion times and active registrations;
that pre-CAS timestamp alone cannot authorize early expiry or deletion.

##### Persisted protobuf results

`proto/storage/storage.proto` defines `iceflow.storage.ResultPayload` with
`format_version` (tag 1), `transaction_id` (2), `attempt_id` (3),
`request_digest` (4), and ordered `iceflow.Batch results` (5).
Version is one, transaction/request digests are canonical hex strings, and
attempt is positive. Each batch uses the shared typed result schema, preserving
column order, duplicate labels, typed nulls, binary bytes and floating bit
patterns. Rows match their schema and scalar arms/types/ranges. Version one
cannot encode non-null collection/struct cells; do not advertise such result
support without a new compatible payload contract and its feature gate.

This payload has no final snapshot ID, proposal digest, outcome, or other
back-reference to the publication that will contain its digest. Read-only
completion obtains its snapshot from admission/evidence; mutation completion
obtains it from publication evidence. Empty results still have a valid envelope.
No bearer credential or transport context is included.

Hash the actual protobuf bytes with SHA-256. Protobuf deterministic serialization
is not a portable canonicalization guarantee: retain/read back the exact
encoded bytes for retries rather than re-encoding a value and assuming its hash.
Version-one readers reject unknown fields/versions and malformed typed payloads.
Changing shared message meaning requires an explicit persisted compatibility
decision; a generated RPC update cannot silently reinterpret stored results.

##### Hash projections and reference order

The following closed, version-one messages are the semantic hash projections.
Each kind may be paired only with its listed message, using `H_sem` below:

| Kind | Message |
|---|---|
| `transaction_identity` | `TransactionIdentityPreimage` |
| `request` | `RequestPreimage` |
| `catalog_proposal` | `ProposalPreimage` |
| `member_set` | `MemberSetPreimage` |
| `constraint_definition` | `ConstraintDefinitionPreimage` |
| `constraint_set` | `ConstraintSetPreimage` |
| `constraint_graph` | `ConstraintGraphPreimage` |
| `index_descriptors` | `IndexDescriptorsPreimage` |
| `table_state` | `TableStatePreimage` |
| `key_schema` | `KeySchemaPreimage` |

A constraint-definition projection includes its table/constraint UUIDs,
definition and deferral fields, but excludes its display name and index
references. A name-only change does not invalidate the definition digest.
Each intent `definition_digests` entry is the table's `constraint_set` digest
in the prospective final graph, even for an empty set. Graph entries bind that
same table UUID and set digest. The request digest separately binds ordered and
transient DDL; a receipt certifies all required intermediate checks, not merely
the final graph. Control-only receipts require identical before/after table-state
digests; index-only receipts may change only the verified index bindings.

Table/constraint collections in these projections sort by their UUID/constraint
ID bytes and reject duplicates; key field arrays retain their semantic order.
Catalog table arrays retain the existing namespace/name tuple order instead.
Objects/candidates sort by canonical location; roots by snapshot ID; grant
arrays by principal tuple; registrations by `(id, incarnation)`; sweep references
by plan location; assignments by table name tuple. All declared sets reject
duplicate logical keys, not merely byte-identical encoded elements.
Effective read/write sets, definition-digest sets and validated-table arrays sort
by stable table UUID, not by mutable display name. FK child mappings retain
their exact order and are not deduplicated by the encoder; the integrity/type
contract determines whether a mapping is supported.

`ProposalPreimage` contains `format_version`, the complete `SnapshotBody` and
`PointerBody`, result/validation references, and the publication lease ID.
These are explicit projection types, not recursive field removal. Compute its
semantic digest, place the body/digest in a published `SnapshotRecord`, serialize
that complete record and hash its actual bytes. Build a published `CurrentRecord`
with its body, that snapshot SHA and proposal digest; retain its exact encoded
bytes in `ProposalRecord.pointer_bytes`. Check decoded body equality to the
projections and verify original object hashes. Re-encoding a body is not proof
of the original stored bytes. Every repeated identity, base, result, validation,
generation and capability binding must agree. The full proposal record has its
own ordinary exact-byte object SHA.

Upload intents precede their target uploads. The final `objects.pb` inventory
contains all created table data/Iceberg/index objects, not future result/candidate
hashes or its own control records. Result and candidate uploads have separate
upload intents and are bound by the proposal. This avoids both an infinite
inventory-of-inventory chain and proposal/result hash cycles.
Before preparing, and on the prepared path before acquiring the publication
lease, the catalog checks all inventory names first, then reads the individual
upload intent at the hash of each listed location. The attempt and complete
descriptor must agree. These are sequential control reads, one per listed
object in each pass, bounded by the record codec and caller context, not a
constant number of reads. They do not confirm payloads or detect omitted files.
`Store.CheckUploadInventory` can run the same name and individual-intent
checks on proposed inventory bytes before they are stored. It reloads the
publication status and requires its attempt execution to identify the supplied
registration and intent reference before reading the intent, not `objects.pb`,
and returns the proposed record's exact reference without writing anything.
It does not check registration liveness or authorize persistence.

A root manifest is active protection only while referenced by a live/closing
registration or a current gate-protected operation. Retaining it as historical
evidence in a completed sweep does not pin its old data forever. Sweep plans
reference separately hashed, immutable candidate manifests. Only a confirmed
sealed registry reference authorizes deletion; a well-formed plan message alone does not.

##### Genesis and recovery records

Genesis is an explicitly authorized empty catalog, not a fabricated transaction.
The genesis authorization selects its `genesis` origin and has no predecessor. Its generation
record has the same origin, authorized voter-set digest and empty assignments.
The genesis receipt validates that generation and the empty logical catalog.
Both grant and table arrays are empty; deployment administrators may establish
grants later through ordinary control transactions.

Write in this order: authorization, generation, genesis validation, immutable
genesis snapshot, then conditionally create `catalog/current.pb` with
`If-None-Match: *`. Genesis sequence is implicitly zero; its distinct
snapshot/pointer types have no parent, transaction, attempt, request-digest or
proposal-digest fields. The receipt
cannot refer to the later snapshot hash. This first creation is the sole
exception to a current-pointer lease, since that Blob does not yet exist.
It cannot carry table data, arbitrary mutations, or a reset of an existing store.

Provision the two empty lease anchors and an empty revision-zero lifetime
registry with conditional creates. Do not overwrite existing control state.
Normal admission and destructive maintenance stay disabled until a valid
current pointer and its complete authorized genesis chain are established.

An ambiguous genesis create is resolved by fresh reads. An explicit resend may
use only the identical pointer bytes and the original conditional-create
condition. Never report a failed genesis merely because a read is absent while
its create may still arrive. Once a pointer exists, a late create cannot replace
it. Losing candidates remain harmless permanent control metadata. Recognizing
the winning authorized genesis does not authorize recreating lost Raft voters;
joining/recovery still follows the existing quorum/successor rules.

Recovery authorization/generation records require the predecessor generation
and its activation snapshot. Ordinary later commits in that generation do not
change that activation anchor. A recovery generation additionally references
the predecessor's immutable generation record. Neither authorization nor
generation record embeds the future activation snapshot hash; activation is
established by the committed catalog ancestry, avoiding a hash cycle.

Generation proposals and genesis receipts are content-addressed. Retrying a
recovery after an ordinary predecessor-generation commit may change the proposed
assignments without changing the authorized successor UUID; it writes a new
immutable generation proposal, not different bytes at an existing generation
name. Only the proposal referenced by the winning catalog publication is active.
Multiple prepared proposals do not authorize multiple quorums or a second
activation of the same generation.

Identity/intent deadlines cannot exceed the original requested/admitted
deadline. Registration/reservation expiry cannot exceed its immutable hard
deadline. Authorization requires `not_before < expires_at` and an issuance time
no later than expiry; its validity is checked again at CAS and activation using
the conservative time rules. A result expiry cannot precede its confirmed
completion/observation. These are semantic comparisons, not string-format checks.

`AuthorizationRecord.signature`, when present, is a detached compact JWS whose
payload is `ASCII("iceflow/authorization/1") || 0x00 || C(AuthorizationBody)`,
with `C` defined below and payload base64url-encoded per RFC 7515. The body
carries its own version and cannot include the signature. Only `alg`
and `kid` are permitted in the protected header; `none`, unprotected headers,
remote key URLs and algorithm/key mismatches are rejected. Trusted deployment
policy supplies the allowed algorithms/keys. The implemented verifier,
`service/catalog/signature`, fixes that policy at RFC 8037 EdDSA over Ed25519
keys: `alg` must be exactly `EdDSA`, `kid` must be the lowercase hexadecimal
SHA-256 of the canonical DER SubjectPublicKeyInfo of one configured trust-root
key, and that key must verify the exact signing input. It has no algorithm
setting, unsigned fallback, symmetric, system or remote key, and an empty
trust-root set refuses every signature. Its keys come only from the
[trust-root files](#deployment-files-and-startup-loading-implementation-draft),
which the deployment provisions. For both genesis and recovery,
a signature is mandatory unless that policy has proved the relevant Azure
permission boundary sufficient. Unconfigured or unproven policy fails closed;
the optional wire field is not unsigned-by-default authorization.
No field in the authorization
may relax that policy. Issuer strings and knowledge of a generation UUID are
not authority. The signature format is fixed here; actual key provisioning and
the controller's automated recovery policy remain separate deployment decisions.

##### Schema and fixture gate

Binary protobuf fixtures under `service/catalog/testdata/persisted/v1/` and a
binary `FixtureManifest` bind file names, fully qualified message types, locations,
scope and exact-byte hashes. A coherent genesis-to-publication graph exercises
the acyclic references; standalone examples are explicitly classified and do not
claim live history. The separate read examples bind their own identity, normalized
request, roots, intent, registration, result and alternative outcome records.
Versioned CPB1 vectors exercise semantic encoding separately
from ordinary object serialization, including a valid alternate wire ordering
whose raw hash differs while its semantic digest agrees.

The gate covers record families and representative state, presence, integer,
ordering, unknown-field, reference and digest failures. It does not implement
production validators/catalog I/O or replace runtime authority, cross-record
transition, clock, lease, interoperability or model-checking gates. Ordinary
tests never silently rewrite goldens. Run the gate with `make test-persisted`;
regeneration requires `make generate-persisted-fixtures`.

#### Canonical encoding and digest contract

Two hashes have different purposes. `H(bytes)` is SHA-256 rendered as exactly
64 lowercase hexadecimal characters. Object hashes always cover the exact
original bytes: two valid encodings of the same protobuf value can have different
object hashes. Do not re-encode to verify an object or to retry its conditional
write. Native vendor objects obey the same exact-byte rule.

Semantic hashes instead use the versioned canonical protobuf encoding CPB1:

```text
C(message) = CPB1(the validated, normalized typed projection)
H_sem(kind, message) = H(ASCII("iceflow/" + kind + "/1") || 0x00 || C(message))
```

The kind/message registry above is closed. Each root preimage has
`format_version=1`; its `.proto` field numbers/types and the following rules
are the encoding contract. `MarshalOptions{Deterministic:true}` is not that
contract and is not by itself evidence of cross-runtime stability.

CPB1 emits:

- Known populated fields in strictly increasing numeric field-number order,
  including selected oneof and explicitly present optional fields.
- Minimal unsigned varints for tags, lengths, unsigned values, booleans and
  enums. Booleans encode as zero/one. Signed `int32`/`int64` use protobuf's
  two's-complement varints, including sign extension for negative `int32`;
  `sint32`/`sint64` use their specified ZigZag conversion. Fixed-width values use
  protobuf's fixed little-endian representation.
- For a declared packed repeated field, one length-delimited packed segment
  containing all elements; an empty repeated field is omitted. Declared
  unpacked fields emit one occurrence per element. Element order is preserved,
  and default-valued repeated elements are not discarded.
- An implicit-presence scalar only when nondefault. An explicitly present
  optional/oneof scalar is emitted even when zero/false/empty. A present empty
  message emits its tag and zero length. A missing message is omitted.
- Exact valid UTF-8 for strings and exact bytes for byte fields, with minimal
  lengths. Embedded messages recursively use CPB1. There is no Unicode
  normalization, trimming, case folding, HTML escaping, base64 or JSON step.

Maps, groups, extensions, unknown fields and native float/double fields are not
part of CPB1. The format uses explicit repeated sets instead of maps and
fixed-width float-bit arms instead of floating protobuf fields. Known enum
values and all domain constraints are validated before encoding; required
UNSPECIFIED values are not silently defaulted. Unsupported descriptors/values
fail explicitly. A new interpretation requires a versioned contract change.

CPB1 is required for semantic projections, not as the sole permitted encoding
of ordinary stored records. The decoder still validates every record and
rejects unknown fields recursively rather than discarding them. In particular,
it must retain the original byte slice for object hashing/evidence even when
the parsed value could be serialized in another valid field order.

Normalization is semantic, not a blanket sort:

- Catalog table entries, declared request read/write sets and restore selections
  sort by `(namespace, name)`, comparing each component's UTF-8 bytes. Namespace
  grants sort by namespace then principal; ACLs and capability grants by
  `(provider, tenant_id, subject_id)`. Duplicate logical keys are rejected,
  not merged. Effective dependency sets instead sort by stable table UUID.
- Registrations sort by `(id, incarnation)`, inventories/candidates by canonical
  location, sweep references by plan location, roots by snapshot ID and membership
  by numeric replica ID. Output-prefix sets sort by exact decoded Blob-name
  bytes, retaining the final slash and internal empty segments.
- Constraint collections and definition-digest pairs sort by constraint ID;
  table-level digest collections and validated-table arrays by table UUID.
  Other declared sets use `C(element)` byte order. Duplicate logical keys are
  rejected even if the other fields differ.
- Operations, result projections, ordering terms, expression operands,
  composite key/FK mappings, index-run precedence and append-only attempt/history
  lists preserve order. Each repeated field has one defined interpretation.

`request_digest = H_sem("request", RequestPreimage)` binds exact method `K`
and CPB1 bytes of the validated normalized request. `K` is the fully qualified
gRPC path including its leading slash, or a versioned
`iceflow.internal.v1.<operation>` name. Include the requested absolute deadline,
ordered work, typed literals, grant changes and semantic options. Exclude the
idempotency key, bearer token, transport deadline and routing hints.
Server-selected bases, ownership, admitted deadline and resource caps are
execution state, not request-hash inputs. Preserve oneof/optional presence.
Never substitute a new server default on a duplicate call. The per-method
semantic/default acceptance matrix remains a separate API contract gate.

`transaction_id = H_sem("transaction_identity", TransactionIdentityPreimage)`
binds `Scope`, authenticated principal and the exact nonempty idempotency key.
Account/container names are their canonical lowercase Azure names; prefix has
no leading/trailing slash and preserves Unicode, case and internal empty
segments. Reject noncanonical configuration rather than cleaning it while
hashing. This digest is the transaction-directory name, not a UUID or an
unframed concatenation. Identity additionally records request digest and
admitted deadline, neither of which changes the identity derivation.

The proposal construction order is fixed:

1. Durably store result/validation bytes and obtain their exact-byte references.
   Allocate the publication lease ID. Neither object may contain this future
   proposal digest or the final catalog-snapshot hash.
2. Construct `ProposalPreimage` from version one, complete `SnapshotBody` and
   `PointerBody`, result/validation references and the lease ID. All parent,
   generation, identity and data/index bindings remain in these projections.
3. Compute `H_sem("catalog_proposal", preimage)`. Embed body/digest in the complete
   `SnapshotRecord`, serialize it once, and hash/store its actual bytes.
4. Embed pointer body, that snapshot SHA and proposal digest in the complete
   `CurrentRecord`. Serialize it once and retain its bytes verbatim in
   `ProposalRecord.pointer_bytes` for every attempted install/retry.

Reference checks compare parsed typed bodies to the preimage and verify hashes
over the corresponding original byte buffers. They never substitute re-encoded
bytes for observed/stored evidence. Retain preimage fields, descriptors,
validation receipt and outcome evidence after result expiry. Control-only
proposals still require a receipt proving their permitted unchanged state.

Reordering a declared set before normalization or reordering ordinary protobuf
wire fields preserves its semantic digest; reordering an ordered list or changing
meaningful presence does not. Raw object hashes can change with wire ordering.
Composed and decomposed Unicode strings remain distinct.

## Catalog Data Model

Logical table identifiers in version 1 contain one namespace segment and one
table name. Each segment must be valid UTF-8, non-empty, and must not contain
slashes or control characters. Supporting nested namespaces is a versioned
catalog-format change.

The serialized format uses an array of table entries rather than a map with
concatenated keys. This avoids delimiter ambiguity and provides a stable sort
order for canonical encoding. Each entry has a `table_uuid` matching its
Iceberg metadata; drop/recreation never inherits the old UUID or table grants.

### Current pointer

`catalog/current.pb` stores a small mutable `CurrentRecord`. The following is
illustrative textproto with abbreviated digests, not stored text or a valid
golden fixture:

```textproto
format_version: 1
published {
  body {
    snapshot_id: "0199a37e-94cb-7f74-b0f0-9cf892634c81"
    snapshot_location: "az://warehouse/iceflow/catalog/snapshots/0199a37e-94cb-7f74-b0f0-9cf892634c81.pb"
    sequence: 42
    transaction_id: "<derived-transaction-id>"
    attempt_id: 1
    request_digest: "d312..."
    generation_record {
      location: "az://warehouse/iceflow/control/generations/0199a370-6a14-7452-9b70-ae7f12f02817/<generation-sha256>.pb"
      sha256: "2faa..."
    }
  }
  snapshot_sha256: "f6f0..."
  proposal_digest: "a470..."
}
```

The response ETag from the same Blob GET is the catalog concurrency token. The
protobuf body is not trusted without the ETag and referenced-snapshot digest.
The record's `genesis` variant is separate and has implicit sequence zero.

### Immutable catalog snapshot

Each immutable object is a `SnapshotRecord`, not its nested body alone.
An illustrative published variant is:

```textproto
format_version: 1
published {
  body {
    snapshot_id: "0199a37e-94cb-7f74-b0f0-9cf892634c81"
    parent_snapshot_id: "0199a37d-b657-7396-9f24-7e13e7da24a2"
    parent_snapshot_location: "az://warehouse/iceflow/catalog/snapshots/0199a37d-b657-7396-9f24-7e13e7da24a2.pb"
    parent_snapshot_sha256: "38aa..."
    sequence: 42
    committed_at { seconds: 1791154800 }
    transaction_id: "<derived-transaction-id>"
    attempt_id: 1
    request_digest: "d312..."
    cluster_generation: "0199a370-6a14-7452-9b70-ae7f12f02817"
    generation_record {
      location: "az://warehouse/iceflow/control/generations/0199a370-6a14-7452-9b70-ae7f12f02817/<generation-sha256>.pb"
      sha256: "2faa..."
    }
    namespace_create_grants {
      namespace: "sales"
      principal {
        provider: "entra"
        tenant_id: "00000000-0000-0000-0000-000000000001"
        subject_id: "00000000-0000-0000-0000-000000000002"
      }
    }
    tables {
      table { namespace: "sales" name: "customers" }
      table_uuid: "d62c94a2-079e-4b1b-9c18-05c6695fb9b1"
      metadata_location: "az://warehouse/iceflow/tables/sales/customers/attempts/<transaction-id>/1/metadata/00008.metadata.json"
      metadata_sha256: "f253..."
      owner {
        node_id: "node-a"
        process_incarnation: "0199a371-0000-7000-8000-000000000001"
        replica_id: 101
        endpoint: "dns:///node-a.iceflow:443"
        generation: "0199a370-6a14-7452-9b70-ae7f12f02817"
        epoch: 11
      }
      acl {
        principal {
          provider: "entra"
          tenant_id: "00000000-0000-0000-0000-000000000001"
          subject_id: "00000000-0000-0000-0000-000000000002"
        }
        permission: TABLE_PERMISSION_READ_WRITE
      }
    }
  }
  proposal_digest: "a470..."
}
```

Table entries sort by namespace and name before encoding. Serialized immutable
bytes are retained for retries rather than assumed reproducible by re-encoding.
The repeated namespace/table grant, constraint and index fields may be empty;
their normal protobuf omission has exactly that empty meaning.
Grants have no wildcard or implicit inheritance semantics. Constraints bind
stable table UUIDs and Iceberg field IDs as defined under Integrity constraints.

Every table's `owner.generation` equals the record's `cluster_generation`:
creation assigns an owner in the current generation, and the recovery
transaction that changes the generation reassigns every owner in the same
record. A constraint ID appears at most once in a snapshot, across all of its
tables. Both are inline record invariants that encoding and decoding check
without quorum or Iceberg state. That a constraint ID is never reused across
history is the allocating transaction's obligation, which one record cannot show.

`service/catalog` encodes and decodes a snapshot record within fixed codec
resource ceilings: 64 MiB of record bytes; 100,000 message occurrences,
counting the record; a combined 64 MiB of expanded string, byte and repeated
numeric payload, charged at every occurrence and at Go element width; and 132
message levels, the record's four plus a constraint's 128. These are stable
properties of the version-one codec, not wire grammar or per-deployment limits,
and lower configured admission quotas still apply. Decoding rejects more than
64 MiB of bytes, verifies their exact SHA-256 and then, before unmarshaling
allocates, scans the encoding against the message and payload ceilings,
charging every field occurrence, even of a singular field that unmarshaling
replaces or merges; it checks the unmarshaled record against them again.
Because unmarshaling copies a list's earlier numbers into a new array for each
nonempty packed run, the scan charges each such run once for them as well. It
counts them per list using the version-one layout, in which only the one list in
each member of a constraint's definition oneof holds repeated numbers: a repeated
member occurrence merges and keeps its count, another member starts a new count
without refunding the replaced one's charge, and every constraint starts afresh.
A list of numbers anywhere else is rejected, so a layout change must revisit
the scan. The payload ceiling bounds payload, not every byte the allocator
reserves; appending unpacked numbers one at a time may reserve a constant
factor more.
Encoding charges the native snapshot, apart from its constraints, before
converting it; each constraint, already bounded by the model, is charged as it
is copied, so a rejection may follow one such copy. The converted record must
be at most 64 MiB of bytes before it is validated as a decoded record is and
then marshaled. Cancellation is checked throughout conversion, scanning and
validation, and around hashing, unmarshaling and marshaling. A
snapshot over a ceiling is InvalidArgument to encode, and a stored record over
one is CorruptMetadata. The codec checks that each location is canonical
`az://` text. Whether a location lies within scope and layout and names an
eligible Blob is the caller's check, and a stored reference that fails it is
CorruptMetadata too.

`parent_snapshot_location` forms an append-only commit chain. The chain is used
for audit history, ambiguous-commit resolution, retention, and idempotency.

An empty ACL denies table access except to a separately authorized cluster
administrator. Owner endpoint, ACL, and capability changes are catalog
transactions even when the Iceberg metadata location does not change.

The ownership generation changes only through an authorized recovery
transaction. An epoch increments whenever a table changes owner or incarnation
within or across generations. Writes require the current catalog entry and
linearizable Raft assignment to match node ID, process incarnation, replica ID,
generation, and epoch.

### In-memory representation

Go representations and persisted representations are separate contracts.
Generated value types below are internal implementation choices; explicit
validated conversions preserve the versioned protobuf schemas and CPB1 projections.

#### Snapshot and cache ownership

Generate `ImCatalogSnapshot` from the mutable construction type with
`base/values/immutable`. Catalog APIs return the generated immutable value.
Use `immutable.Map` and `immutable.Slice` for published collections, including
table state, grants, constraint definitions, and shared index/cache metadata.

`NewMap` and `NewSlice` wrap without copying, and their immutability is shallow.
Freeze only exclusively owned inputs; otherwise copy before wrapping. Nested
maps, slices, byte buffers, and pointer targets must also be frozen or copied
through their `Copier` implementations. Generation alone does not prove deep
ownership. A caller cannot mutate an admitted snapshot or a cached result
through either its original input or a value returned by an accessor.

Keep private mutation overlays, builders, and short-lived working sets mutable.
Never use `immutable/unsafe` to change a published value. Read-mostly
`sync.WProtect` state has a `Copy()` that shares no mutable references with the
previous value; readers receive immutable views rather than per-read copies.

#### Composite identities

The catalog lookup uses the generated `TableName` value containing namespace
and table name, with named accessors. Other compound lookups use small generated
tuple values for transaction/attempt identity, immutable object versions, and
constraint probes. Object/probe keys retain every identity component specified
under Auxiliary indexes and hot cache; encoded key bytes need a lossless
comparable representation, not delimiter concatenation.

Keep tuple types internal unless an exported signature requires them, as with
`TableName`. Real grouping maps retain their grouping and lifetime semantics.
Persisted table/grant arrays and digest projections do not serialize tuple map
keys or tuple `String()` output; their existing ordering and encoding remain
authoritative.

#### UUID identities

`model.TableID`, `SnapshotID`, `RegistrationID`, and `GenerationID` are
distinct defined types over the standard library's `uuid.UUID`, not strings or
aliases. The zero ID is the nil UUID and means no identity: optional values
such as a genesis snapshot's parent, a cursor pin's current-snapshot selector,
a created table's `TableChange.Before`, or an unconfigured owner generation
stay zero, and every required identity rejects zero. `ParseTableID` and its
siblings take the service context first and accept only the canonical text of a
non-nil UUID of any version; uppercase, braced, URN, unhyphenated, and nil text
is a permanent `InvalidArgument`, and a done context returns its own error.
`String` returns canonical text for a nonzero ID and the empty string for zero,
unlike `uuid.UUID.String`, so an absent ID still renders as an absent text
field. Absence is tested with `IsZero`; IDs order by their bytes, which is also
their canonical-text order.

The `UUID` persisted grammar is unchanged. Protobuf UUID fields remain strictly
validated strings, and stored text that is not a canonical non-nil UUID is
`CorruptMetadata`, never normalized. `TransactionID` remains lowercase SHA-256
hex text, because every digest, including all zeros, names a transaction, and
`Digest` remains `[32]byte`. Other identifiers keep their representations.

#### Closed variants and presence

Represent the four publication-result variants of `TransactionResult` with a
generated `base/values/generators/union` type rather than independently mutable
kind/payload fields. `pending` remains a separate execution status. Use the
same approach for small, genuinely closed, same-package variants in the
validated Go IR; keep behavioral interfaces such as `Provider`, `Store`, and `Engine`.
Existing generated protobuf oneofs remain the wire representation.

Guard union accessors with `Type()` and handle `NotSet`/unknown variants with a
typed error. A mismatched accessor returns a zero value, not an error. Update
all consumers when a variant is added; choose `-noAny` only for measured hot
paths with small value members. Generated unions have no JSON/proto encoder,
so boundary conversion is explicit and cannot silently serialize them as `{}`.

Other enum-like types start with `Unknown<Type> = 0` and use the base stringer
generator, with `-linecomment` when comments define their names. Do not run
stringer on union discriminators, which already have generated string methods.
Presence-sensitive scalar values follow the `isset` rules under Configuration;
wire omission, null rejection, and wide-integer encoding are checked before
conversion to the in-memory value.

#### Frozen protobuf boundary semantics

The `service/model` freeze functions validate and take deep ownership of their
inputs. A frozen value never exposes its backing protobuf; each `Wire()` call
returns an independent deep copy. A zero frozen value has a nil wire value,
not a fabricated valid message. Validate before cloning: reject cyclic input,
nil active variant payloads, unknown fields, unknown enum numbers, and invalid
UTF-8. A structural prewalk permits at most 128 message levels and 100,000
message occurrences, counting repeated expansion of shared subtrees. It also
bounds expanded string/byte payloads and repeated numeric, Boolean, and enum
element storage to a combined 64 MiB before cloning. Repeated fixed-size
elements are charged at their Go element width; shared buffers and lists count
at every occurrence rather than permitting copy amplification. These hard
parser bounds supplement, not replace, lower configured admission limits.

Schema IDs may be zero; field IDs are positive and unique across the entire
schema, including nested fields. Table declarations (CREATE and ADD included)
exclude the highest 200 signed int32 IDs reserved by Iceberg; standalone
result types are not table declarations. Persisted key schemas and the index
encoder require Iceberg user column IDs too, as do stored constraints, including
references in CHECK expressions. UPDATE and MERGE assignment targets must
also be user column IDs; the binder still checks existence and type.
PROMOTE requires a primitive target;
whether the existing field can be promoted to it is a binding check.
Sibling field names are nonempty and unique
by exact bytes, not case-folded. List/map element definitions are required and
map keys are required fields. Preserve field order, IDs, and documentation.
Decimal precision is 1 through 38 with scale no greater than precision;
fixed-width binary has a positive width. Backend/schema compatibility remains
an independent gate after structural validation.

Result schemas preserve ordered duplicate, case-distinct, and empty labels.
Every column and scalar has a valid logical type. Batch rows have exactly the
schema width and each scalar's type matches its column. Typed null is explicit.
Retain exact binary payloads, full-width integers, float bits, canonical
unscaled decimal text, and the temporal units fixed by the persisted contract.
V1 cannot represent a non-null compound scalar; a compound typed null remains
representable. An empty batch is not an absent schema.

Queries require at least one projection; a literal query may omit `from`.
Every selected relation/expression variant has its required operands. CROSS
joins have no predicate; other specified join kinds require one. Explicit
aliases are unique within their relation scope by exact bytes.
On the owned copy, unspecified ordering direction becomes ascending;
unspecified null ordering becomes last for ascending and first for descending.
Absent limit and an explicitly selected zero limit remain distinct.
Comparison, arithmetic, and distinctness calls have two arguments;
NOT/IS NULL/IS NOT NULL have one; AND/OR have at least two; COALESCE has at
least one. COUNT has zero or one argument, with zero meaning COUNT(*);
SUM/MIN/MAX/AVERAGE have one. DISTINCT applies only to aggregates and COUNT
DISTINCT requires an argument. Column binding, grouping/type compatibility,
authorization, and engine support remain compiler/admission responsibilities.

`FreezeConstraint` accepts stored definitions with a canonical non-nil UUID,
a nonempty name, and a specified definition. NOT NULL and CHECK cannot be
deferrable; initially deferred always implies deferrable. CHECK is row-local
and excludes aggregate calls; schema-dependent Boolean/type validation remains
an integrity/compiler gate. PK/UNIQUE field lists are nonempty, positive,
distinct and ordered. FK mappings retain their ordered positive IDs; a blanket
duplicate-mapping ban is not imposed independently of compatibility checks.
Stored FK parent identities and actions must be valid and specified.

`FreezeRequest` requires version 1, a nonempty idempotency key, a valid principal,
a valid absolute protobuf deadline, and nonempty ordered operations. Entra
tenant and subject identities are canonical non-nil UUIDs. Freezing checks the
deadline's representation, not the current clock; admission checks and caps
expiry. Declared read/write sets reject internal duplicates and sort by exact
namespace/name on the owned copy; the two sets may overlap. An empty write set
permits only query operations. Operation and result-projection order is never
normalized away.

Create/add inputs use `Constraint.id = ""`; caller-supplied IDs are rejected,
not ignored. Input FK actions default to NO ACTION on the owned copy.
For CREATE, the request supplies the entire new schema: each local field ID
in a constraint, including CHECK operands and FK child columns, must occur
in that schema. Struct fields, list elements and map children all have
declared IDs. Existence alone does not establish that a key type is
supported, that a CHECK produces a boolean, or that a referenced parent
is eligible. ADD still requires binding against the transaction's overlay.
Freezing and request hashing never allocate identities. Execution allocates
fresh constraint/table UUIDs; proposal retries and lookup reuse retained
evidence rather than re-executing DDL. A later attempt after a definitively
uncommitted attempt may allocate fresh identities.
Table-name references can resolve a table created earlier in the ordered
overlay. V1 has no request-local UUID-reference arm: FK parents and explicit
constraint references must bind eligible previously published UUIDs, not names
or invented client IDs for definitions created in the same request.

`ResultProjection.operation` is a zero-based operation index, which must be in
range. Its query observes the overlay immediately after that operation and its
cascades. Results preserve projection order and remain private until durable
completion. Model validation executes no query and grants no catalog authority.

#### Integer sets and numeric loops

Evaluate Roaring only for demonstrably large, naturally integer-keyed sets with
repeated set algebra. Table/principal UUIDs, small field-ID sets, ordered
operations, and SSTable key counts do not become bitmaps. A bitmap must not
erase row multiplicity or replace a count with membership. Any selected bitmap
dependency needs a benchmark, width/ownership checks, and explicit conversion
to the unchanged wire representation.

SIMD review is informational: profile and specify a target-hardware benchmark
before proposing a change. Do not introduce experimental SIMD requirements or
reassociate floating-point operations that must preserve exact constraint,
comparison, or digest semantics.

## Blob Store Abstraction

The Azure SDK is isolated behind a narrow interface so transaction behavior can
be tested deterministically.

```go
type ETag string
type LeaseID uuid.UUID // Go 1.27 standard library package uuid

type Object struct {
	Body   io.ReadCloser
	ETag   ETag
	Ref    model.ObjectRef
	Timing Time
}

type Time struct {
	Sent       time.Time
	Received   time.Time
	Server     time.Time
	Dispatched bool
}

type WriteResult struct {
	ETag   ETag
	Timing Time
}

type Reader interface {
	ReadContext(ctx context.Context, p []byte) (n int, err error)
}

type PutArgs struct {
	Location    string
	Body        Reader
	Size        int64
	SHA256      [32]byte
	IfMatch     ETag
	IfNoneMatch bool
	LeaseID     LeaseID
}

func (a PutArgs) validate() error

type LeaseArgs struct {
	Location string
	ID       LeaseID
	Duration time.Duration
}

func (a LeaseArgs) validate() error

type Store interface {
	Get(ctx context.Context, location string) (Object, error)
	Put(ctx context.Context, args PutArgs) (WriteResult, error)
	Delete(ctx context.Context, location string, ifMatch ETag) error
	List(ctx context.Context, prefix string, fn func(ObjectInfo) error) error
	AcquireLease(ctx context.Context, args LeaseArgs) (Time, error)
	RenewLease(ctx context.Context, location string, id LeaseID) (Time, error)
	ReleaseLease(ctx context.Context, location string, id LeaseID) error
}
```

The concrete Azure implementation translates service responses into typed
Iceflow errors. In particular:

- HTTP 404 becomes a typed not-found error.
- HTTP 409 and 412 preserve typed Azure precondition/lease failure details;
  they do not by themselves classify a transaction outcome.
- Authentication and invalid-request errors are permanent.
- Throttling, timeout, and service-unavailable errors indicate transient
  transport/storage failures, but pointer writes follow the exact-proposal
  retry and fenced resolution protocol, not generic mutation replay.

Lease acquisition IDs are caller-generated and globally unique per physical
HTTP acquisition request, not merely per logical SDK call. The adapter permits
at most one wire dispatch of `AcquireLease` with a given ID, across pointer,
lifetime, lane, and worker leases. Configure the Azure Go lease client's
`RetryOptions.MaxRetries` to `-1`; zero selects SDK defaults and does not disable
retries. Authentication policies, transports, proxies, and redirects must not
silently replay acquisition either. Prove this at the transport boundary with
the pinned SDK; an adapter that cannot enforce it is unsupported.

An uncertain acquisition retires that ID permanently and returns a typed
ambiguous-acquisition error. Neither retry, process recovery, nor a late response
may reacquire it or revive its caller's abandoned critical section. A subsequent
logical acquisition gets a fresh ID and repeats the complete admission protocol.
The abandoned request may grant a finite lease later, delaying progress, but no
dependent write may have been dispatched without its confirmed acquisition.
No speculative writes may be queued to become valid if an acquisition succeeds.

The adapter exposes trusted server-time/response timing for conservative expiry
bounds, and tracks whether requests may have reached Azure. It never hides a
potentially successful send behind a final precondition error. No code
identifies Azure failures by matching error text.

`service/blob.Azure` implements `Store` with the pinned `azblob` clients; no SDK
type crosses its API. `New` validates every argument, including an HTTPS
`AccountURL` without user information, path, query, or fragment, and builds the
selected credential (see [Azure credentials](#azure-credentials)) without
requesting a token or contacting Azure. `NewArgs` fields are all required;
optional replacements are trailing value-threaded options, applied in order
with the later option of a kind winning: `WithTransport` replaces the default
HTTP/1.1-only `http.RoundTripper` and `WithCredentials` the selected credential
with a `TokenSource`, called per request. Both are for deterministic tests
through the real SDK pipeline. A nil option or nil value is rejected, an omitted
option keeps the default, and the credential-mode and client-ID rules still
apply. Errors never echo the account URL or a token.

Locations are either names relative to the configured prefix, taken as decoded
names and never unescaped, or canonical `az://container/prefix/...` locations
within the configured scope. Returned `ObjectRef` locations are always the
canonical form persisted records use: every byte other than an unreserved
character or a structural slash is percent-encoded once with uppercase hex.
A non-canonical, foreign-container, or out-of-prefix `az://` location is
rejected, never normalized. Names that HTTP stacks or the service may rewrite
are rejected: a segment ending with a dot (including `.` and `..`), a
backslash, a control character, invalid UTF-8, or a leading or trailing slash.
An empty `List` prefix means the configured scope, including its boundary slash.
A blob name is at most 1,024 characters and 254 segments, so a configured
prefix is at most 1,022 characters and 253 segments, leaving room for its
boundary slash and a one-character child. `config.Load` and `blob.New` share the
pure account, container, and prefix validators in `service/internal/blobname`,
so a loaded configuration is never refused by the adapter for its form. A
listed name that a location could not address is `CorruptMetadata`.

The adapter treats the response Date, ETag and audit request ID as singleton
fields, including across differently cased header names. Repeated Dates yield
no clock evidence, and repeated ETags yield no version evidence. An absent
or ambiguous request ID cannot undo an otherwise acknowledged write. For
rejections, an absent Azure error-code header permits the SDK's decoded body
code; a repeated header does not. A bare HTTP 403 does not prove that the
named workload lacked permission to create a particular marker.

Every written blob records the lowercase hex SHA-256 of its exact bytes in the
`iceflow_sha256` metadata key. `Get` requires a length, exactly one strong ETag,
one digest metadata value and trusted server time, and returns a body that verifies the length
and digest as it is read; a truncated or mismatched body fails the read, and
closing early never fetches the rest. Only an exact `io.EOF` is the body's
clean end: a failure may keep an `io.EOF` the transport returned as a secondary
cause, so callers compare `err == io.EOF` and never use `errors.Is` to find the
end. Every later read returns the body's first failure. A body read whose count
is outside `0..len(p)` breaks the `io.Reader` contract inside the process and is
no evidence about the blob: it is `Internal/Internal`, checked before the read's
length, digest, cancellation and end are judged, transfers no bytes, and keeps
the read's error and any cancellation during the read as causes. A valid count
past the length or a digest mismatch is a permanent `ObjectUnavailable`, and a
body that ends early a retryable one. Recorded metadata is not a substitute for
verifying bytes. `List` pages Azure's flat listing with metadata, explicitly
requesting the XML response format, and reports a blob with missing or
malformed digest metadata, or an unaddressable name, as `CorruptMetadata`
rather than skipping it. A page without its `Blobs` element, even after earlier
pages, is `Internal/Internal`, never the end of the listing; an empty `Blobs`
element is an empty page. A `BlobPrefix`, other non-`Blob` child, or
non-whitespace text between entries is not an empty inventory. A `Name`
containing nested elements cannot identify an object.
A flat metadata-only listing does not request deleted blobs, snapshots, or
historical versions. If an entry declares one, or gives a version ID without
identifying it as current, the listing fails rather than reporting its
metadata under the live base name. A single explicitly current live version
can identify the base blob. Repeated or nested version and deletion fields
are rejected before any visitor sees that page.
Every page must echo the requested container, full
prefix, and continuation marker. Azure echoes `Prefix` and `Marker` only when
the request specified them, so an omitted element matches only one that was not
sent: a page for another container, prefix, or continuation, a later page that
omits the marker it continues, and a first page that echoes a marker never sent
are each `Internal/Internal`, never the end of the listing. A listing of the
whole container, as an empty `List` prefix is when the configured prefix is
empty, sends no prefix. Before exposing any entry or accepting completion of a
decoded page, the adapter requires the original HTTP response body to have
closed successfully. A failed close on a later page does not retract entries
already visited on earlier pages, but the listing is incomplete. After checking
an entry's metadata, addressability and cancellation, the adapter requires
visited file names to increase strictly in raw UTF-8 byte order across pages,
not in escaped URL order. A duplicate or decreasing name is an `Internal`
protocol error before the visitor receives it; skipped directories and folder
markers neither participate in nor reset the comparison. One page can return
the requested nonempty marker without delivering a file. A second consecutive
such page returns retryable `TemporaryUnavailable`, not a complete inventory.
When fileless pages move between different markers, the adapter keeps one
checkpoint over successively longer spans. Returning to that checkpoint is
also retryable unavailability. Visiting a file clears both stall checks;
skipping a directory does not. This stops periodic marker cycles without
keeping the entire history or capping legitimately long listings.
The adapter treats markers as opaque and does not infer a sort order from them. Listings are
observations, never deletion authority.

`Put` requires exactly one condition: `IfNoneMatch` for an immutable create or a
strong `IfMatch` ETag for a replacement; there is no unguarded overwrite. It
validates size, digest, conditions, and location before any I/O.
A blob of at most 4 MiB is one Put Blob request. A larger blob is staged
sequentially in blocks of at most 4 MiB with concurrency one, and its block list is
committed only after the declared size and SHA-256 match the bytes read; the
adapter ceiling is 50,000 such blocks, rejected before I/O. A staged block is
never a committed blob. The caller owns and closes `Body`; the adapter neither
buffers whole objects nor writes local files. One `UploadTimeout` bounds the
whole logical write, and an earlier caller deadline wins. A final Put Blob or
Put Block List request that may have reached Azure without a definite answer is
`IndeterminateCommit` and is never resent.

`Body` is a context-aware `Reader` rather than an `io.Reader` because a plain
read cannot be interrupted, and an abandoned read would outlive the timeout or
need a goroutine the adapter cannot reclaim. Every read, including the final
read that confirms the end after exactly `Size` bytes, receives the logical
upload context. The contract is cooperative: a body must return promptly once
that context is done, and bytes it returns afterwards are discarded. The
adapter checks the context before and after each read, never reads
concurrently, never closes `Body`, and treats only an exact `io.EOF` as its end.
A read count outside `0..len(p)` is `Internal/Internal`.

The SDK pipeline sets `MaxRetries` to `-1` with no retry predicate, never
replays an authentication challenge, follows no redirect, and uses no secondary
endpoint. The adapter's transport sends each request at most once and only to
the account host over HTTPS, and records first send, receipt, and the
response's `Date` in the returned `Time`. The default transport speaks only
HTTP/1.1 over TLS 1.2 or later, without proxy or transparent decompression, and
treats a request as dispatched once a connection is obtained. An injected
transport is always treated as possibly dispatched; deployments that inject a
transport or route through a proxy must guarantee that it neither replays nor
redirects a request, which the adapter cannot verify.

Lease durations are whole seconds from 15 to 60; infinite leases are not
supported. `LeaseID` is a defined type over the Go 1.27 standard library
`uuid.UUID`. Any non-nil UUID is accepted, with no version policy; it is sent to
Azure only as canonical lowercase text, and Azure's echoed ID must equal that
text ignoring case. The nil UUID is `InvalidArgument` for acquire, renew, and
release before any token request, reservation, or send. As `PutArgs.LeaseID`,
the nil UUID is the zero value and means the write is not lease-conditioned, so
no lease ID is sent. The client records
an ID permanently before requesting a token or sending, so a throttled,
refused, failed, or concurrent duplicate acquisition never sends the same ID
twice. Required configuration `lifetimes.lease_acquisitions` bounds the
distinct IDs one process's client can ever send; it is not an active-lease
limit and has no default. At capacity, acquisition fails with
`ResourceExhausted` without sending, and recorded IDs are never evicted, so
capacity returns only with a process restart. Uniqueness across processes and
client re-creation remains the provisioning caller's responsibility. Renew and
release target the exact acquired ID and never reacquire. A confirmed lease is
held locally until its send time plus its duration; renewal or a lease-dependent
`Put` after that point, or after an ambiguous acquisition, is refused without
sending, and a late answer never revives it. Local expiry is irreversible. The
authority check is repeated at the send boundary, after the token is obtained,
for renewals and for a lease-conditioned final Put Blob or Put Block List, so a
slow token cannot send a stale lease. A renewal is accepted only if its answer
arrives before the deadline it extends, which then becomes its send time plus
the duration; otherwise the lease is expired locally and the renewal fails with
`DeadlineExceeded`. An unknown renewal outcome keeps the old deadline. An
ambiguous or expired acquisition may still be released.

The adapter maps Azure responses by status and typed service code:

| Response | Error |
|---|---|
| 404 | `Storage/NotFound` |
| 409, 412 | `Storage/PreconditionFailed`; never a transaction outcome |
| 401, or 403 `AuthenticationFailed` | permanent `Authentication/Unauthenticated` |
| Other 403 | permanent `Authentication/Unauthorized` |
| 429 | `Resource/TemporaryUnavailable`, a definite rejection |
| Other 4xx except 408 | permanent `Request/InvalidArgument` |
| Not sent | the context error; `Internal/Internal` if the request never reached the transport, else `Resource/TemporaryUnavailable` |
| Possibly sent final write or delete without a definite answer | `Conflict/IndeterminateCommit` |
| Possibly sent acquisition without a definite answer | `Conflict/AmbiguousAcquisition`, even after cancellation |
| Other possibly sent requests, including block staging | the context error, `Internal/Internal` for a malformed success, else `Resource/TemporaryUnavailable` |

Each translated error keeps a `ResponseError` with the status, Azure error
code, and request ID in its cause chain. The outcome class is the adapter's
even when an injected transport returns an already classified Iceflow error:
that error stays in the cause chain for `errors.Is` and `errors.As`, but a
possibly sent final write is still `IndeterminateCommit` and a possibly sent
acquisition `AmbiguousAcquisition`. When the SDK reports the context's error in
place of a try's own token, transport, or read error, both stay in the chain.

A transport response must carry an actual body (`http.NoBody` for an empty one).
Neither a missing response nor a response with a nil or typed-nil body supplies
status evidence; even `404 BlobNotFound` in such a response cannot establish
absence. Discarding it does not undo dispatch or settle a mutation.

The adapter closes a response body it does not return at most once, keeping the
first close result even after an SDK policy replaced the body. A close failure
is kept beside the translated error in its own branch, visible to `errors.Is`
and `errors.As`, without changing the translated error's class or permanence.
A close failure after a successful write, delete, or lease request is not
reported, so cleanup never makes an acknowledged mutation uncertain.

Verification status: the adapter is tested locally against the actual SDK
clients through fake transports and in-memory TLS, with loopback TLS for the
normally exited and forcibly terminated senders. The service fixture, not
the sender, retains the already received request across takeover. Real Azure
behavior remains pending and unclaimed: flat and hierarchical-namespace
accounts, managed and default-chain identities, least-privilege permissions,
read-after-write and listing consistency, raw listing order for nested and
non-ASCII names in both account types, and lease expiry timing.

## Catalog API

Shared identities, pointers, proposals, and immutable snapshots belong to
`service/model`; Blob concurrency tokens belong to `service/blob`. The sketch
below omits those qualifiers. The catalog's `Repository` interface additionally
exposes durable identity/admission, publication reservations, read completion,
reader/writer registrations, and deletion fences to their internal consumers.

```go
type View struct {
	Pointer  CurrentPointer
	Snapshot ImCatalogSnapshot
	ETag     ETag
}

type CommitArgs struct {
	Base          View
	Transaction   TransactionID
	Attempt       AttemptID
	Proposal      PreparedProposal
	Reservation   PublicationTicket
	Registration  RegistrationID
	Changes       immutable.Map[TableName, TableChange]
	EffectiveSets EffectiveSets
}

func (a CommitArgs) validate() error

type Catalog interface {
	Current(ctx context.Context) (View, error)
	At(ctx context.Context, snapshotID SnapshotID) (ImCatalogSnapshot, error)
	Commit(ctx context.Context, args CommitArgs) (TransactionResult, error)
	ResolveTransaction(ctx context.Context, transactionID TransactionID) (TransactionResult, error)
}
```

`Commit` validates a durably prepared proposal, obtains the prescribed fences,
and performs the pointer compare-and-swap. `TransactionResult` distinguishes
all four publication outcomes; an ordinary error alone is never proof of
noncommit. The coordinator supplies already-uploaded metadata and a persisted
candidate snapshot/pointer. `Current` and `At` return metadata views, not data
lifetime guarantees; their callers must register roots before table I/O.
`Store.PublishOwnership`, outside the interfaces, is the cluster's
[ownership publication](#ownership-publication) path, and the read-only
`Store.CheckActivation` and `Store.CheckActivationMembers`, also outside them,
make a generation's [activation observation](#activation-observation).

## gRPC API

Protobuf sources and generated RPC code live under the repository's `proto/` directory:

```text
proto/
  iceflow.proto
proto/admin/
  admin.proto
```

Each directory contains exactly one `.proto`. Public services share
`iceflow.proto`; administration services share `admin.proto`. Their protobuf
packages are `iceflow` and `iceflow.admin`, with no `api/` or `v1/` package layer.
Protocol and persisted-format version fields remain part of their contracts;
unversioned package paths do not remove those fields. Generation runs `bufme` from each
proto directory, or a repository `mage gen` wrapper once one exists.
Default VTPROTO mode emits gRPC stubs into `*_vtproto.pb.go` alongside
`*.pb.go` and `*.swagger.json`; never use `protoc` or `bufme --grpc`.
Change schemas and regenerate these files rather than editing generated output.

Initial public services:

- `CatalogService`: list and describe tables; inspect snapshots.

  `ListTables` lists names and stable UUIDs only, without loading Iceberg
  schemas or exposing constraints or owner endpoints. Each call filters one
  fresh catalog view to readable tables in the exact requested namespace
  (all tables there for a deployment administrator). Pages use bytewise name
  order, default to 100 entries and cap at 1000. A continuation selects names
  strictly after the previous boundary; it grants no access and pins no
  snapshot across calls.
  Listing scans the current table inventory, but retains at most twice the
  page size plus two candidate names. It keeps an extra readable name to
  distinguish a full final page from one that needs a continuation.

  `InspectSnapshot` returns only the selected committed catalog header to an
  authenticated caller. `DescribeTable` projects the selected table's schema,
  constraints and published owner after checking current READ permission by
  stable table UUID. Both default an absent selector to current. Description
  pins that exact snapshot and table through `Store.Protect`, borrows its
  metadata location and digest through `Cache.Get`, and uses iceberg-go v0.8.0
  to verify the table UUID and select the file's current schema. The supported
  read-only profile is v2, at most 4 MiB of metadata, with flat int, long and
  string fields, no defaults and no identifier fields. Unsupported schemas
  are refused rather than approximated. Every local field referenced by a
  stored constraint must occur in the hydrated schema; disagreement returns
  `CorruptMetadata`, not a partial description. This does not resolve a
  foreign key's parent or validate rows. No Iceberg data file is read and no
  table mutation or DuckDB path is enabled by this metadata-only gate.
- `QueryService`: `OpenCursor`, `FetchCursor`, and `CloseCursor` over a pinned
  catalog snapshot; `ExecuteQuery` is a server-streaming convenience using the
  same cursor lifecycle.
- `TransactionService`: `ExecuteTransaction` and `GetTransactionResult`;
  typed operations cover create/drop, mutations, schema evolution, constraint
  add/drop/mode changes, and restore.
- `AccessService`: inspect the authenticated principal's table permissions and
  namespace-create/table-restore/REFERENCES capabilities.
- `OwnerService`: return the published routing hint from the same current
  catalog view that shows the caller has a data grant (or is a deployment
  administrator). It does not check live Raft ownership or authorize a write.

Initial administration services:

- `ClusterService`: inspect members; add, drain, and remove instances.
- `AccessAdminService`: get/replace table ACLs, namespace-create grants,
  table-restore grants, and table REFERENCES grants.

Administration authorization is separate from table authorization. A table
`read_write` grant does not authorize membership, grant administration, creation,
or restore by itself.

### Transport lifecycle

`service/transport.Server` serves the public services on one gRPC server and the
administration services on another, both over shallow copies of the caller's
TLS configuration, whose certificates, pools and callbacks stay shared and must
not change while the Server is in use. `New` binds nothing and starts no work.
The [catalog-only service](#running-the-catalog-only-service) uses this lifecycle.
`Server.PublicAddress` waits for both binds and the submission of both serving
jobs before returning the actual public listener address. Callers can bind
`127.0.0.1:0` directly without reserving and releasing a port. A canceled
wait does not stop startup; a stopped server returns no address. Learning an
address is not proof of service health, successful TLS or authorization.
For the full database the catalog's trusted publisher, integrated closure and
control dispatch providers remain missing, so `service.New` refuses to compose
before startup reaches `config.LoadTLS`, which supplies the TLS configuration
([configuration](#deployment-files-and-startup-loading-implementation-draft)).

- One entry gate covers both endpoints. The unary and stream interceptors check
  it before authentication. `StopAdmission` closes it permanently and returns
  nil, even with a done context. A call entering afterward, including on an
  open connection, is refused unauthenticated with a retryable
  `CatResource`/`TemporaryUnavailable` status. A call admitted earlier, even
  one still authenticating, is neither refused, canceled nor waited for, and
  may reach its handler afterward. The gate is neither write authorization nor
  a publication fence.
- `Serve` is single-shot. It binds the public and then the administration TCP
  address, owning each listener as soon as it is bound, and serves neither until
  both are bound; a failed second bind closes the first listener. It returns
  once it observes that its context ended, that a bind or an endpoint's serving
  failed, or that `Close` began. Its result depends on the state it then
  observes, not on which event came first: the recorded bind and serving
  failures, even when `Close` began or finished before `Serve` observed them;
  otherwise nil once `Close` has begun; otherwise its context's typed error.
  Before returning it closes the entry gate and requests that a pending bind
  end, but it neither cancels nor waits for admitted calls or its own jobs,
  which the Server keeps owning, so [initialization](#service-initialization)'s
  stop can shut the application down before `Close`. A `Serve` after `Serve`,
  `StopAdmission` or `Close` is a permanent precondition failure.
- The first `Close` starts the Server's one close operation, even when its
  context is already done; it closes the entry gate, wakes `Serve` and cancels
  a pending bind. The operation stops both gRPC servers concurrently, so a
  handler that ignores cancellation on one endpoint does not keep cancellation
  from the other's calls. Both servers are built with `WaitForHandlers(true)`,
  so each `Stop` also waits for every authentication and handler. The operation
  then joins the startup, stop and serving jobs and closes every listener bound,
  a late one included, exactly once, keeping the close errors gRPC ignores. It
  also reports every bind or serving failure `Serve` had not returned when the
  operation collected them, so a failure recorded before both may be reported
  by both; `Close` never takes `Serve`'s result. A `Close` whose context ends
  first returns a typed cancellation or deadline error while the operation
  keeps owning everything; every `Close` waits for that same operation and
  returns its result. Nothing preempts work that ignores cancellation, so the
  operation ends only when that work returns.
- Lifecycle jobs run on the context's worker pool's `Default()` pool, never on
  a `Limited` pool the caller's context carries, and caller cancellation does
  not cancel them.

### Go clients

`client/client.go` defines `client.Iceflow`, the public Go facade for the catalog,
cursor/query, transaction, access, and owner RPCs. `client/admin/client.go` defines
`admin.Client` for the separately authorized administrative endpoint. Both accept
an existing `*grpc.ClientConn`; callers configure TLS, credentials, deadlines,
and transport retry policies and retain ownership of the connection. The
facades do not follow redirects or add application-level replay loops.

Requests and responses use generated types from `proto/` and `proto/admin/`,
not server-internal models. Client dependencies are limited to the protocol,
gRPC, and the service-owned context/error facades; importing a client must not
initialize or depend on the service composition root.

`ExecuteQuery` returns a `QueryStream`. `Recv` preserves pages and returns
`io.EOF` only on the transport's exact EOF; a failure joined with EOF is
not successful completion. Terminal reads release the stream context.
Callers that stop early must call `Close`, which cancels only that stream.
Unary and streaming RPC failures pass through `service/errors.FromStatus` to
restore typed error identities without exposing status text (see Error
Taxonomy). Callers branch on the restored category/type and read a redirect
owner or violated constraint ID with `service/errors.Details`.

### Live read cursor API

The general `query.Manager` currently implements call admission, not cursor
execution. Its copies share one shutdown gate for Open, Fetch, Close and
Stream. Shutdown cancels and joins admitted work without closing providers.
Open and Stream bound the entire incoming protobuf before copying the plan,
using the configured transaction request-byte ceiling in full composition.
General cursor creation, retention and release remain unimplemented; the
opt-in flat frontend has its own cursor issuer.

V1 cursors are forward-only and process-local. `OpenCursor` accepts a typed
query plan, snapshot selection, page row/byte limits, and a bounded absolute
deadline. It authenticates, authorizes, reserves engine resources, and admits a
reader registration through the lifetime protocol. It returns an opaque,
unguessable handle, issuing endpoint/process incarnation, pinned catalog
snapshot ID, result schema, effective limits, expiry, and initial page number
zero.
The handle is bound to the original principal; possession alone grants no access.

The lifetime gate is held only for short admission, renewal, and release
updates. Release it before engine execution, page production, or network
delivery. Cursors do not acquire the publication lane or current-pointer lease
and require no Raft ownership check or quorum. Their durable reader registration
is a GC pin, not a lock: concurrent writers can publish new snapshots while the
cursor continues reading its original snapshot.

`FetchCursor` is unary and returns one bounded page with its page number and
an end-of-results flag. Page limits are fixed at open. A row that cannot fit
the byte limit fails explicitly rather than bypassing the bound. Only one
fetch may be active per cursor; concurrent fetches return `FailedPrecondition`.
Cursor-state synchronization covers state transitions only, never DuckDB,
Blob, or network I/O. Backpressure stops further page production; the server
does not drain the query into an unbounded result buffer.

The next page number advances only when a completed page is retained for
delivery. The server caches the last page: retrying that page number returns
the same page without advancing DuckDB; requesting its successor acknowledges
it and permits replacement of the cache. Older or skipped page numbers fail
with `InvalidArgument`. Cancellation that prevents retaining a complete page
invalidates the cursor instead of silently skipping rows or reexecuting the
query. Completed pages can be retried after response loss only while the
issuing process and cursor remain live.

The private `query.pageWindow` implements only this page sequencing and
retention step. It accepts a frozen batch from a caller-supplied producer,
bounds the complete encoded `FetchCursorResponse` before retention, and
retains EOF for replay. A successor, even an empty EOF, must carry the same
ordered column labels and types as the retained page. A changed schema loses
the cursor without delivering the new page. A rejected request before production leaves the
previous page usable. Once production starts, a failed or canceled advance
invalidates the window. It does not impose a native memory bound, authorize
replay, hold a registration or supply a live `Manager.Fetch` path.

Every fetch, including cached-page replay, authenticates the original principal
and checks current READ authorization for every pinned source table. Match
stable Iceberg table UUIDs, not just logical names; a drop or name reuse must
not authorize old data through a replacement table's ACL. Check registration
validity before delivery. An admitted fetch retains authorization only for
its bounded lifetime, like any other read RPC.

`catalog.ReadRoot.BorrowPage` makes this admission without asking for an
object key. It uses the same original principal, captured source UUIDs,
current access policy, durable renewal, fixed expiry and reference count
as an object borrow, but provides no object reference. A source-free
cursor still needs fresh authentication and renewal. The holder must
check the lease and its own context before delivery, and close the lease
after it stops relying on the registration. The lease does not verify the
provenance of any result rows or implement the fetch RPC.

`query.PageReader` combines this page lease with a one-page window. A
trusted caller must pair the producer with the registration for its exact
snapshot and sources, and join fetches before releasing either dependency.
One active fetch spans admission, production or replay, copying, the final
lease check and return. Even EOF replay requires a fresh lease. The
reader starts no independent producer and does not implement handle lookup,
native backpressure, idle expiration or network delivery.
`NewBatchPageReader` supplies one producer for rows already materialized
under that root. It slices contiguous rows to fit the complete wire envelope,
including length prefixes, page number and terminal flag. It never skips an
oversized row or splits a row across pages. This bounds delivered pages,
not the input batch or the cost of the query that produced it.
`OpenFlatPages` establishes that pairing for one bounded flat Iceberg scan:
it takes the rows, native field schema and still-open registration from `tableio.Manager.OpenFlatTable`,
not from independent inputs. Fetch never follows a later catalog head. The
caller closes the registration explicitly, retrying a failed release.
After the native scan, both raw and projected openings take a fresh page
borrow of the same root. An optional `FlatProjection` runs the supported single-table typed plan through
DuckDB `ProjectRows`, binding only this scan's catalog table, hydrated schema and
rows under that borrow; the opening
returns the projection's schema and pages the projected batch, not the input.
An invalid binding or oversized output discards the result and attempts release.
The whole result is materialized before paging. The encoded result ceiling is
not a native memory bound or streaming backpressure.
`FlatPagePool.Open` optionally charges both a per-principal and a shared
slot before that open. It refuses excess work without waiting. EOF is not
a refund: closing detaches the rows, cancels and joins even a fetch still
authenticating, then releases the registration. If close detaches the reader
before a finished page is handed off, the fetch returns no page. Only
successful release frees the slot.
The limits count local opens and cursors through this pool, not registrations
left to expire after an unsuccessful open, other pools or direct opens.
`FlatPagePool.Issue` keeps the pooled cursor in memory behind an opaque
handle. Each pool generates its own ephemeral key. HMAC-SHA-256 binds a
nonreused 64-bit serial to the full length-prefixed principal identity.
No handle is returned for a refused open. Successful release removes the
lookup entry while refunding its place; the MAC still lets the owner repeat
close without a tombstone. A different issuer or principal cannot recognize
the handle. A handle never substitutes for the fresh fetch credential.
`IssueWithMetadata` also returns the checked snapshot ID, effective page limits
and the frozen result schema from the same materialized batch. Returning the
schema does not fetch page zero or infer column types from values. The
returned schema does not retain rows, and its wire copy is caller-owned.
`RegistrationExpiry` is the exact UTC expiry written by the opening borrow's
renewal. Pin and renewal keep this catalog timestamp separate from the
conservative stop on the holder's clock used for I/O. It is an observation,
not a promise that a cursor remains available until then; later renewals
can change expiry, and local lifetime or idle limits can stop it earlier.
This local opening does not supply an issuing endpoint or verified process incarnation.
`FlatPagePool.IssueRequest` accepts an `OpenCursorRequest` locally for the
single-table projection profile. It charges the issuer before catalog
selection. Issuance checks the complete `OpenCursorRequest`, and the
nonresumable stream checks the enclosing `ExecuteQueryRequest`, against the request byte limit before copying the plan;
this does not limit transport decoding. Both paths authenticate the supplied credential as the
context principal before `Policy.ReadTable` can resolve any current or historical table.
This does not replace pin admission or later grant checks. Issuance resolves the requested snapshot and
passes that exact table, snapshot UUID and catalog record location and digest
to protected admission. A historical read keeps the ancestor's record key;
the fresh current-grant check cannot replace it with the head's. Missing
page limits select the configured ceilings; explicit limits must both be
positive and are clamped before converting to signed counts. The catalog
checks the required absolute deadline against server time; a separate
local hard lifetime includes selection and materialization. No RPC calls
this method yet.
`CloseIssuer` stops new issues and handle fetches, signals pending opens
and fetches, and joins the opens before taking a final inventory of issued
cursors. Cleanup needs no client handle. A failed drain keeps the remaining
roots and slots for a retry; it cannot reclaim direct, caller-owned opens.
Flat scans can opt into a local idle interval. Fetch checks it before catalog
admission; at the boundary it detaches the rows and returns `CursorExpired`.
An active fetch is not idle. Successful delivery, including a replay, starts a
new interval; an unsuccessful fetch does not extend the preceding one. This
check is lazy. `FlatPagePool.Reap` also checks issued cursors, without a fetch
or client credential, and closes any expired or previously detached cursor.
It never inventories direct opens and takes no issuer lock into catalog I/O.
Only a successful release refunds capacity. One explicit `RunReaper` caller
per issuer can run a pass immediately, then wait a positive interval after
each successful pass before the next. A release failure stops the loop.
Caller cancellation stops only the loop; `CloseIssuer` signals and joins it
before its final releases. No service startup path starts the runner.
A fetch with a genuine retired handle returns `CursorExpired` for both
explicit close and expiry: the issuer can recognize its own handle without
keeping a tombstone that records why its lifetime ended. Unrecognized or
foreign handles still return `CursorLost`.
An optional local `Lifetime` starts before flat-scan materialization. The
same immutable monotonic deadline bounds the opening call and every fetch,
including replay admission. Handoff checks it again: no late page escapes
even if the producer ignored cancellation. This is an additional local cap,
not the catalog clock or a replacement for the registration deadline.

Idle timeout measures time without an active fetch; the absolute cursor
deadline bounds both idle and executing cursors. Renewal may protect an active
fetch but cannot extend that deadline or revive an expired registration.
The cursor lifetime is independent of the completed
`OpenCursor` transport context. A live cursor retains its engine/resource
reservation while idle. At EOF, stop engine I/O but retain the bounded final
page and registration until close or expiry so the final fetch can be retried.
Only final-page replay and close are valid after EOF.
`CloseCursor` authenticates the original principal or an administrator and is
idempotent for a known handle; it cancels and joins any in-flight fetch and
engine/I/O before releasing the registration, replay page, reservations, and
temporary files.

Clients send fetch/close calls to the issuing endpoint. A different or restarted
process cannot reconstruct the cursor and returns typed `CursorLost`; idle or
absolute expiry on the live issuer returns `CursorExpired`. Never silently
reopen against a newer snapshot. Cursor pages and continuation state are not
persisted to Blob. After a crash, the reader registration expires conservatively
through the existing lifetime protocol.

`ExecuteQuery` opens an internal cursor, streams bounded batches without retaining
Iceflow shared locks across execution or delivery, and closes it on completion
or disconnect. It keeps the existing single-RPC admission authorization and
checks lifetime before every delivery;
it does not expose a resumable stream handle. Neither cursor API streams
uncommitted transaction results.

The opt-in projection frontend implements a narrower `ExecuteQuery`: a
positive `StreamRows` enables one protected flat-table projection. The
transport forwards this call's credential explicitly. Unlike the proposed
general stream, each page rechecks grants and renews, so revocation can end
a partially delivered stream. The shared frontend slot and read root span
synchronous sends; the next page is not fetched until send returns. The
default profile materializes the projected batch before the first send.
With `WindowedStream` explicitly enabled, each authorized new page executes
one row-local projection over the next input window. A replay at the
reader checks grants without repeating the statement or byte charge.
`Manager.WalkFlatGroups` plans the complete manifest inventory and admits each
data file through the protected cache only when its predecessor's sends have
returned. The cache supplies verified whole files, not range reads. The
scanner checks the footer and declared row count before opening one Arrow
reader per physical row group, releasing it before visiting the decoded group.
Root admission and closure verification are separate work, not covered by this
demand bound. Group boundaries can shorten pages. Failure after a sent prefix is not EOF.
Each reply, including its
schema and EOF flag, must fit the page limit and remaining cumulative byte
budget. A window that does not fit is refused, not split or skipped.
Global operations such as sorting are unsupported in this mode. A send failure
stops advancement and cleanup gets an independent timeout; a failed release
is reported, not proof of cleanup. No handle or route is issued.

### Write redirects

When a write reaches a non-owner, the RPC returns `FailedPrecondition` with an
`ErrorDetail` of kind `ERROR_KIND_WRITE_REDIRECT` whose `redirect` names the
table and its current owner:

```proto
message Owner {
  string node_id = 1;
  string process_incarnation = 2;
  uint64 replica_id = 3;
  string endpoint = 4;
  string generation = 5;
  uint64 epoch = 6;
}

message WriteRedirect {
  TableIdentifier table = 1;
  Owner owner = 2;
}
```

The server does not forward credentials or request bodies. The client opens a
new authenticated RPC to the owner endpoint, read with
`errors.Details(err).GetRedirect().GetOwner().GetEndpoint()`. The owner
validates that its local Dragonboat view and current catalog entry still match
the redirect generation and epoch. A redirect is a hint, not an authority token.

### Atomic typed transaction RPC

V1 uses `ExecuteTransaction` (unary, bounded result) and
`GetTransactionResult`; there are no public Begin, Prepare, Commit, Abort,
keepalive, or interactive transaction-handle RPCs. The transaction-state
sections below describe internal transitions. Client-side single-operation
conveniences build this request; they do not add public mutation commit paths.

The request contains a principal-scoped idempotency key, protocol version,
declared read and write table sets, an ordered list of typed operations, result
projections, and an absolute deadline capped by the service maximum. Canonical
request hashing includes operation order, literals, sets, and semantic options,
but excludes bearer tokens, transport deadlines, and redirect hints. Retries
cannot extend the original admitted absolute deadline. Caller-requested access
must fit the declared sets, including mutation sources. The compiler separately
derives effective read/write sets from the pinned constraint graph and the
ordered schema changes: integrity reads and cascaded writes are explicit
system-generated dependencies, not permission for arbitrary undeclared access.
Persist the effective sets and their constraint-definition digests in the attempt.
Unknown operations, missing authority, and cross-owner effective write sets
fail before data execution or upload.
Internal target reads needed for a write do not grant permission to return
those rows; returned data requires READ authorization.

All external reads start at one registered catalog snapshot. Operations execute
in order against a request-local overlay: later operations read earlier writes,
including their schema changes; unmodified tables retain their pinned versions.
Intermediate metadata is private. One final snapshot publishes the complete
write set. Results are bounded and buffered until commitment; no provisional
rows escape. A durable immutable result object/digest in the proposal allows
the exact committed result to be returned after response loss. Large result
streams belong to a subsequent authorized query/cursor, not this atomic RPC.

The complete effective write set must have one current owner/generation (including
provisional assignments for creates); each table epoch is checked. A request
sent elsewhere returns the common-owner redirect. Read sets may span owners.
Loss of owner/quorum, deadline expiry, or cancellation stops computation and
renewal; once CAS might have been sent, return/lookup follows the outcome
protocol, never an assumed abort or transparent replay on another owner.
A new owner can resolve evidence without the old process's local files.
Lookup authenticates the original principal or an authorized administrator;
returning stored data also requires current read permission. Revocation may
hide results without changing the durable commit outcome.

#### Deadline and lookup contract

The admitted deadline is persisted in the identity/attempt records; a redirect
or duplicate transport call cannot reset it. Read-only `ExecuteTransaction`
requests use a bounded registered read snapshot and return a pinned result
without a catalog CAS or publication-lane reservation; streaming reads use
`QueryService`. They use durable identity and a single registered attempt, and
persist their bounded result plus completion evidence under the lifetime gate
before responding. Lookup can return that read completion/result, not a
catalog-commit outcome. A failed read may retry only after the prior
registration is closed; its identity/deadline never reset.

Mutation results include transaction/attempt IDs, one of the four publication
outcomes, and committed sequence when known. `GetTransactionResult` never
initiates execution. An unknown key is `NotFound`, not proof that a delayed
admission cannot still arrive; clients retry the original key. Explicit
execution retry after a terminal
negative outcome must remain within the original admitted deadline, otherwise
it is rejected and a new logical request requires a new key. Result lookup
remains available after the execution deadline.

## Authentication

Authentication runs in unary and streaming gRPC interceptors before handlers.
It produces an immutable principal attached to the service context.

```go
type Credential struct {
	Scheme string
	Token  string
}

type Principal struct {
	Provider  string
	TenantID  string
	SubjectID string
}

type Provider interface {
	Name() string
	CanHandle(credential Credential) bool
	Authenticate(ctx context.Context, credential Credential) (Principal, error)
}

type Authenticator interface {
	Authenticate(ctx context.Context, credential Credential) (Principal, error)
}
```

Authentication proves only who the caller is; it takes no RPC method or
command kind. Whether that principal may perform the operation is decided
separately by authorization against the current grants.

The provider router requires exactly one provider to claim a credential. It
does not try another provider after the selected provider rejects the token.
This prevents fallback-based authentication downgrade. The router also rejects
a principal that is malformed or names another provider.

Each call must carry exactly one `authorization` metadata value: a scheme and
a token of visible ASCII separated by one space, at most 32 KiB. An absent,
repeated, oversized or malformed value fails `Unauthenticated` before any
provider is consulted; a well-formed scheme that no provider claims reaches the
router and fails there. The interceptors bind only the proven principal to the
handler's context, never the credential. `GetTransactionResult` passes the
call's own credential to the lookup; `DescribeTable` passes it to protected
metadata admission and borrow. Each authenticates it afresh.

Providers are configured at process startup. Adding or removing a provider
implementation requires process configuration reload or restart; changing
table access never does.

### Microsoft managed identity

Managed identity clients obtain a Microsoft Entra ID access token for the
configured Iceflow audience and send:

```text
authorization: Bearer <access-token>
```

The Entra provider:

1. Parses the bounded JWT without trusting its claims; only RS256 is allowed.
2. Selects the configured trust entry whose issuer and tenant equal the token's
   `iss` and `tid`. Nothing in a token selects a URL.
3. Verifies the signature with a key from that issuer's JWKS, named by its
   HTTPS discovery document on the same origin without redirects.
4. Verifies the exact issuer and tenant, one accepted audience, `ver` 1.0 or
   2.0, and `exp` and `nbf` with no added leeway. It requires the app-only
   marker `idtyp` = `app` and rejects any delegated `scp` claim.
5. Builds the principal from the canonical tenant ID and service-principal
   object ID (`tid` and `oid`). `sub`, `appid`/`azp`, roles, and groups confer
   nothing.

Entra omits `idtyp` unless the resource application requests it as an optional
claim, so each deployment must configure that optional claim on its Iceflow
application registration. Each configured issuer's discovery document defaults
to the issuer URL followed by `/.well-known/openid-configuration`, the v2.0
layout; a v1.0 or sovereign-cloud issuer configures its HTTPS `discovery_url`.
The document's `issuer` must equal the configured issuer.

JWKS and discovery documents are size-bounded and cached only in memory, per
trusted issuer, and may be refetched after restart. A token that names an
unknown key ID, or arrives an hour after the last fetch, refetches on demand,
at most once per five-minute cooldown per issuer; concurrent callers share one
fetch, which no single caller's cancellation aborts, and nothing refreshes in
the background. After a failed refresh, keys keep verifying until 24 hours
after their fetch, never longer, and a token naming a key ID they lack fails
retryably as temporarily unavailable until a refresh succeeds; only a
successfully fetched key set that lacks the key ID rejects the token. A key
verifies tokens only if it is RSA, its optional `use` is `sig`, its optional
`alg` is RS256 and its optional `key_ops` lists `verify` and nothing but `sign`
and `verify`; a present `use` or `alg`, even an empty string, must have that
value. Such a key that is malformed or repeats an operation fails the whole key
set. Fetch failures are logged with the configured issuer and tenant, never
with a discovery or JWKS URL fetched or the HTTP client's error text. Authentication has no durable runtime state. Authorization
combines deployment admin policy with Blob-backed ACLs and capability grants.
Token contents, bearer credentials, and raw claims are never logged.

Version 1 grants access directly to managed-identity/service-principal object
IDs. Entra group expansion is deferred because group-overage handling may
require an additional Microsoft Graph call.

## Table Authorization

Each table catalog entry contains a canonically sorted ACL. An ACL entry
identifies a provider-specific principal and one permission:

```proto
enum TablePermission {
  TABLE_PERMISSION_UNSPECIFIED = 0;
  TABLE_PERMISSION_READ = 1;
  TABLE_PERMISSION_WRITE = 2;
  TABLE_PERMISSION_READ_WRITE = 3;
}
```

Semantics:

- `READ` permits schema inspection and queries that can return table data.
- `WRITE` permits mutations whose results are not returned as table data.
  This includes append, update, delete, merge, schema evolution, and drop.
  Iceflow may read existing rows internally to execute copy-on-write.
- `READ_WRITE` grants both.
- An empty ACL denies all table access to non-administrators.

Authorization evaluates current ACLs at admission even for historical data.
It does not use Dragonboat or cache policy independently of the immutable
catalog snapshot used for authorization.

### Delegated capabilities and administrative authority

Deployment configuration provides the identical `cluster_admin_principals`
allowlist of canonical principal tuples to every instance. Only authenticated
principals on that list have cluster-administrator authority; arbitrary JWT
role strings and table grants do not confer it. Genesis requires deployment/
admin authorization and writes explicit initial grant arrays. Changing the
admin allowlist is a coordinated deployment operation: stop admission on
old-policy instances, fence/drain their writes, and replace them before enabling
the changed policy. Recovery-admin authority remains separate under Generation
recovery protocol.

Administrators may delegate three capabilities in the current catalog:

- `namespace_create_grants` binds an exact one-segment namespace to a principal.
  It permits creation in that namespace, not a prefix match, modification of an
  existing table, grant administration, or creation in other namespaces. A grant
  may exist before the namespace has any tables.
- A table entry's `restore_grants` lists principals with RESTORE capability for
  that stable `table_uuid`. RESTORE also requires current WRITE permission;
  neither grant implies the other. It grants no permission to return data.
  Dropping the table removes the grant; name reuse does not transfer it.
- A table entry's `reference_grants` lists principals allowed to define foreign
  keys targeting its eligible keys. REFERENCES permits the required key/schema
  inspection, not reading its rows or mutating it. It binds the stable table
  UUID, not a reusable name. Revocation blocks new/changed FK definitions, but
  does not disable existing FK enforcement or remove existing relationships.

The authorization rules are:

| Operation | Required authority |
|---|---|
| Query, cursor fetch, or returned table rows | Current READ on each source table UUID |
| Append, update, delete, merge, schema evolution, or drop | Current WRITE on each target; READ on independent sources |
| Create | Namespace CREATE plus an explicitly supplied initial data ACL |
| Add/drop a constraint | WRITE on its table, or CREATE authority for initial constraints |
| Define/change a foreign key | Child definition authority plus current REFERENCES on parent |
| Cascaded update/delete | WRITE on every table in the effective write set |
| Restore data and schema | Current table RESTORE and WRITE; READ if returning data |
| Replace ACLs or capability grant sets; administer membership | Cluster administrator |

Cluster administrators satisfy the capability/data-permission checks, including
empty ACLs, but never bypass table identity, retention, owner, or publication
fences. No ordinary grant implies administrator or recovery authority.

A delegated creator may select the initial data ACL only for a genuinely new
table. The request must contain an initial-ACL message (`CreateTable.initial_acl`);
an explicitly empty ACL is valid and grants no non-admin access. The deprecated
repeated `CreateTable.acl` field cannot distinguish empty from absent; it remains
only so previously recorded commands decode with identical bytes, never
authorizes a create, even for an administrator, and cannot be combined with
`initial_acl`. There is no automatic creator grant.
New tables start with empty `restore_grants` and `reference_grants`; creators
cannot delegate those capabilities or later edit ACLs unless independently
authorized as administrators. There is no implicit REFERENCES exemption for
a newly created parent table. Ordered
operations on a just-created table use its proposed ACL; commit also rechecks
the creator's current namespace capability.

`AccessAdminService` exposes `GetNamespaceCreateGrants`/
`ReplaceNamespaceCreateGrants` for one namespace and `GetTableRestoreGrants`/
`ReplaceTableRestoreGrants` and `GetTableReferenceGrants`/
`ReplaceTableReferenceGrants` for one table UUID, alongside the table ACL methods.
Only administrators read or replace other principals' grants. `AccessService`
reports the caller's own effective grants. Replacements are bounded, idempotent
catalog transactions, with duplicate grants rejected.

Every write checks required capabilities and data permissions at admission
and again during commit, including WRITE on cascaded targets and REFERENCES
for FK definitions being introduced or changed. A new FK's parent must be a
previously published table no earlier operation dropped; a table the request
creates is never a parent, even for an administrator. A restore keeps the
table's current constraint definitions, so it needs no REFERENCES, and its
authorization reads no history. Only after the current-grant check does the
catalog verify that each restore's retained source snapshot holds the table
under its name and stable UUID; commit verifies that again from the exact
protected snapshots, outside the paired lease section. A missing or mismatched
restore source fails closed, even for an administrator. Revoking either RESTORE or WRITE blocks a pending
restore; revoking namespace CREATE blocks a pending create. Historical grants
never authorize a current operation. ACL/capability replacements change only
policy, preserving table UUIDs, metadata, and owners. Their publisher must be
an active, quorum-validated incarnation in the current generation, but need not
be the target table's data owner. This control-only exception does not permit
data changes or bypass the lane, lifetime, ETag, or outcome protocol.

Integrity checks may read parent/child data only along validated constraint
dependencies, using registered snapshots and without returning those rows.
These narrowly scoped internal reads do not require caller READ, just as
copy-on-write's internal target reads do not. Caller-authored queries and any
returned rows still require READ. Errors identify the violated rule without
disclosing row values or unauthorized metadata.

`ReplaceTableACL` is a normal catalog transaction:

1. Authenticate and require the configured cluster-administrator authority.
2. Enter the publication lane and registered transaction protocol; read the
   current catalog snapshot and ETag.
3. Replace only the selected table's ACL in a new immutable snapshot.
4. Publish with the common lease/ETag protocol and four-outcome resolution.
5. Return the new catalog snapshot ID.

No cluster or process restart occurs. Subsequent RPCs use the new ACL. Writes
check authorization at admission and again immediately before publishing the
catalog pointer. The lane bounds how long an admitted write can delay an ACL
change. Once revocation publishes, an old write cannot pass the fresh
authorization and ETag checks.

## Dragonboat Cluster and Table Ownership

### Scope and durability

Dragonboat has one Raft shard for:

- Current live instances and their advertised gRPC endpoints.
- Instance state: joining, active, draining, or removed.
- The cluster generation.
- Active and pending table ownership assignments.

It does not replicate catalog metadata, ACLs, Iceberg metadata, query state, or
transaction data.

The Dragonboat replicated state machine is in memory. Dragonboat's LogDB, WAL,
and generated snapshots use an instance-specific directory under disposable
local storage. No Raft file is uploaded to Blob. Losing one replica's files
causes that process incarnation to be removed and replaced with a new replica
ID.

The implementation uses released Dragonboat v3.3.8, which the root module pins;
it does not depend on Dragonboat's unstable development branch.

### Availability rule

Data writes require both:

- A Dragonboat quorum capable of a linearizable ownership check.
- A current Blob catalog entry naming the local node, cluster generation, and
  ownership epoch.

If Dragonboat loses quorum, all writes fail closed with a retryable unavailable
error. Reads continue from pinned Blob catalog snapshots.

### Membership

The initial voting set comes from deployment startup configuration. A new
instance joins as a non-voting replica, catches up, and is promoted through an
ordered Dragonboat membership change. An instance is drained before removal.

A restarted process receives a new process incarnation and replica ID. The old
replica is removed after the surviving quorum determines it is unavailable.
The new process does not reuse disposable Raft state.

Initial creation of an empty catalog requires deployment/admin authorization
and conditional genesis creation. Startup against an existing catalog is
never treated as genesis; it must join its surviving authorized quorum or
use the successor protocol below. What a start, join or restart must establish
beyond configuration, and who owns and stops a NodeHost, is the proposed
[generation authority and NodeHost lifecycle](#generation-authority-and-nodehost-lifecycle)
contract.

#### Membership observation

`service/cluster` contains a private, single-shot membership reader: an input
for future membership coordination, not that coordination. The private
[bootstrap consistency check](#bootstrap-consistency-check) reads through it.
Nothing outside tests constructs either, and `Manager.Members` remains a
placeholder.

- A reader is bound to a NodeHost it neither owns, starts, stops nor joins and
  to a nonzero shard; that binding is routing, not authority. Construction
  makes no NodeHost call.
- A read requires the caller's deadline and a context that is not done, as the
  [ownership client](#raft-ownership-adapter) does, and then makes exactly one
  linearizable `SyncGetClusterMembership` of the shard with the caller's
  context unchanged: no default timeout, retry, coalescing, cache or background
  work.
- A Dragonboat error is a failure whatever membership accompanies it,
  classified as the ownership client's errors are, and a nil membership without
  an error is a permanent internal protocol failure; either returns no
  membership. A membership returned without an error is the observation even
  if the caller cancels afterward, which is not permission to act on it after
  cancellation.
- The answer is a copy of Dragonboat's `Membership`: its configuration change
  ID and new copies of its voter, observer, witness and removed maps, each nil
  exactly when Dragonboat's is. The caller owns and may change it; it shares
  nothing with the NodeHost's answer, which must stay unchanged while it is
  copied, or with another read's answer.
- The answer is Dragonboat's report, not authority. The reader neither
  validates nor interprets it: it parses no address, rejects no witness, counts
  no quorum, treats no removal as live and requires no nonzero change ID, which
  is a Raft log index rather than an Iceflow epoch or lease. It does not show
  which generation, deployment, node or process incarnation a replica belongs
  to, nor that any replica leads, is alive, is caught up or is authorized. It
  may be stale at once and never permits rebuilding a lost quorum or an old
  generation. The reader changes no membership.
- Besides its portable fake-host tests, the Linux-only `TestRaftOwnership`
  reads through readers bound to its three real Dragonboat NodeHosts and their
  shard, each read made once with a fresh deadline. With all three voters
  live, after a follower's snapshot recovery inside its live NodeHost, and
  through both survivors once they agree on a leader in a later term and apply
  a command, every answer must name exactly the three bootstrapped voters at
  their Raft addresses, a stopped one included, with no observer, witness or
  removal and the first answer's change ID, which is compared, not
  interpreted; a caller's rewrite of one answer must change none that follow.
  With one live voter of three, the same read must fail with Dragonboat's
  `ErrTimeout` or `ErrClusterNotReady` and no membership: the runtime gate's
  acceptance of a refusal, not evidence of its cause or of a lost majority.
  With these assertions, the test passed once on linux/arm64, in their first
  Linux run, with the rest of the Linux runtime gate. The schedule changes no
  membership and has no observer, witness or removed replica; its stops are
  graceful within one process and its restart stays inside one NodeHost, so it
  exercises no crash, partition or new process incarnation, and no production
  caller exists. The Linux-only `TestOwnershipRuntime`'s
  [bootstrap checks](#bootstrap-consistency-check) that reach their read also
  read once each, with a fresh deadline and all three voters live, through a
  new reader bound to their local voter's real NodeHost and that test's shard,
  before any of its NodeHost stops. In those checks' first Linux run, both
  tests passed once more on linux/arm64 with the rest of the runtime gate.

### Generation recovery protocol

Startup configuration is not permission to supersede any
generation observed at runtime. A recovery authorization binds
`authorization_id`, deployment identity, expected predecessor generation and
its activation snapshot, one successor generation UUID, bootstrap-member
incarnations/configuration digest, reason, and validity interval. A trusted
deployment controller must be able to authorize exactly this transition without
incident-time operator approval or a response from the lost quorum. Kubernetes is
the target deployment platform. During a partition the controller waits: it
must not issue a successor authorization until trusted infrastructure confirms
that enough exact predecessor voter incarnations are fenced to make a quorum
impossible. The evidence must cover the effective voting configuration, not
just the signed bootstrap list, and remain sufficient through the generation
switch. If membership may have changed or a fenced voter can resume during
that interval, the controller cannot rely on that evidence. The controller and
the infrastructure mechanism that can supply this proof are not yet selected.

For example, consider replacing voter C with D in a generation initially
formed by A, B and C. A controller that remembers only that initial set could
count fences for A and C and authorize recovery even though B and D can still
commit as two of the three voters A, B and D. A successful membership change
whose reply was lost has the same hazard as a stale bootstrap list. Recording
only acknowledged changes does not fix it. The controller needs evidence
available independently of the predecessor quorum that rules out every
still-possible voting quorum, including those from in-flight changes, and
prevents a change from invalidating the proof before the switch. Such
evidence is for refusal or successor authorization only, never for rebuilding
the predecessor's Raft state.

A Pod UID identifies a Kubernetes object, not an Iceflow
process incarnation. Neither an unreachable node nor a replacement Pod proves
that the predecessor stopped: Kubernetes [force deletion](https://kubernetes.io/docs/tasks/run-application/force-delete-stateful-set-pod/)
can free a name before the kubelet confirms termination. These observations alone
do not authorize takeover or replace the catalog pointer fence. Authorization
is immutable in Blob, created by the separate recovery-admin identity; service
writers cannot mint it. Azure permissions, not possession of a UUID, authorize
recovery. No external durable controller database is required.

The immutable successor record includes that authorization's location/digest,
predecessor, member-set digest, and proposed assignments. The authoritative
generation CAS record is its reference in `catalog/current.pb` and the
referenced snapshot, not an independently updated "current generation" Blob.
This avoids a two-pointer atomicity gap. The authorized bootstrap group:

1. Forms a new ephemeral quorum for the exact authorized member set, writes
   the generation proposal, and keeps all data writes disabled.
2. Takes the publication lane, lifetime gate, and current-pointer lease in
   that order. Freshly reads the pointer and validates authorization and the
   expected predecessor; it never substitutes an observed newer predecessor.
3. Builds a normal forward catalog transaction retaining data and ACLs,
   changing the generation and all owners, and increasing every affected epoch.
   Publishes with the read ETag and current-pointer lease ID.
4. Resolves ambiguous CAS using durable identity and history. If only an
   ordinary predecessor-generation data commit intervened, a bounded retry may
   rebuild this ownership-only transaction preserving that data; a different
   generation is a terminal lost-bootstrap result, not grounds for takeover.
5. After CAS, freshly verifies the current generation record, authorization,
   table epochs, and member incarnations; establishes quorum in that generation
   and replicates activation referring to its committed snapshot. Writes open
   only after all checks succeed. Every subsequent publication repeats current
   generation/epoch checks under the current-pointer lease.

Recovery cases:

| Lost state | Required action |
|---|---|
| One replica, surviving quorum | Quorum removes old incarnation and admits a fresh learner; catch up/promote without changing generation |
| Majority files/state lost | Do not reconstruct the old voting state from Blob; stop writes and use an authorized successor transition |
| Total restart | Same successor protocol; static bootstrap members alone are insufficient authority |
| Old replicas or old quorum revive | Reject writes unless current Blob generation and authorized incarnation match; never auto-bootstrap or adopt the winner's UUID |
| Competing bootstraps | CAS elects at most one successor; losers remain read-only and may join only by the winner's normal membership procedure |
| Crash after generation CAS, before activation | Recover the exact authorized successor quorum if possible; otherwise require a new explicit authorization naming this successor as predecessor |

Fresh GET failure, uncertain authorization, unavailable quorum, ambiguous CAS,
or mismatched post-CAS validation keeps writes closed. A leader's timeout cannot
prove majority-state loss; partitions are not automatically a recovery mandate.
An unreachable but healthy quorum is not superseded on suspicion. Infrastructure
confirmation permits the controller to issue the authorization; it does not
cancel an old publisher's already issued Blob request or replace the pointer CAS.
An old commit winning before the fence remains valid and must be preserved;
one arriving afterward fails its lease/ETag/generation checks. Unattended write
recovery after permanent majority-state loss is a release requirement, not an
implemented guarantee. It requires the fencing evidence, an available deployment
authority, Blob and a new authorized quorum; it sets no recovery deadline.

#### Incarnation and staggered-bootstrap fencing

Catalog owner records additionally bind `process_incarnation` and `replica_id`;
node names/endpoints are not process identities. Normal quorum-authorized
replacement publishes a fresh incarnation and incremented owner epoch before
activation. A revived removed replica cannot write under the replacement's
node name. Linearizable Raft checks and fresh Blob checks are both required.
An intact surviving quorum may admit replacements in its existing generation;
recreating lost voters from an initial member list is never recovery of that
quorum. In particular, total loss after a successful generation CAS requires
another authorized successor, not rebootstrap of that same UUID.

For a delayed bootstrap authorized for `G -> H`, observing active `H` permits
only lookup/validation of its exact committed proposal and joining a surviving
authorized H quorum. It does not permit a second H quorum. Observing `J`
instead is terminal even if the authorization has not expired. Competing
`G -> H` and `G -> J` authorizations can therefore yield only one activation;
neither loser may change its expected predecessor or successor. Authorization
validity is tested before CAS and activation. If authorization expires after
the CAS but before activation, writes remain closed. The controller must
resolve the committed transition from Blob and obtain fresh authorization for
a new successor naming the committed generation as predecessor, with fresh
fencing evidence for that generation. Expiry is not fencing evidence. It must not
replay the expired authorization or wait for an operator to issue the next one.

Separation of recovery-admin and service-writer authority must
be demonstrated on the chosen Azure account. Broad container write access
alone does not enforce prefix-specific authorization. If tested Azure
conditions cannot enforce it, recovery authorizations must carry a deployment/
operator signature verified against a provisioned trust root unavailable to
service writers; merely uploading unsigned JSON is insufficient authority.
Trust provisioning is a deployment prerequisite, not a signing or approval step
that a human must perform during an incident.

#### Activation observation

`Store.CheckActivation` in `service/catalog`, outside the `Catalog` and
`Repository` interfaces, is a read-only catalog observation for an activation
check: that the current catalog is still in a generation exactly as that
generation was first activated, and that its signed authorization is valid now.
Its only caller is the private, caller-driven
[ownership activator](#ownership-activation) in `service/cluster`, which nothing
outside tests constructs; it is not wired into the runtime.

`Store.CheckActivationMembers`, also outside the interfaces, makes exactly the
same observation through one shared private implementation, with the same
arguments, reads, checks, errors and single Store operation, and returns the
generation's signed bootstrap voters instead of the activation snapshot. Its
only caller is the private, caller-driven
[bootstrap consistency check](#bootstrap-consistency-check) in
`service/cluster`, through a private interface; nothing outside tests
constructs that check, so the observation has no production caller. It is a
catalog input that a future cluster authority check needs, not that check: the
production generation authority, quorum and incumbency checks it would feed,
and the `Manager` that would run them, remain unimplemented.

- Its arguments are the expected generation, the reference to that generation's
  content-addressed record and the ID of the snapshot that first activated it:
  the genesis snapshot of a genesis generation, or the ownership-only snapshot
  that published a recovery. A nil generation or snapshot ID, or a record
  reference not at its generation's canonical record location for its digest,
  is a permanent InvalidArgument before any I/O. The reference's size is not
  compared.
- It authenticates the current pointer and its hash-linked ancestry as `Current`
  does, without recording the head in the history frontiers. The current
  generation, generation record and that generation's activation snapshot must
  be exactly the expected ones. Another generation or record, a lost bootstrap's
  snapshot ID, a successor generation, or a later snapshot of the generation
  named as its activation fails with permanent PreconditionFailed; an observed
  generation is never adopted.
- The activation snapshot is the current snapshot when that is the activation,
  and is otherwise read through its authenticated hash-linked reference. The
  current snapshot must hold exactly the activation's table IDs, each with
  exactly its owner there: node, incarnation, replica, endpoint, generation and
  epoch. Later commits of the generation that change only data, ACLs or
  namespace grants keep the activation; a table created, dropped or replaced
  and any owner or epoch change fail permanently. `CheckActivation` returns the
  activation snapshot, never the later current one.
- The generation record and its signed authorization are then read and
  verified afresh, signature included, whatever the Store has cached; that
  result is not cached. `Current` and `At` keep their cached, historical
  authentication, which a generation's expiry does not affect.
- The current pointer is then authenticated a second time and must have its
  original ETag and head. A pointer that moved between the two authentications
  fails with a retryable Conflict-category TemporaryUnavailable error logged at
  warning level; after detecting that move the call never retries, reads the
  pointer again or rebases.
- Last, after those reads, the server time calibrated from the fresh
  authorization read's response and advanced on the local monotonic clock must
  lie certainly and strictly within the authorization's validity window.
  Otherwise the call fails with permanent PreconditionFailed, or with
  TemporaryUnavailable when server time is uncertain, including a sample older
  than the clock policy allows. Missing or invalid referenced evidence is
  CorruptMetadata. A signature verifier's TemporaryUnavailable, Canceled or
  DeadlineExceeded error is returned unchanged, and any other verifier refusal
  is CorruptMetadata. Other read failures keep their classifications, a context
  that ends before success fails, and every failure returns the zero snapshot
  or no voters.
- `CheckActivationMembers` returns every voter of the member set that the
  freshly read and verified generation record binds, which the signed
  authorization covers through the record's member-set digest: the complete,
  nonempty set, including the voters of a genesis without tables and voters
  that own no table. Each `BootstrapMember` carries exactly the record's node,
  incarnation, replica ID, endpoint, Raft endpoint and weight, with no
  normalization and no added state, epoch or ownership. Their order is not
  significant. The voters are projected from that one fresh record into values
  the call alone owns; they never enter the Store's cache, and are not read
  after or apart from the observation's checks.
- The call is one Store operation that takes no lane, gate or lease and writes
  nothing. It neither forms, restores nor joins a quorum, authorizes a process
  or incarnation, stages or activates ownership in Raft, pins data lifetimes
  nor permits a write. The generation, its owners and its authorization can
  change or expire as soon as it returns, so a caller must still establish the
  exact authorized quorum and its own incarnation, check again after activation
  and keep writes closed on any ambiguity, and every publication remains fenced
  by the current-pointer lease and ETag.
- The returned voters are the generation's signed bootstrap set, not its
  current membership: they show neither that a voter is live, reachable or in
  any Raft group, nor that a quorum exists or continues the generation, nor
  that any process possesses a voter's incarnation or is its incumbent. They
  are no instruction to start, join or reconstruct a group, including the same
  generation after its state was lost, no credential to present elsewhere and
  no write permit, and replaying them cannot authorize a later membership
  change. The caller's expectations are checked afresh and never replaced by
  newer identities the call observes.

#### Bootstrap consistency check

`service/cluster` contains a private, caller-driven bootstrap checker, the
first cluster consumer of `Store.CheckActivationMembers`, which it calls
through a private interface that the authenticated Store implements. It is an
input for future generation bootstrap and
[authority checks](#generation-authority-and-nodehost-lifecycle), not those checks:
nothing outside tests constructs it, no `Manager`, recovery, membership or
production runtime calls it, and its runtime integration is unimplemented.

- A checker's required arguments are the expected activation, exactly as
  `CheckActivationMembers` takes it, this process's configured local
  `BootstrapMember`, the catalog and a
  [membership reader](#membership-observation). Construction requires a
  non-nil generation and activation snapshot, a record reference with a
  location, a local voter with a node ID, a canonical lowercase non-nil
  incarnation UUID, a positive replica ID, an endpoint, a Raft endpoint, a
  positive weight and a node ID and endpoints that are valid UTF-8, and both
  dependencies; otherwise it is a permanent InvalidArgument. It makes no call,
  and an all-zero digest is a digest, not absence. The local voter is
  configuration: it has no state or epoch, need own no table, and its weight
  is placement weight, not voting power. That the catalog is the
  authenticated cluster catalog and that the reader's host and shard are the
  expected generation's are the composing caller's preconditions.
- A check requires the caller's deadline and a context that is not done before
  any call. It makes one `CheckActivationMembers` of exactly the expected
  activation, one membership read and a second `CheckActivationMembers` of
  exactly the same activation, in that order and each with the caller's
  context unchanged. It checks the context once each dependency answers
  successfully, before the next request, and again before it succeeds. It
  never retries, coalesces, caches, reuses an earlier answer in place of a
  later one or adopts a different generation, activation or voter.
- Within each signed set, different replica IDs must also have distinct node
  IDs, process incarnations, client endpoints and Raft endpoints, as required
  for bootstrap candidates. Equality is exact within each field; neither
  endpoint is normalized. Agreement among ambiguous observations is refused
  as `PreconditionFailed`, not counted as evidence for distinct voters.
- The first set must contain the configured local voter with all six fields
  exactly equal; otherwise no read is made. The read must report exactly the
  signed voters' replica IDs, each at exactly its signed Raft endpoint,
  compared as a string without parsing or normalization, and no observer,
  witness or removed replica; a nil and an empty map are alike. Its
  configuration change ID, zero included, is opaque and not compared. The
  second set must be the first's complete set, every voter with all six fields
  equal, in any order.
- A set that is empty or has a zero or repeated replica ID is a permanent
  Internal protocol failure and is never collapsed into a smaller set. Any
  mismatch is a permanent PreconditionFailed refusal. The catalog's and the
  reader's errors, including their context failures, are returned with their
  own classifications, and any error ends the check without a further request.
- This strict initial check intentionally refuses any reported configuration
  that differs from the signed initial voters: a voter added, missing, replaced
  or at another Raft address, an observer, a witness and a removal all fail
  it, even where a future quorum-approved [membership](#membership) procedure
  would accept the change that produced it. It compares only the configuration
  that its one read reports: it reads no configuration history and does not
  interpret the configuration change ID, so it cannot show that the membership
  never changed or tell a shard whose membership never changed from one that
  reports exactly the signed configuration again after intervening changes.
- A checker keeps no per-call state, cache, token, active flag or evidence,
  starts nothing and needs no closing. A successful check returns only nil:
  three observations, each at its own moment, agreed with each other and with
  the configured local voter. That is not an atomic fence across the catalog
  and the shard, and not proof that the shard is the generation's, that its
  voters are an authorized, continuing quorum, that any voter is live,
  reachable or caught up, that a transport is authenticated, or that this
  process possesses the local voter's incarnation or is its incumbent. It is
  no instruction to start, join or reconstruct a group, including the same
  generation after its state was lost, no credential, no permission to
  activate and no write permit. The checker proposes nothing, changes no
  membership, writes nothing to the catalog or Blob and starts, stops or
  configures no NodeHost.
- Its portable tests run it over a fake catalog and the real membership reader
  through a fake host. `TestBootstrapStore` composes it with the real reader
  through a fake host and the real `catalog.Store` over the strict private
  publication fixture: an empty genesis, a recovered three-voter generation
  whose configured local voter owns no table, a local-voter and a Raft-address
  mismatch, and a successor recovery and the signer's key withdrawn from trust
  before the second observation. None is a `Manager` contract.
- The Linux-only `TestOwnershipRuntime` composes it with the real reader bound
  to the real Dragonboat NodeHost of each check's local voter and that test's
  shard, and with the real `catalog.Store` over the same fixture, through a
  private, sequential forwarding tracer that records the order of the calls.
  Each configured local voter is copied with all six fields from the member
  that the fixture signed, not from the Store's answer, and each check is made
  once with a fresh deadline. With all three voters live and the fresh
  generation's shard inactive, node-a's exact voter, which owns both tables,
  and node-c's, which owns none, each pass with an observation, one read and a
  second observation, and a copy of node-a's with only another incarnation is
  refused after the first observation, with no read. Once the
  [activator](#ownership-activation) has activated the generation, node-c's
  voter passes again; once the [publisher](#ownership-publication) has moved
  both tables, its check of the same expected activation is refused at the
  first observation, with no read. After each check, full-state reads through
  every replica find the owners and state it started with, and every adapter's
  counts of applied updates and recovered snapshot images, the current pointer
  and the catalog are unchanged; snapshot saves are not counted. Every check
  precedes the test's NodeHost stops, so its later two-voter and one-live-voter
  controls exercise the admitter and the publisher, not the checker. No check
  is made across a stop, a restart or a membership change, with an ambiguous
  result, after the authorization expires or after a key withdrawal; the
  signer and members are trusted fixture inputs, and a passing check there is
  still only the observation above. That composition passed once on
  linux/arm64, in its first Linux run, with the rest of the runtime gate, from
  source whose Go and build inputs are byte-identical to the source at the time this Linux run was recorded,
  apart from the later [disk reservation ledger](#disk-reservation-ledger) and
  [staging file owner](#staging-file-owner) packages and their `Makefile` and
  `blueprint.json` entries and the later cache ownership model, private cache
  entry, Flight runtime probe, private cache fetch, private handle budget and
  private cache entry index and their `Makefile` entries, which that gate
  neither builds nor runs.
  When that was recorded, only documentation evidence prose had changed since
  the run; the later, proposed
  [generation authority and NodeHost lifecycle](#generation-authority-and-nodehost-lifecycle)
  contract changed documentation only, not this check. That one pass is the
  checker's only real-Dragonboat runtime evidence: it establishes
  no failure rate, darwin and linux/amd64 have none, and the checker has no
  Azure or production-provider evidence.

### Generation authority and NodeHost lifecycle

This is a proposed contract, checked only against the pinned SDK's source; none
of it is implemented. No generation authority provider, authenticated Raft
transport, NodeHost owner or start, join or restart path exists, `Manager`
remains a placeholder, and the existing bootstrap check, ownership activation
and observations above keep exactly their stated contracts. Within their stated
initial scope, their successes are necessary inputs, never credentials, permits
or authority, and an injected dependency that returns nil or true is not a
provider. Every start, join, activation, membership change and write admission
that relies on this contract stays closed until the
[generation authority and NodeHost lifecycle gate](PLAN.md#generation-authority-and-nodehost-lifecycle-gate)
passes for an actual provider, transport and NodeHost owner.

A future `Manager` establishes five facts, each from its own evidence; none
implies another:

1. **Catalog authority.** The authenticated current catalog lineage, the exact
   expected generation and its record, the activation identity, a currently
   valid authorization and its authorized initial members, as the
   [activation observation](#activation-observation) reads them. They name a
   generation; they bind no running process to it.
2. **Generation binding.** A proven binding of that generation to the running
   SDK namespace, the transport's peers, the members and the local process.
   Dragonboat's `DeploymentID`, shard and replica numbers, `NodeHost.ID()`,
   NodeHost directories, Raft addresses, possession of a certificate that the
   configured CA trusts and local directory locks are not substitutes; the
   [assessment](#pinned-sdk-assessment) below shows what each is.
3. **Continuing membership and incumbency.** Authorization of the shard's
   current membership, and proof that this process is the incumbent of its
   member's incarnation. Current membership may legitimately differ from the
   signed bootstrap voters after a quorum-approved [membership](#membership)
   change. The strict [bootstrap check](#bootstrap-consistency-check)
   intentionally refuses that difference: it is an initial check, not an
   ongoing authority check after membership or ownership changes. Bootstrap
   voters are not current members, and node names, endpoints and certificates
   are not incarnations
   ([incarnation fencing](#incarnation-and-staggered-bootstrap-fencing)).
4. **Live quorum.** A quorum-dependent operation completed under that binding,
   such as a linearizable read or a committed proposal. A leader callback or
   report, the size of a membership map, local LogDB metadata and a timeout's
   diagnosis are not.
5. **Activation and the final fence.** A successful
   [initial activation](#ownership-activation) establishes only its catalog
   provenance. Later membership changes and ownership publications need their
   own evidence, and every publication still passes the catalog's final lease,
   ETag, generation and epoch fence
   ([write admission](#write-admission-and-commit)). No cached ready or
   authorized flag replaces per-operation evidence or that fence.

A startup declares exactly one of two disjoint intents, and only that intent's
evidence admits it. An intent is a logical permission that its evidence
establishes, not a Dragonboat [start mode](#pinned-sdk-assessment): no SDK
mode, argument or local bootstrap marker grants or implies one, and any
`StartCluster` mode and arguments follow from the admitted intent's evidence,
never the reverse. Neither intent has a real producer yet:

- **Formation.** A genuinely new group for an empty catalog's exactly
  authorized genesis or for an authorized successor, as the
  [generation recovery protocol](#generation-recovery-protocol) specifies,
  forms a quorum of exactly the authorized members and stays non-writing
  through formation, catalog publication and post-CAS validation. Every
  successor startup, including recovery after majority-state loss or total
  restart, declares Formation; no removal by the old, possibly unavailable
  quorum precedes it, and that protocol fences the old quorum's later commits.
  Missing: the deployment's authorization producer and the binding and
  exclusive incarnation of facts 2 and 3.
- **Join.** Only a fresh member that a surviving authorized quorum of the
  catalog's current generation admits through [membership](#membership)
  coordination. Signed or static voters never re-create an existing
  generation's group: rebootstrapping the same generation from disk or
  configuration after its state was lost is not continuity of a surviving
  quorum. Missing: the membership coordination that admits it and the binding
  and exclusive incarnation of facts 2 and 3.

Neither intent becomes the other by fallback. A refused or unresolved Join is
reported, never retried as Formation: recovery from lost state or an
unavailable quorum needs a separately declared Formation with its own successor
authorization, which neither a leader's timeout nor a partition supplies by
itself. A delayed Formation authorized for `G -> H` that finds that exact `H`
already active stops forming: after validating `H`'s exact committed proposal,
its member may proceed only as a separately declared Join of a surviving
authorized `H` group, with Join's evidence, as
[staggered-bootstrap fencing](#incarnation-and-staggered-bootstrap-fencing)
permits, never as a second `H` quorum.

Every process start, a restart included, is a new process incarnation with a
new replica ID and fresh disposable state under one of these two intents, not
a third. When a restarted process joins, the surviving quorum removes its old
incarnation and admits the new one, as [membership](#membership) specifies;
when it is a successor member, the successor authorization names its new
incarnation instead. Dragonboat's restart mode, which resumes a replica from
its local LogDB, is not that operation and never carries an Iceflow
incarnation across processes.

Within its declared intent, state loss, stale, revoked or uncertain authority,
changed expectations, an unavailable quorum, cancellation and ambiguous
outcomes keep admission closed. State loss, stale, revoked or uncertain
authority and changed expectations refuse the startup, while an unavailable
quorum alone is neither a terminal refusal nor a recovery mandate.
Cancellation stops the startup's further steps, but neither it nor ambiguity
shows that an issued operation did not commit: an ambiguous outcome is never
turned into an abort and follows its own resolution protocol, as the
[generation recovery protocol](#generation-recovery-protocol) resolves an
ambiguous generation CAS from durable identity and history. None permits
adopting an observed generation, falling back silently to the SDK's insecure
transport, replaying a start or recovery generically, forming a second quorum
of one generation, or automatically deleting a failed start's local Raft state
to retry it. Removing a dead incarnation's directories under
[local temporary storage](#local-temporary-storage) is cleanup, never a
recovery or admission step.

NodeHost lifecycle:

- One explicit owner creates, holds and stops each NodeHost. The
  [Raft client](#raft-ownership-adapter), the
  [membership reader](#membership-observation) and every other borrower never
  stop, restart or reconfigure it.
- Required arguments, configuration, the declared intent's authority evidence
  and resource reservations, including the shared disposable-disk budget, are
  validated and reserved before `NewNodeHost`, which has side effects.
- Shutdown closes admission first, then quiesces in a declared order: no new
  proposal, read or membership request; in-flight work joined; ambiguous
  outcomes left to their own resolution protocols, never turned into aborts,
  as [service initialization](#service-initialization) requires. Exactly one
  `Stop` follows, and the NodeHost's directories are disposed of only after
  `Stop` has returned.
- The pinned SDK bounds neither `Stop` nor connection setup by a caller's
  context, so the owner promises neither. A passed deadline or a returned
  wrapper does not show that SDK work stopped, and no detached or untracked
  timeout goroutine is a remedy. A `Stop` that outlasts the shutdown budget
  leaves its directories undisposed when the process exits; they are
  disposable and never reused.
- The SDK panics listed below are process failures, as is a nil NodeHost
  returned with a nil error. The owner prevents their preconditions and never
  recovers one into a routine refusal or keeps using that NodeHost.
- Full-service composition constructs the [disk reservation ledger](#disk-reservation-ledger)
  and passes it to the cache, whose disk tier uses the [staging file owner](#staging-file-owner).
  It does not pass that ledger to the cluster. `NewArgs.RaftBytes` checks configuration
  feasibility; it does not reserve WAL or snapshot space or enforce a combined disk limit.

The proposed owner must also handle shutdown **during construction**, before
there is a NodeHost to stop. Closing admission and handing a successfully
constructed host to borrowers must be mutually exclusive decisions. If close
wins while `NewNodeHost` is in flight, it prevents handoff and any subsequent
`StartCluster`; it does not abandon the constructor. Its eventual non-nil
successful result belongs to the owner for the single `Stop`, never to the
canceled caller. If handoff wins, shutdown joins all admitted borrowers before
`Stop`. In either ordering a waiter's deadline releases only that waiter, not
the owner's reservation or directory. The acceptance schedule must hold the
constructor across close, expire one waiter, then release the constructor and
observe zero shard starts, one host stop and disposal only after that stop returns.
This tests ownership of a side effect, not authority to construct a host.

An implementation follows the
[Go design methodology](PLAN.md#go-design-methodology): the generated service
`context`, `errors` and `init`; typed errors classified at creation, with
Dragonboat's sentinel errors matched by identity, never by message text; a
called required-args `validate()` before any side effect, and value-threaded
options only for a real optional setting; owned, immutable inputs; the close
order above; base pools and `Group`, with parked waits outside `Limited` slots
and shutdown and control work given capacity independent of request work; and
`sizes` units for byte budgets. Iceflow's pinned versions and stricter protocol
and option rules prevail over broader external guidance. This contract adds no
Go declaration.

#### Pinned SDK assessment

This assessment inspects the source of `github.com/lni/dragonboat/v3` v3.3.8
and `github.com/lni/goutils` v1.3.0, the versions the root module resolves,
whose module archive hashes match the root `go.sum`. Each item separates the
SDK's documented API from inspected implementation detail. No TLS handshake,
process, partition, timing or shutdown experiment was run and no runtime test
was added for it, so no item is a runtime result.

- **Construction is not validation.** [`NewNodeHost`][v338-newnodehost]
  validates and prepares its configuration, then, before any shard starts,
  [creates and locks][v338-envdirs] its NodeHost directories,
  [creates or checks][v338-createlogdb] LogDB and its flag files, loads or
  creates the NodeHost ID and starts workers and the transport's listener. It
  reads no Iceflow authority. Its inspected error returns from LogDB, NodeHost
  ID, node registry and transport creation call `Stop` on the partial host
  first. A deferred recovery, installed just before LogDB creation, calls
  `Stop` on a later panic and then re-panics only a recovered error value; for
  any other recovered value, it returns a nil NodeHost and a nil error. That
  `Stop` is the one described next, which can itself panic or wait without a
  deadline, so construction failure carries no general or bounded cleanup or
  cancellation guarantee.
- **`Stop` is single-use and takes no deadline.** [`Stop`][v338-stop] takes no
  context and returns no error. It panics if called twice, or if LogDB or a
  directory lock fails to close, and neither its documentation nor its body
  bounds its duration. [`StopCluster` and `StopNode`][v338-stopcluster] are
  documented as not removing membership and return `ErrClosed` after `Stop`.
- **Start modes trust their caller.** [`StartCluster`][v338-startcluster]
  documents three modes: a new group (`join` false, every initial member), a
  join (`join` true, no members, the replica already added as a member) and a
  restart (`join` false, no members). [`bootstrapCluster`][v338-bootstrap]
  saves or compares local LogDB bootstrap information against those arguments
  alone, as a local marker. No mode reads catalog authority, a generation or
  any approval. [`startCluster`][v338-startclusterimpl] returns errors only for
  an invalid target, a closed host, an already loaded shard, invalid or
  mismatched cluster settings and a replica whose directory is marked removed;
  a restart without saved bootstrap information reaches
  `ErrClusterNotBootstrapped`, on which it panics, as it does on other
  bootstrap, snapshot-directory and node-creation failures.
- **Local markers stay local.** [`HasNodeInfo`][v338-hasnodeinfo] reports only
  whether local LogDB holds bootstrap information; it is false after `Stop`
  and panics on other read failures. [`NodeHost.ID()`][v338-id], documented
  as identifying the host for its whole life cycle, is
  [read from or created as][v338-loadid] `NODEHOST.ID` in the NodeHost
  directory, so it persists with that directory and with any copy of it. For
  an existing directory, the flag-file [check][v338-check] refuses a hostname
  or `DeploymentID` that differs from a recorded nonempty or nonzero one and a
  changed [`AddressByNodeHostID`][v338-addressbynhid] setting, but a changed
  Raft address only while `AddressByNodeHostID` is false. With it true, the SDK
  documents and supports a `RaftAddress` that changes across restarts, with
  NodeHost IDs as targets. Either way the check is local consistency, not
  authority or incumbency, and it relaxes none of Iceflow's own
  fresh-incarnation, disposable-directory or authority requirements.
  [`RemoveData` and `SyncRemoveData`][v338-removedata] are
  documented to corrupt a shard if used for a replica that is still a member.
- **`DeploymentID` is a packet namespace.** [`DeploymentID`][v338-deploymentid]
  is documented as a `uint64` that keeps misconfigured NodeHosts of different
  deployments from exchanging messages, with every host left at zero sharing
  one default, and received [message batches][v338-handlerequest] and
  [snapshot chunks][v338-chunkadd] carrying another value are dropped. It is
  an unauthenticated scalar, not an authenticated generation identity, and no
  lossy mapping of a generation UUID onto it is authority.
- **Built-in mutual TLS authenticates peers under CA trust, not members.** With
  [`MutualTLS`][v338-mutualtls] false the SDK documents insecure
  communication. With it true, the [server][v338-servertls]
  [requires a client certificate][gu130-servertls] that verifies against the
  configured CA, and the [client][v338-clienttls]
  [verifies the server's certificate][gu130-clienttls] against that CA and the
  target address's host; the standard library's ordinary validity, chain,
  key-usage and key-possession checks still apply, so an expired or unsuitable
  certificate does not pass. The [handlers][v338-handlers] that receive a
  message batch or snapshot chunk get no verified peer identity; the receiver
  [records each batch's self-reported source address][v338-handlerequest].
  That CA-based peer authentication, target-host verification included, is not
  Iceflow authorization: it binds no certificate to the exact member tuple,
  generation, an exclusive incarnation or quorum continuity.
- **`Expert.TransportFactory` is a seam.** The pinned
  [`ExpertConfig.TransportFactory`][v338-expert] and
  [`TransportFactory`][v338-factory] interface let an expert configuration
  [replace the transport][v338-create], whose `Validate` then also replaces
  the default Raft address [validation][v338-validators] and, unless targets
  are NodeHost IDs, the default target validation. Its `raftio` types are
  [documented][v338-raftio] as outside Dragonboat's public API and open to
  breaking change in minor releases. It is this version's extension point, not
  an implemented identity binding or a stable cross-version interface. Whether
  a transport built on it can bind peers to members, generations and
  incarnations is an open gate that the default transport's limits do not
  settle.
- **Dialing ignores the caller's context.** The default TCP transport's
  [`getConnection`][v338-getconnection], marked by its authors as ignoring its
  context, dials and completes its TLS handshake under the SDK's own
  deadlines. A canceled outer request therefore does not show that producer
  I/O stopped.
- **Bracketed IPv6 targets fail the TLS client.** With otherwise valid TLS
  files, the client takes its server name from goutils
  [`netutil.GetHost`][gu130-gethost], which splits the target at every colon
  and requires exactly two parts, so a bracketed IPv6 target such as
  `[2001:db8::1]:7000` is refused before any handshake. Iceflow's
  [configuration](#deployment-files-and-startup-loading-implementation-draft)
  accepts bracketed IPv6 Raft endpoints. This is a source-inspected
  compatibility constraint, not a handshake result, and signed endpoints and
  configuration parsing are not rewritten to hide it: a provider refuses such
  an endpoint before any side effect or supplies a transport that carries it.
  The default address validator delegates to goutils
  `stringutil.IsValidAddress`, which is outside the captured sources; whether
  it accepts a bracketed IPv6 address is unassessed here.

The deployment and provider choices that remain open are the authorization
and peer-credential issuers the deployment trusts, the transport and the peer
identity it verifies, how one live process holds an incarnation exclusively,
voting count and failure domains, carrying bracketed IPv6 Raft endpoints, and
the shutdown policy for a `Stop` without a deadline;
[open questions](PLAN.md#open-questions) tracks them.

The gate's evidence pairs each supported success with one-fault refusals for
the selected provider, transport and NodeHost owner: a foreign generation or
namespace, a wrong member or incarnation, a duplicate or revived identity,
stale authorization, missing or changed local state, a join without prior
quorum approval, a refused join retried as formation, loss of a surviving
quorum, competing and delayed bootstraps, cancellation during startup, partial
failure, shutdown racing in-flight operations and failure after the generation
CAS. Evidence for an ambiguous generation CAS shows it resolved from durable
identity and history, with writes closed until it resolves, rather than refused
or turned into an abort. Proof of credential and identity binding is separate
from Raft membership and liveness schedules and from catalog-fencing schedules,
and real-process, partition and live-Azure evidence is reported apart from
in-process fixtures. The bounded cluster model assumes an authentic
authorization verifier and one live process per identity, and the existing
runtime tests configure NodeHosts with a fixed `DeploymentID` and without
mutual TLS from trusted fixture inputs; neither is evidence for this gate.

[v338-newnodehost]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L305-L384
[v338-envdirs]: https://github.com/lni/dragonboat/blob/v3.3.8/internal/server/environment.go#L162-L259
[v338-createlogdb]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L1698-L1739
[v338-stop]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L409-L458
[v338-stopcluster]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L529-L552
[v338-startcluster]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L460-L501
[v338-bootstrap]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L1525-L1566
[v338-startclusterimpl]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L1568-L1654
[v338-hasnodeinfo]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L1398-L1413
[v338-id]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L399-L407
[v338-loadid]: https://github.com/lni/dragonboat/blob/v3.3.8/internal/server/environment.go#L206-L225
[v338-check]: https://github.com/lni/dragonboat/blob/v3.3.8/internal/server/environment.go#L349-L406
[v338-addressbynhid]: https://github.com/lni/dragonboat/blob/v3.3.8/config/config.go#L269-L288
[v338-removedata]: https://github.com/lni/dragonboat/blob/v3.3.8/nodehost.go#L1312-L1377
[v338-deploymentid]: https://github.com/lni/dragonboat/blob/v3.3.8/config/config.go#L226-L239
[v338-handlerequest]: https://github.com/lni/dragonboat/blob/v3.3.8/internal/transport/transport.go#L308-L331
[v338-chunkadd]: https://github.com/lni/dragonboat/blob/v3.3.8/internal/transport/chunk.go#L102-L115
[v338-mutualtls]: https://github.com/lni/dragonboat/blob/v3.3.8/config/config.go#L297-L311
[v338-servertls]: https://github.com/lni/dragonboat/blob/v3.3.8/config/config.go#L657-L664
[v338-clienttls]: https://github.com/lni/dragonboat/blob/v3.3.8/config/config.go#L666-L686
[gu130-servertls]: https://github.com/lni/goutils/blob/v1.3.0/netutil/tls.go#L37-L60
[gu130-clienttls]: https://github.com/lni/goutils/blob/v1.3.0/netutil/tls.go#L62-L85
[v338-handlers]: https://github.com/lni/dragonboat/blob/v3.3.8/raftio/transport.go#L36-L48
[v338-expert]: https://github.com/lni/dragonboat/blob/v3.3.8/config/config.go#L889-L900
[v338-factory]: https://github.com/lni/dragonboat/blob/v3.3.8/config/config.go#L473-L484
[v338-create]: https://github.com/lni/dragonboat/blob/v3.3.8/internal/transport/transport.go#L543-L555
[v338-validators]: https://github.com/lni/dragonboat/blob/v3.3.8/config/config.go#L696-L714
[v338-raftio]: https://github.com/lni/dragonboat/blob/v3.3.8/raftio/transport.go#L24-L27
[v338-getconnection]: https://github.com/lni/dragonboat/blob/v3.3.8/internal/transport/tcp.go#L591-L621
[gu130-gethost]: https://github.com/lni/goutils/blob/v1.3.0/netutil/tls.go#L26-L35

### Assignment

The leader computes desired owners using weighted rendezvous hashing over
active, non-draining nodes. Inputs are table identity, cluster generation, node
identity, and configured node weight. Deterministic assignment minimizes table
movement when membership changes. The nodes are the quorum-approved membership
current at the Raft log position where the resulting proposal applies;
membership changes are serialized in that log with ownership proposals and
activations.

Ownership transition has two replicated states:

- `active`: the owner currently published in the Blob catalog.
- `pending`: the next assignment agreed through Raft but not yet published.

The transition protocol is:

1. Read the current catalog view as the preflight basis, plan the pending
   assignments on it, and propose them through Dragonboat under the next
   proposal revision.
2. The Raft leader enters the global publication lane, registers exactly that
   basis, and builds one ownership-only catalog transaction. The proposal is
   never rebased: if the basis is no longer current, it does not silently become
   a proposal on the newer snapshot.
3. Publish new owners/incarnations and incremented epochs in the same generation
   through the common lease/ETag protocol. A proposal revision has at most one
   publication attempt.
4. Propose activation with the expected proposal and the committed publication
   snapshot itself, read by ID.
5. New owners accept writes only after activation.

If the leader fails after step 3, its successor reads the publication by ID,
verifies that it is the pending proposal's own committed attempt, and proposes
the missing activation with that proposal. An ambiguous attempt leaves the
proposal pending; it is never retried under a new revision. After either
terminal negative outcome, Uncommitted or Conflicted, the leader first rejects
the proposal. A new bounded attempt then reloads the catalog, preserves
intervening data/ACL changes, and plans and proposes the ownership update under
a new revision. This is fresh execution, not rebasing a prepared proposal.

Old owners may finish computation but cannot publish after step 3: their base
ETag is stale, and their generation/epoch no longer matches the current catalog.

#### Placement version 1

Placement is versioned because every replica and successive leader must compute
it identically. In version 1 each ACTIVE member bids `-log2(U)/weight` for a
table and the least bid wins; equal bids go to the lower node ID in byte order.
In the ideal continuous race, with exact real `U` and logarithms, this is the
standard exponential race, in which a member wins a table with probability
exactly proportional to its weight; version 1's finite grid of `U` and Q48
logarithm approximate those probabilities. Minimal movement is exact: adding,
removing, draining or reweighting one member moves only tables that member gains
or loses. JOINING, DRAINING and REMOVED members are ineligible, and an
unspecified or unknown state is invalid. Weights are positive `uint32` values,
including `2^32-1`, at constant cost.

`U` is `h/2^64`, where `h` is the first 8 bytes, read big-endian, of SHA-256
over `iceflow/cluster/placement/v1` and a zero byte, the generation's 16 UUID
bytes, the table ID's 16 UUID bytes, the node ID's byte length as a big-endian
`uint64` and the node ID's bytes, with the low bit of `h` set. `U` is thus the
midpoint of one of `2^63` equal cells of (0, 1). Endpoints, incarnations, replica
IDs, member order and configured owner generations or epochs are not inputs, so
replacing a process or moving an endpoint relocates no other node's tables.

`-log2(U)` is computed without floating point in Q48 fixed point, a value in
[1, `2^54`]: the integer part, then 48 fraction bits from 48 squarings of a Q1.63
mantissa with 128-bit products. Truncation makes each score the real Q48 value's
ceiling or one more, the latter only when the real value lies within `2^-14`
below an integer. Bids are compared exactly, as 128-bit cross products of score
and weight. Nearly tied bids may therefore rank differently than real logarithms
would, but identically on every replica. Changing the hashed fields, precision or
comparison requires a new placement version.

#### Ownership core

`service/cluster` contains, as private code, the deterministic core that its
[Raft ownership adapter](#raft-ownership-adapter) applies. It has no I/O,
clock, randomness, quorum flag or authority verifier, its decisions never
depend on caller cancellation, and it grants no write permit. A transition
either succeeds or changes nothing. A malformed input is a permanent
invalid-argument error, a transition that does not match the state is a
permanent precondition failure, and one the state cannot take yet is a
retryable precondition failure.

- Construction, startup members and catalog UUIDs activate nothing. Ownership
  starts only with an explicit activation from the snapshot that activated the
  generation. Repeating that activation before any proposal activates does
  nothing; any other activation of active ownership is refused.
- Active owners and at most one pending proposal are kept apart by table ID,
  and each table has its own epoch. A placed owner that differs from the active
  one in node, incarnation, replica or endpoint gets that table's next epoch, so
  even an endpoint-only move satisfies catalog reassignment's strictly higher
  epoch; an epoch of `2^64-1` cannot advance. Unchanged owners keep their epochs.
- A proposal binds the current catalog view it was planned on: the snapshot's
  ID, sequence, parent, generation and generation record, the pointer's record
  reference and every table's owner, which must equal the active ownership. A
  view whose snapshot is not its pointer's is invalid. The basis may follow data
  or ACL commits after the activation anchor. Planning and direct proposals check
  the same basis shape, so a missing ID, record or parent, a self-parent, or the
  anchor's ID with other metadata is refused before any state changes.
  References are compared by location and digest; a runtime size is dropped.
- Each accepted proposal has a replicated revision, exactly one more than the
  last revision accepted. That high-water mark never decreases, even when a
  proposal is rejected or activated, so a replayed or delayed command for a
  retired proposal can neither recreate nor discard a pending proposal, and a
  fresh re-plan with identical content gets a new revision. Proposing the
  pending proposal again, revision included, does nothing; a different proposal
  is refused while one is pending. Exhausting 64-bit revisions is a permanent
  error. A revision is not a catalog sequence, epoch or grant.
- Activation names the expected pending proposal, revision included, and
  requires the committed publication itself: the basis's direct child by parent
  ID, parent record reference and sequence, in the same generation and
  generation record, with exactly the basis's owners changed by the proposal.
  Commits after the publication do not matter. Repeating the latest activation
  with its revision does nothing and keeps any newer pending proposal; replaying
  an older activation neither rolls ownership back nor revives a superseded
  proposal.
- Only a terminal Uncommitted outcome, or a Conflicted one naming a current
  snapshot other than the basis and the activation anchor, discards the exact
  pending proposal, revision included. Cancellation, timeouts and Indeterminate
  outcomes cannot.
- The local owner check matches node, incarnation, replica, generation and the
  table's own epoch; the endpoint only routes. A table without an owner is not
  at epoch zero.

Local planning and the admitter's fresh observations check that the head names the anchor as its parent exactly
when it is one sequence ahead. Admission and recheck refuse a head older than or forked at the anchor, even
if the bracketed lookup returned the expected anchor and the written tables still have their expected owners.
This can rule out a contradictory parent link, not establish ancestry. It does not change version-one log replay.
The core trusts its inputs' provenance. Before submitting a transition,
whatever proposes it must establish that the generation's authenticated
record names the group's quorum-approved membership and that the transition
commits through that group's log; that the members given to planning are that
membership as of the log position where the proposal applies; that each
snapshot was read through the authenticated catalog and a planning view's
pointer was current when read; that
an initial activation names the generation's activation snapshot and no
ownership changed after it; that a basis descends from the active anchor, which
sequence order only sanity-checks; that the publication registered exactly that
basis; and that an activation's publication or a rejection's outcome is the
committed publication or terminal resolution of the proposal's own, single
publication attempt. Equal revisions do not prove that association, which the
core does not bind. The [ownership publisher](#ownership-publication)
establishes the catalog conditions for the proposals, activations and rejections
it submits, and the [ownership activator](#ownership-activation) the catalog
conditions for the initial activation it submits; the generation, quorum,
membership and process-incarnation conditions remain their callers' and the
future integration's. The adapter's Raft snapshots retain
the revision high-water mark and the activated revision. The core supports a
fixed table set only. It refuses a basis whose table IDs differ from the active ones, as after a create,
drop or recreated name, until table lifecycle, catalog reconciliation and
generation recovery exist.

#### Raft ownership adapter

`service/cluster` also contains a private adapter that applies one generation's
ownership transitions through the core as Dragonboat's regular in-memory
`IStateMachine`, and a private single-shot client that proposes its commands
and reads its complete state through a NodeHost. They are mechanics only:
nothing outside tests constructs them yet, they trust commands' provenance as
the core does, and they themselves publish, admit, fence, redirect and recover
nothing; the [ownership publisher](#ownership-publication),
[ownership activator](#ownership-activation) and
[ownership admitter](#ownership-admission) drive the client.

- An adapter is bound to one nonzero generation and starts inactive. Its log
  entries are version-one `iceflow.raft.Command` messages naming that
  generation and one operation: generation activation, a proposal, activation
  of the pending proposal, or its rejection by a terminal Uncommitted or
  Conflicted outcome. Activation and publication evidence is a compact
  projection of a catalog snapshot's identity, parent, sequence, generation
  record and table owners, in increasing table UUID order. It is not an
  authenticated catalog read, and runtime reference sizes are not encoded.
- Each entry is strictly decoded and applied to a detached copy of the state,
  whose complete snapshot must encode within the codec's ceilings before it
  replaces the state. A malformed, oversized, wrong-generation or refused
  command, or one whose result could not be snapshotted, is an application
  rejection that changes nothing and does not halt the replica. The result's
  value is a protobuf status, APPLIED or REJECTED; a rejection's data is the
  `iceflow.ErrorDetail` of its classification and permanence, without
  diagnostics. Any other status, applied data, or a missing or malformed detail
  is a protocol failure, never success.
- Decisions depend only on the log: no clock, randomness, local budget or
  cancellation. The codec's fixed version-one ceilings are 64 MiB per encoding,
  100,000 message occurrences, 64 MiB of strings and 16 levels of nesting,
  charged per wire occurrence before unmarshaling allocates; unknown fields and
  wrong wire types are refused at every depth. They are not deployment quotas or
  heap or disk accounting.
- Lookup answers two private queries. An owner query returns a table's active
  owner, never a pending one. A state query returns the complete state, pending
  proposal and revisions included, as an immutable view of the adapter's
  canonical snapshot bytes, which are never modified once encoded; a later
  update replaces them rather than changing them, so Lookup neither copies nor
  encodes under the state machine's read lock. An inactive state is a valid
  snapshot, not active ownership. Only a read through `NodeHost.SyncRead` is
  linearizable, and even that is not a write permit.
- A snapshot is a versioned `iceflow.raft.Snapshot` whose one required,
  length-delimited `State` holds the generation, the active anchor and owners,
  the pending proposal, the revision high-water mark and the activated
  revision. Inactive ownership differs from an activated empty catalog, and no
  proper prefix of a saved snapshot decodes, so truncation cannot silently
  forget retired revisions. Saving writes no external files. Recovery reads at
  most 64 MiB plus one byte, refuses external files, another generation and any
  state the core cannot reach, and replaces the state only after validating all
  of it. A stopped save or recovery returns Dragonboat's own stop error.
  Dragonboat's checks are these disposable files' only integrity layer, and
  restoring one within a generation is not process revival or generation
  recovery.
- The client is bound to a NodeHost it neither owns nor starts or stops, a
  nonzero shard and a nonzero generation; that binding is routing, not
  authority. Each call requires the caller's deadline and passes the caller's
  context to Dragonboat unchanged, with no default timeout. A proposal takes
  encoded `Command` bytes, refuses more than 64 MiB before copying them and
  decodes its own copy as the adapter will, so a malformed, oversized or
  wrong-generation command, a missing deadline or a done context makes no
  NodeHost call. That validates encoding and routing, not acceptance. It then
  takes the NodeHost's no-op session and makes exactly one `SyncPropose` of its
  copy, decoding the adapter's result. A state read makes exactly one
  `SyncRead` of the state query, checks the snapshot's size before copying it
  and decodes the copy into a detached core that the caller owns and may plan
  on or change without affecting the adapter or another read; an unexpected
  result type, an oversized or invalid snapshot, another generation or a state
  the core cannot reach is a permanent internal protocol failure that returns
  no state. Nothing is cached, retried, coalesced or served by a local Lookup.
- A result returned without an error is the outcome, even if the caller
  cancels afterward; an error is a failure whatever result accompanies it.
  Dragonboat's cancellation and deadline errors keep their request
  classifications; the errors it reports as temporary, including a timeout
  before the deadline, and a shard the NodeHost does not run are retryable
  temporary unavailability, not quorum loss; any other error is a permanent
  internal failure. The Dragonboat error stays the cause. No
  error shows that a proposal was not applied, and a retryable one is not
  permission to propose again: the caller must first learn the replicated
  state, as a state read does. Neither a committed command nor a read is a
  publication or write permit.
- Because the client names `dragonboat.NodeHost` and its errors, every binary
  that links `service/cluster`, including `iceflowd`, links Dragonboat's
  NodeHost package and Pebble. When such a binary starts, Dragonboat v3.3.8
  reads optional `dragonboat-hard-settings.json` and
  `dragonboat-soft-settings.json` from the working directory and panics on an
  unreadable or malformed one; no Iceflow setting governs this yet.

#### Ownership activation

A private, caller-driven activator in `service/cluster` replicates a
generation's initial table ownership into the generation's ownership shard from
the catalog's own evidence, through the
[activation observation](#activation-observation) and the Raft client. No
production code constructs it, `Manager` does not call it, and generation
bootstrap, recovery and the runtime do not use it.

- An activator is constructed with the expected activation, which is
  `CheckActivation`'s arguments: the generation, the reference to its record
  and the ID of the snapshot that activated it. It also takes the catalog and
  that generation's Raft client. Each is required. A nil generation or snapshot
  ID, a record reference without a location, a missing dependency and a client
  of another generation are a permanent InvalidArgument error. Construction
  reads nothing; whether the reference is canonical remains the catalog's
  check. A record digest of all zeros is compared, not taken as absent, and
  the reference's size is not compared. The activator keeps references to the
  caller's catalog and Raft client, whose lifetimes stay the caller's, but owns
  no host, timer, lock, goroutine, flag or cache, and may be used concurrently.
- A step requires the caller's deadline and makes, in order: one
  `CheckActivation` of the expected activation; one linearizable state read; at
  most one generation activation proposal; and a second `CheckActivation` of
  the same expected activation. The first check's snapshot must be exactly the
  expected generation, snapshot ID and generation record, and is never adopted
  in place of the expected activation. Nothing is retried, coalesced or cached.
- The read's detached core must accept the first check's evidence as the
  core's initial activation does: an inactive state of the generation, or an
  active one holding exactly that activation's anchor and owners with no
  proposal activated since. Any other active state is refused and never rolled
  back. Only an inactive read leads to a proposal, the version-one `Command`
  of the first check's evidence. A read that already found the exact
  activation leads to no proposal, so that state's pending proposal and
  revision high-water mark stay as they are; an
  identical activation applied by a racing caller makes the proposal a no-op.
- After the acknowledged proposal or the exact active read, the second check
  must return the first's evidence: the same snapshot identity, parent,
  sequence, generation record and every table's complete owner. A context that
  ends once it answers fails the step rather than succeeding. A successful step
  shows only that the shard was observed holding exactly the initial ownership
  at its linearizable read or at its proposal's acknowledged application, not
  that the shard still holds it when the step returns: the second check reads
  the catalog, not the shard, so that observation may already be stale before
  the step returns.
- Catalog and Raft errors keep their classifications. A returned activation
  other than the expected one, or a second check whose evidence differs, is a
  permanent PreconditionFailed error. Any error ends the step without a retry,
  undo or further request. An error after the proposal, including a lost reply,
  a failed or different second check and a context ending at the end, never
  shows that the activation did not apply: the shard's initial ownership may be
  active. A later step reads that state and proposes nothing for an exact
  activation already applied.
- The activator establishes only the activation's catalog provenance. Its
  caller must already have established that the shard is the generation's exact
  authorized live quorum and that its own process is that quorum's authorized
  incumbent incarnation. A shard route, a generation UUID, a static member list,
  a successful Raft request and a successful check establish none of that, and
  none justifies rebuilding a lost quorum. The activator receives no member
  list, forms, joins or configures no group, makes no publisher check at
  `StageActivation` or any other stage, publishes nothing to the catalog or
  Blob, and admits or enables no write. Its two checks are not an atomic fence
  across the catalog and the shard, nor a liveness check of a running
  generation: the generation, its authorization and the shard can change at any
  time, including before a step returns.
- Its composition with an actual Store is tested over a fake NodeHost backed by
  an initially inactive actual adapter and the
  [publisher's](#ownership-publication) strict private test fixture, whose
  bootstrap, recovery, trusted signer and member lists are fixture inputs, not
  quorum, membership or process authority. The Linux-only
  `TestOwnershipRuntime` also steps activators through three real Dragonboat
  NodeHosts of one process, over an actual Store and the same fixture. Once
  the replicas agree on a leader, a fixture-only barrier registers and
  unregisters one Dragonboat client session, which no adapter applies, so the
  leader commits an entry of its term, which its linearizable reads need,
  without seeding ownership or application state, though the barrier does
  write disposable Raft log and session state; full-state reads through every
  replica then find the shard inactive. A step expecting the
  recovered snapshot's parent fails at its first check with no shard request;
  a step of the recovered snapshot checks, reads, proposes its exact evidence
  and checks again; a repeat through another replica proposes nothing; and,
  once the publisher's move is published, another step fails at its first
  check. Each step leaves the current pointer unwritten and the current
  catalog unchanged. The barrier is no Iceflow command or production readiness
  protocol, and every activation step has all three voters live: no lost
  reply, quorum loss, crash, partition, restart or recovery is exercised. That
  schedule passed once on linux/arm64, its first Linux run, before the test
  added its [bootstrap checks](#bootstrap-consistency-check); with them, it
  passed once more there. The production
  quorum, incarnation, publisher-check, membership, runtime and write-enabling
  integration around the activator does not exist.

#### Ownership publication

The transition protocol's catalog half is `Store.PublishOwnership` in
`service/catalog`, and a private, caller-driven publisher in `service/cluster`
drives it and the Raft client. No production code constructs the publisher, so
it is not wired into the runtime; `Manager` does not call it.

- `PublishOwnership` publishes the `ReassignOwners` internal command of a
  principal and idempotency key, naming the reassigned tables, which gives each
  exactly its next owner in the basis's generation. The identity binds only the
  principal, key, table IDs and deadline, so the caller binds the key to the
  generation, basis and complete owners. A new identity's requested and
  admitted deadline is the call's; an existing identity keeps its own, and a
  later call rebuilds the same command from it rather than resetting it. Two
  first calls racing to create the identity with different deadlines are
  different requests: the loser fails with `Identify`'s permanent
  IdempotencyMismatch, which is no outcome of the transaction, and a later call
  reuses the winner's stored deadline. Nothing retries the loser.
- Before authentication or any durable effect, the arguments' representation is
  checked: a well-formed principal, by `Principal.Validate`, a key, a deadline a
  protobuf timestamp holds, the generation, basis and basis record location,
  and each next owner's valid UTF-8 node and endpoint, canonical incarnation,
  replica, generation and nonzero epoch. A basis digest of all zeros is not
  malformed and not an absence sentinel; it is compared normally to the
  authenticated basis.
- The transaction has at most one attempt. Reserving a `ReassignOwners`
  command, through `PublishOwnership` or directly, refuses a second attempt as a
  permanent AlreadyExists under the publication lane and lifetime gate, before a
  handoff could fence a live attempt; other commands keep their retries. A call
  that finds the attempt, or loses the race to allocate it, only looks its
  outcome up: it never fences, prepares or commits it again, and the commit is
  sent once.
- The attempt pins its basis exactly. Before any intent is registered, the
  authenticated current snapshot's ID, record reference and generation must be
  the basis's; otherwise the attempt fails and nothing is rebased. Ordinary pins
  are unchanged. The candidate is the basis with only the listed tables' owners
  replaced, each by a different process at exactly the next epoch; every table,
  ACL, grant, constraint, index and the generation are kept. The pin's intent
  records the unchanged execution plan, and a control-mode validation receipt
  of the unchanged table states and an empty inventory are created as the
  attempt's own control growth; no data is read. The attempt is prepared and
  committed through `Prepare` and `Commit` with their access and publisher
  checks.
- Neither NotFound nor an identity without an attempt proves noncommit, and
  neither does a DeadlineExceeded from `Identify` or `Reserve` while the call's
  context lives: the stored status is read first, and an attempt it records is
  only looked up, needing no new control growth. Only an identity without an
  attempt whose admitted deadline the server time proves passed has its one
  admission consumed, after a fresh control observation and the status re-read
  under the lifetime gate, as a permanent DeadlineExceeded admission failure
  whose outcome is Uncommitted, so no delayed admission can follow; a deadline
  not certainly passed is retryable. Nothing is retried.
- A receipt is returned only without an error. Any error, including a joined
  failure to release the reservation within the catalog's bounded cleanup,
  returns none, and a later `Lookup` resolves an attempt it consumed. A release
  that the cleanup budget ends while the call's context lives fails as
  retryable TemporaryUnavailable, not as a deadline of the caller.
- The call is one Store operation: a `Close` that begins while it runs refuses
  later operations, but not the call's own identification, reservation,
  preparation, commit or lookup.

The publisher is constructed with its generation, that generation's stable,
well-formed control principal, the catalog and the Raft client, and holds no
host, timer, cache or goroutine. A step takes a fresh credential, the requested
deadline of a publication it identifies first, and the members to place on.
Before any read, the credential must have a scheme and token and the deadline
must fit a protobuf timestamp; these representation checks authenticate
nothing, and a well-formed credential the catalog refuses fails only after the
step's proposal. After one
complete state read it runs at most one publication cycle: at most one proposal,
then at most one activation or rejection of it. Steps may run concurrently on
any replica: the state machine accepts one pending proposal and never reuses a
revision, and the catalog gives each publication one attempt.

- Ownership must be active in the publisher's generation. With nothing
  pending, a step reads the current catalog, reads the active anchor by ID,
  whose authenticated parent links `At` walks from the pointer it reads, and
  reads the current catalog again; an unchanged ETag shows the anchor is in the
  view's ancestry, and a changed one is retryable. It plans on that view with
  the core, does nothing when nothing changes, and otherwise proposes once.
  After any proposal error the step publishes nothing; a later step finds an
  applied proposal pending.
- A publication's key is a namespaced SHA-256 of the exact bytes of the
  canonical version-one `Command` that proposes it, which bind the generation,
  revision, basis and complete next owners but no map order, credential,
  deadline, caller, leader or later catalog; a planned proposal and its
  replicated copy encode identically.
- Reconciling a pending proposal, read or just proposed, first reads the
  current catalog afresh: its authenticated pointer and snapshot must still be
  of the publisher's generation with the basis's generation record, though later
  same-generation commits may have changed its data and owners. A strong ETag
  and matching pointer and snapshot are required. The head's ID, sequence and
  parent must not contradict the pending basis. If the head is the basis or
  its direct child, its pointer or parent reference must name the basis record.
  These local checks do not prove ancestry. A publication
  that is only an ancestor of a successor generation's catalog is neither looked
  up nor published, activated or rejected. The read is a preflight, not write
  admission or a fence; the generation may change after it.
- An allocated attempt is only looked up; anything else goes to
  `PublishOwnership`. A Committed receipt of the control principal's one attempt
  activates the proposal only after its snapshot, read by ID, matches the
  receipt's transaction, attempt and sequence and is the basis's direct child
  publishing exactly the proposed owners in the generation. Only that attempt's
  Uncommitted or Conflicted outcome rejects the proposal, and the step plans
  nothing more; a later step plans a new revision on a fresh catalog. A Pending
  state and an explicit Indeterminate outcome leave the proposal pending; so do
  errors, which include a receipt that is not the control principal's one
  attempt, Pending included, with a canonical SHA-256 transaction ID, an unset
  or unknown outcome and mismatched evidence. A publication whose basis is no
  longer current fails without a receipt; a later step's lookup finds its
  Uncommitted outcome and rejects it. Activation and rejection are each proposed
  once; an error proposing either is ambiguous, and a later state read
  reconciles it.
- A step is neither write admission nor a write permit. Its caller must
  establish that the generation and control principal are authorized, that the
  client reaches that generation's quorum-approved group, and that the members
  are that membership, serialized with proposals. A stale concurrent step may
  fail with a permanent refusal that changed nothing. The publisher's production
  runtime integration, membership, table lifecycle, the runtime's generation
  activation, which the private [activator](#ownership-activation) does not
  provide, and recovery do not exist. Its composition with an actual Store is
  tested over a fake NodeHost and a strict private test fixture of the catalog's
  providers, Blob backend and control dispatcher. A Linux-only test composes it
  and the admitter with the actual client and adapter on three real NodeHosts in
  one process and that fixture's Store. Its first run failed at read readiness
  after a leader change, before its two-voter controls; the corrected test, which
  first commits a replay of the applied activation, passed once on linux/arm64.
  That test now activates its generation through the
  [activator](#ownership-activation) instead of a direct proposal, and the
  changed schedule has also passed once on linux/arm64. The test has since
  added [bootstrap checks](#bootstrap-consistency-check), each of which must
  leave the shard, the current pointer and the catalog unchanged, and with
  them the test passed once more on linux/arm64.
  It starts from trusted fixture recovery and member inputs and stops NodeHosts
  gracefully, so it is not production runtime integration, recovery or failover
  evidence.

#### Ownership admission

A private, caller-driven admitter in `service/cluster` observes, before a write
of existing tables, whether the local process owns every table the write
changes. It implements only the owner observation that step 3 of
[write admission](#write-admission-and-commit) describes, for a write set its
caller has already expanded, and a recheck of that observation that is not
step 5's fence. No production code constructs it, `Manager.Admit` and
`Manager.Recheck` remain unimplemented and do not call it, and no write is
admitted. Their single `model.Owner` cannot carry each table's epoch, so
integrating the admitter must keep every written table's own epoch.

- An admitter is constructed with its generation, the local member's
  configured identity, whose generation and epoch are zero, a reader of the
  catalog's `Current` and `At`, and that generation's Raft client. Each is
  required and checked; construction reads nothing. The admitter holds no
  cache, timer, lock or goroutine, may be used concurrently, and never
  retries, coalesces or caches a read.
- Admission takes the current catalog view its caller read and authenticated,
  which must have an ETag, and the nonempty, distinct, non-nil IDs of that
  view's tables the write changes. Writes without tables, control-only writes
  and table creates are outside it, and so are authorization, dependency
  expansion, reservations, lifetimes and resource budgets.
- Each admission and recheck makes one linearizable state read through the
  Raft client, which must find ownership active, then reads the current
  catalog, the active anchor by ID and the current catalog again, as the
  publisher does. The current snapshot must be of the admitter's generation
  with the anchor's generation record. An admission's must still be the
  caller's view, with the same snapshot, record reference, ETag and owners; a
  replaced view is refused and never rebased.
- Every written table's catalog owner must be its active owner by the core's
  owner check, at the table's own epoch. A pending proposal changes no owner.
  A written table without an active owner, which includes any table created in
  the generation after the activation anchor, is a nonpermanent Table/NotFound
  error. A table whose active owner is not its catalog owner by that check,
  such as one whose published owner the state has not activated, is a
  nonpermanent StaleOwner error. Before returning success or a redirect,
  admission also refuses a head older than its anchor, one that reuses its ID
  with different metadata, or a parent ID inconsistent with an adjacent
  sequence. Recheck applies the same guard after checking recorded owners.
  The written tables must then share one node,
  incarnation, replica and generation, whatever their epochs and endpoints, or
  the set is a permanent UnsupportedWriteSet error. A set that another process
  owns is a `WriteRedirect` naming the write's table with the least ID and
  that table's catalog owner at its epoch, a routing hint and not authority. A
  new process with the same node and replica is redirected to the catalog's
  owner, whose endpoint may be its own.
- A successful admission returns a private record of the base snapshot's
  identity, generation and generation record, its pointer's record reference
  and ETag, and an owned map of every written table's owner at its own epoch,
  detached from the caller's collections. Any error returns no record.
- A recheck takes that record and its own context. Before any read it refuses
  a malformed record, one of another generation and one the local process does
  not own; then it repeats the observations. The current catalog must still be
  the record's base, and each recorded owner must still be the table's catalog
  owner and its active owner. A recheck never refreshes the record: a later
  snapshot, even one that changes only data or returns a table to the same
  process, is a permanent PreconditionFailed error. As an ownership move is
  published before the state activates it, a legal move, including one to
  another endpoint of the same process or one that returns the table to it,
  changes the current catalog and is refused at that comparison first. The
  per-table checks that follow are defense in depth: a recorded owner that is
  not the catalog's is refused, and one that differs from the table's active
  owner, even only in its epoch, is a StaleOwner error. Either way a new
  admission is needed, and neither check is the catalog's final lease and
  ETag fence.
- Raft and catalog errors keep their classifications. A Dragonboat timeout
  before the deadline is a retryable unavailability, never NoRaftQuorum. A
  context that ends before an admission or recheck would succeed makes it
  fail with the context's error, unless the observation already showed
  another. No error falls back to an earlier result, a local Lookup or a cache.
- An admission or recheck is an observation, not a permit or lease, and not
  the catalog's final lease and ETag fence: a writer still publishes only
  through that fence and resolves its own outcome. Its composition with an
  actual Store is tested over a fake NodeHost and the publisher's strict
  private test fixture; the Linux-only real-NodeHost test of that composition
  with the publisher failed its first run at read readiness, and the corrected
  test passed once on linux/arm64 before it activated its generation through
  the [activator](#ownership-activation) and once after, and once more there
  with its later [bootstrap checks](#bootstrap-consistency-check).

### Write admission and commit

A write owner:

1. Authenticates and validates the declared sets and idempotency binding.
2. Reserves the global lane and admits a base under the lifetime protocol.
3. Expands integrity/cascade dependencies and performs a linearizable
   Dragonboat read matching node ID, incarnation, replica ID, generation, and
   every effective write-set epoch against the current catalog.
4. Authorizes, executes, and durably prepares the mutation.
5. Repeats ownership and authorization checks under the publication fence.
6. Publishes through the common lease/ETag protocol and resolves its outcome.

Any mismatch returns redirect, authorization failure, or conflict as
appropriate. Raft leadership is not the same as table ownership; the Raft
leader coordinates assignments, while different active nodes own different
tables.

## Transaction Semantics

### Required ACID and isolation contract

The public transaction contract is serializable, not an optional isolation
level. Release gates must establish all four properties across every mutation
path; implementing pointer atomicity alone is insufficient.

| Property | Required invariant |
|---|---|
| Atomicity | One catalog CAS publishes all data, schema, constraint, and index changes, including cascades; no partial table or provisional result becomes visible |
| Consistency | Every committed state satisfies its field schemas and all active integrity constraints; no failed, deferred, or incomplete check may be skipped |
| Isolation | Successful current-state transactions admit an equivalent serial execution over the global catalog; no write skew, missing read dependencies, or mixed snapshots |
| Durability | Before commit acknowledgement, every referenced immutable object and the publication pointer are durable in Blob; loss of all processes, caches, and local disks cannot erase the commit |

Every write starts from one registered global catalog snapshot and its private
overlay, and commits only with the unchanged original pointer ETag. All explicit
reads, integrity reads, and cascade dependencies use that base or overlay.
The publication lane serializes normal write execution; ETag/lease fencing also
rejects stale holders. A successful writer therefore consumes precisely its
base state and occupies one position in the total publication order. Disjoint
old-base writers still conflict; v1 never rebases.

A current-state read/cursor is one logical read transaction whose serialization
point is its admitted snapshot pin, not each later page fetch. It sees that
snapshot throughout its lifetime and takes no write locks. Explicit time-travel
queries read their requested historical version; they are not represented as
latest-state reads. Result lookup/replay refers to the original transaction,
not a new transaction at lookup time.

Constraint violation before publication aborts the entire atomic request.
Storage ambiguity after a possible CAS still follows four-outcome resolution;
it cannot be relabeled an abort to simplify constraint handling. Durability
retains the documented primary-endpoint/account-failover boundaries. No
deployment may advertise ACID compliance until the serial-history,
constraint, crash, and real-storage acceptance gates pass.

### Transaction state

Execution phases and publication outcomes are distinct:

```text
new -> executing -> prepared -> committing -> resolving -> terminal
  \        |           |           \--------------------> terminal
   +-------+-----------+----------> stopping -> resolving

pending -> committed | definitively uncommitted | conflicted | indeterminate
indeterminate -> committed | definitively uncommitted | conflicted
```

- `new`: durable identity, attempt, reservation, and base registration exist.
- `executing`: DuckDB and iceberg-go are producing candidate output.
- `prepared`: output, inventory, validation receipt, candidate, and bounded
  result are durable.
- `committing`: the conditional pointer write is in progress.
- `resolving`: publication is being fenced and its evidence checked.
- `stopping`: cancellation, expiry, owner loss, or execution error stopped work.
- `terminal`: durable evidence establishes one of the three terminal outcomes.

`pending` is an execution status, not a fifth conditional-write outcome.
An uncertain send is `indeterminate` until resolved; it is never an assumed
abort. Request-local compute is disposable, but identity, attempt intent,
potential-publication index, and outcome evidence survive in Blob. An outcome
may become terminal once; terminal states never transition to one another.

Implement branching execution/resolution with `base/statemachine` and typed
per-attempt state. Step selection follows these transitions; returning from a
step or stopping the state machine is not itself durable outcome evidence.
The state machine must not restart a whole mutation because a network operation
was ambiguous. Transport backoff applies only within the operation's documented
replay permissions, especially the one-shot lease-acquisition rule.

### Begin and durable identity

1. Authenticate and validate the typed request, declared sets, deadline, and
   principal-scoped idempotency key. Derive the transaction ID from catalog
   namespace, authenticated principal, and key.
2. Create `identity.pb` with `If-None-Match: *`, binding those fields,
   canonical request digest, and admitted deadline. A differing digest is
   `IdempotencyMismatch`; an existing identity is lookup/attachment first.
3. Acquire the bounded global publication lane before selecting a base.
   Under the lifetime gate and pointer fence, resolve any old holder's
   potentially publishing attempt before replacing its reservation ticket.
4. Read `catalog/current.pb`, its ETag, and referenced snapshot; verify
   sequence, identities, digests, and required object closure.
   Resolve prospective schema/constraint changes and expand effective
   integrity-read/cascade-write dependencies before owner routing or data work.
5. Authorize every operation using current ACLs and capabilities, including
   namespace CREATE for nonexistent tables. Data transactions require one common
   active owner for the effective write set through linearizable Dragonboat and catalog identity/epoch
   checks; control-only grant transactions use their specified publisher fence.
6. Under the gate, persist a unique attempt intent and base/read-root
   registration, including base digest/ETag, object namespace, hard deadline,
   effective sets, constraint-definition digests, and intent digest before
   uploads. Register implicit dependency roots too; reject deletion tombstones.
7. Allocate isolated local storage within the instance-wide disk reservation.

Concurrent same-key calls attach to the active attempt, never execute a second
one. Identity tombstones are permanent in v1; result expiry cannot make an old
key fresh. Intent and registration writes interrupted by a crash are reconciled
before execution resumes; an unconfirmed admission confers no publication
right. Lifetime and paired-lease rules below govern every critical section.

### Prepare

1. Execute ordered operations against pinned inputs and the private
   read-your-writes overlay, applying cascades and immediate constraints at
   each operation boundary.
2. Write Parquet output to local staging.
3. Upload data files with immutable names and `If-None-Match: *`.
4. Build and upload Iceberg manifests, manifest lists, and metadata.
   Build/update enabled constraint indexes from validated row changes and bind
   their manifests to the final metadata/definition digests.
5. Validate that each existing table's proposed metadata descends from its
   pinned base through the ordered overlay and satisfies Iceberg requirements.
   Creates have no predecessor; drops remove the entry. Restore also builds
   from the current private metadata; only its selected data and schema come
   from history.
   Validate all affected active constraints, including every deferred check,
   against the final overlay. Persist a validation receipt binding the base,
   effective sets, definition digests, and final metadata/index digests before
   constructing a publishable proposal. A receipt is not commit evidence.
6. Upload `transactions/<id>/attempts/<attempt>/objects.pb`, listing every
   created data/Iceberg metadata/index object and digest; individual upload intents
   were inventoried before each upload under the protected namespace.
7. Upload the bounded result and allocate the unique publication lease ID.
   Compute the exact proposal digest, build the immutable candidate snapshot
   and pointer in the specified hash order, and upload the snapshot.
8. Persist `proposal.pb` with exact candidate pointer bytes, snapshot digest,
   result/validation locations and digests, request/proposal digests, and that
   lease incarnation.
   Under the lifetime gate, index the attempt durably as potentially publishing
   before sending CAS.

The inventory and uploaded candidate support recovery and GC; neither proves
publication. Only a verified current ancestry or retained verified commit
evidence can do so. Restore and snapshot expiration obey the same metadata
descent and publication requirements as other existing-table writes.

### Commit

Iceflow replaces `catalog/current.pb` using:

```text
If-Match: <base ETag>
x-ms-lease-id: <persisted publication lease incarnation>
```

The new pointer references the prepared catalog snapshot and contains its
digest and transaction ID.

Acquire the current-pointer lease while holding the lifetime gate, following
the paired-lease ordering below. Freshly reload registry/status and catalog;
validate the live registration, active attempt, reservation ticket, absence of
tombstones, original base ETag, and the operation's generation/incarnation/owner
fences. Reauthenticate and reauthorize all required data permissions and
capabilities, and perform the linearizable ownership or control-publisher check
before sending exactly the persisted bytes. Confirm that the durable validation
receipt covers exactly the candidate state and effective dependency sets; a
cache entry or successful intermediate check is not a substitute.

Disable automatic SDK retries for pointer writes. Every explicit protocol retry
preserves identical bytes, ETag, and lease ID; instrumentation records
whether an earlier send may have succeeded. Never retry a stale proposal with
a new lease. A successful response confirms publication, but record durable
outcome evidence before releasing protection. Cancellation or lease loss does
not undo an accepted write. HTTP 412 may follow SDK success with a lost
response; it is not itself a transaction conflict verdict.

### Conditional-write outcomes and resolution

Outcome state is distinct from execution phase:

| Outcome | Required evidence and client action |
|---|---|
| committed | Matching identity, request/proposal digest and snapshot on the authenticated current ancestry, or retained verified commit evidence; return the original result |
| definitively uncommitted | No matching commit after delayed publication is fenced; no competing catalog advancement caused rejection (for example canceled before send); a new attempt may be authorized |
| conflicted | Fenced, no match, and another publication consumed the base ETag; retry requires full execution on a fresh base |
| indeterminate | In-flight capability, missing/corrupt history, unavailable fencing or uncertain storage response; poll/lookup only, never repeat logical work under another key |

Resolution takes the lifetime gate and obtains a fresh lease on the current
pointer after any previous finite lease has ended. Together with single-dispatch
acquisition and permanent retirement of old IDs, this is the server-enforced
fence: an earlier used lease ID cannot be made current again by a delayed
duplicate acquisition. Read the pointer under this fence and walk digest-verified parent
history through the attempt's base. A match wins even if the client saw 412,
timeout, or deadline expiry. Only an intact chain with no match permits a
terminal negative outcome. Persist the evidence (fenced pointer ETag/sequence,
base/proposal digests, classification) in the status record before releasing
the gate. If fencing or history validation cannot complete, remain
indeterminate and retain roots. A response can arrive late without changing
this classification because its write either preceded the fence and is in
history or was rejected by it.

Same-key/same-digest retry is always a lookup/attachment first. After a proven
negative result, it may start a uniquely numbered new attempt under the gate;
an attempt with a committed outcome is never superseded. Changed work needs a
new key, and callers must not do that to bypass an indeterminate predecessor.
Compact terminal evidence, identity, and immutable catalog ancestry are
retained indefinitely in v1. Bounded result payload retention yields
`ResultExpired`, not reexecution. Status indexes cannot establish commitment
without retained verified ancestry evidence. Never infer noncommit from age,
missing listings, or a definitive HTTP rejection while any send is unaccounted
for.

A GET-only `NewMetadata` reader can opt into `MetadataArgs.ObserveHeadCommit`.
It can then report an affirmative commit without terminal status only when the
authenticated current pointer is byte-for-byte the recorded proposal's pointer.
Two reads of the same active COMMITTING status version bracket the head read;
the immutable identity, intent, capability, proposal, result reference and
exact child of the intent's base must agree. This shortcut does not search for
a past install, verify result payload availability, settle an attempt or give
permission to retry. Neither the default reader nor `Store.ReadOutcome` enables it.
The explicit daemon invocation is `iceflowd -catalog-only -observe-head-commit
-config /path/to/manifest.pb`; the additional switch alone refuses startup.

#### Publication capability and retry fencing

Each physical acquisition request uses a globally unique ID, never reused even
for the same attempt. Azure can grant an old proposed ID again after an
intervening lease; lease operations do not change the Blob ETag. Consequently,
disabling pointer-PUT retries alone is insufficient: a duplicated `Acquire(P)`
could reenable a delayed `PUT(P)` after terminal resolution and GC. The adapter's
single-dispatch rule prevents this, including hidden SDK/pipeline retries.

The persisted proposal binds the publication lease incarnation before send.
If that acquisition is ambiguous, retire the proposal's capability and resolve
the attempt; never substitute a fresh lease ID into the immutable proposal.
Only a proven negative outcome permits a new attempt/proposal. A never-confirmed
late acquisition has no previously authorized dependent PUT; discard a late
response after abandonment. A delayed response to a still-active acquisition
is not authority to skip fresh checks:
after acquiring the pointer lease, read the registry/status again and validate
the live registration, active attempt, reservation, and absence of tombstones.
Only then recheck the base and send the conditional pointer write. A process
paused before this validation must repeat it; one paused after send is fenced
by the actual pointer lease. No terminal or closed attempt may acquire a new
publication capability. Delayed retries retain the old lease ID and old ETag.

The registry and pointer are not one Azure transaction. Their lock order plus
post-acquisition validation is essential: GC seals only while it holds the
pointer lease; a publisher acquiring it after a seal sees and rejects that
seal, while a previously dispatched publisher is fenced before GC seals.
Terminal evidence is written before closing the registration; crash between
those writes leaks protection until recovery reconciles it, never frees it
early. All lease release/renew calls target their exact acquisition ID.

#### Paired-lease expiry ordering

Checking two independently expiring leases is not an atomic fence. For every
gate-plus-pointer critical section, acquire a nonrenewed
15-second lifetime-gate lease, then a fresh 60-second pointer lease. Each is
acquired by one physical request, with no acquisition replay or reacquisition
of either ID. No gate renewal may be outstanding or issued for that acquisition;
allocate the pointer lease ID before persisting its proposal binding. A registry CAS with
that gate ID can succeed only before the later-acquired pointer lease expires.
Do not break either lease or release the pointer lease while a registry write
could still complete. Confirm the write, or wait for the gate's server-side
expiry before releasing the pointer and restarting acquisition in normal order.
Lost acquire responses consume only finite time and do not authorize progress.

This ordering, not a last-moment client timer check, fences delayed GC sealing:
an old seal request cannot succeed after another pointer holder publishes.
Paired sections, including mark/seal and outcome recording, must fit the
nonrenewed gate budget or abort without deletion. Precompute immutable closure
indexes outside the gate, validate them against the frozen roots inside, and
reject catalogs/workloads too large for this bound. Reader-only gate sections
may use the general renewal rule; never upgrade a renewed gate to a paired
section. Early administrative lease breaking is unsupported.

### Abort and shutdown

Stop the engine and I/O before deleting local temporary files. Cancellation
does not establish a publication outcome: close the attempt's registration
only after fencing and durable terminal resolution. Uploaded objects remain
protected while publication is possible; once proven orphaned they are
eligible for the deletion-fenced GC protocol, not synchronous cleanup.

## Multi-Table Transactions

One catalog snapshot can replace metadata locations for several tables. The
single pointer compare-and-swap publishes all locations atomically to Iceflow
readers.

Version 1 permits a multi-table write only when every effectively written table,
including transitive cascade targets, has the same
active owner and generation. Each table independently validates its own
ownership epoch. A write set spanning owners fails before execution with a typed
unsupported-write-set error. Reads and joins may span tables owned by any nodes
because ownership restricts writes only.
FK validation-only dependencies may span owners. A cascading operation may
become unsupported after an ownership redistribution; there is no hidden
distributed commit or automatic owner reassignment to make it succeed.

Future ownership-affinity groups may intentionally colocate tables that require
multi-table writes. Distributed prepare/commit across owners is not part of this
design.

This guarantee has strict boundaries:

- Every reader must pin tables through the same Iceflow catalog snapshot.
- Every writer must commit through Iceflow.
- Standard Iceberg engines given one table's metadata location see a valid
  Iceberg table but do not participate in Iceflow's global transaction.
- A non-Iceflow writer can violate global consistency and is unsupported.

## Integrity Constraints

`integrity.Validator.Plan` handles up to 64 DELETEs and UPDATEs, including mixed sequences, on one
or two declared writers, without mode changes, declared reads or results.
Repeated statements of one kind on a writer need only one traversal. Each kind shares
one catalog graph but checks cascade depth from each of its own targets separately
before combining their sets. From the caller's pinned base it
derives transitive cascade writers and check-only readers and hashes each
participant's stored definitions with the publication codec. UPDATE includes
outgoing foreign-key parents of possible writers among its read dependencies. It does not
authenticate the base, bind the whole graph to a catalog record, inspect rows,
or grant permission. The exact-base `PlanSingleDelete` and writer admission
checks remain separate.

For ordered edits on one writer with no incident foreign keys, planning also accepts explicit constraint
mode changes in the UPDATE, DELETE, mixed DELETE/UPDATE, inline APPEND and query APPEND profiles.
A query may scan only the declared target reader or use no source. Planning binds each reference to the
writer and checks the requested mode against the stored definition. It does not install a mode or discharge pending row checks.

The same bounded sequence can include inline APPENDs. Their targets and direct FK
parents are read dependencies, even for empty batches. Adding rows cannot remove
a parent key, so an APPEND contributes no inbound children or cascade writers.
A DELETE or UPDATE on the same table still contributes its own dependencies.
An APPEND query source may be source-free, scan its own
target, or scan the other writer in the two-writer profile. Every scan must
match a declared reader, and every such reader is already a writer; a third
source is not supported. If the sequence also updates or deletes from the copy
source, that edit contributes its own FK dependencies. Planning does not evaluate the projection.
This is not a row check or support for executing APPEND against those parents.

A single keyed MERGE on a target with no incident FKs uses the same metadata
checks as `PlanMerge`: the named target must own the requested non-deferrable
primary or unique key. Its distinct scan source, if any, is read-only. LIMIT 0, even with OFFSET, yields an empty
typed source but does not bypass its registration, READ authorization or unmatched-by-source actions. This
does not check hydrated key fields, match predicates, row constraints or indexes.

For a supported schema evolution, the same catalog inventory check as `PlanSchemaEdit`
requires an unindexed, constraint-free writer with no inbound FK. Planning binds
that table's UUID and its empty constraint-set digest; it does not hydrate the
schema or show that the requested field edits will succeed.

Restore-only dependency planning binds each requested table UUID to its current
name. It includes direct FK peers as readers, even for a cascading action, but
only explicitly restored tables are writers. These sets describe the current
catalog; they cannot replace restore admission's separate historical root binding
or establish that a requested version is retained.

For a read-only `Request.ProjectionRead`, the planner binds the operation and its result
to the same zero, one or two sources. It looks up only distinct names in the pinned
catalog, charges their constraint counts once each, and returns their UUIDs and
definition digests with no writers. It follows no foreign keys, does not compile
either expression plan, and neither opens a durable-read registration nor permits a read.

### Persisted definitions and DDL

Constraints are enforced catalog state, not advisory Iceberg identifier fields
or DuckDB constraints on a disposable database. Each table's `constraints`
array contains records with a server-assigned, never-reused UUID `constraint_id`,
unique across every table of a snapshot, a per-table unique name, a typed
definition, `deferrable`, and `initially_deferred`.
Definitions use stable table UUIDs and Iceberg field IDs. Names are labels,
not identity; renaming a column cannot retarget a rule.

Typed definitions contain:

- NOT NULL: one column field ID.
- CHECK: a boolean typed expression over that row's fields.
- UNIQUE/PRIMARY KEY: an ordered, non-empty list of distinct column field IDs.
- FOREIGN KEY: ordered child field IDs, parent table UUID, referenced
  constraint ID, MATCH SIMPLE, and separate `on_delete`/`on_update` actions.
  The referenced constraint supplies the ordered parent columns.

V1 supports top-level scalar key columns with the equality types/collations
accepted by the index/scan conformance gate; reject unsupported nested or
multi-valued keys rather than approximate them. Parent and child key arity,
ordered types, and equality semantics must match. FK targets must be existing
non-deferrable PRIMARY KEY or UNIQUE constraints, not arbitrary columns,
unpublished index builds, or Iceberg `identifier-field-ids`.

`integrity.BindForeignKey` resolves one such stored definition on supplied
hydrated tables and returns the ordered child/parent ID pairs for the flat
Boolean, int32, int64, date, time, timestamp, timestamptz, UUID, string, decimal, variable and fixed-width binary profile.
Timestamp components compare at exact microsecond precision within one type; wall and instant keys never coerce.
UUID keys compare as UUIDs, not text or binary.
TIME components must match TIME to the
microsecond, and DATE components must match DATE,
not INT32, even though Parquet uses the same physical width. Text uses binary
collation; raw binary uses BLOB equality, not a string cast. A repeated child component
stays repeated, widths must match exactly and a self reference uses only the
child table's definitions and schema. The caller must establish the
overlay's provenance, REFERENCES permission and lifetime. This function
does not inspect any row, validate existence of a matching value or issue a receipt.
`Compiler.ForeignKeyRows` uses that same stored binding for a bounded
MATCH SIMPLE observation. It counts every child row with no matching parent,
excluding any child with a NULL key component. Both supplied relations get the
same per-relation limits and physical requiredness checks as `Compiler.Rows`.
MATCH SIMPLE, RESTRICT and CASCADE edge scans can bind decimal and fixed-width
binary payloads outside the key. Fixed binary components must have identical declared widths and compare
as bytes; neither variable binary nor UUID can bind to a fixed component. Decimal components must have identical
declared precision and scale. They compare as decimals, without rescaling, integer coercion or conversion to floating point.
A self reference uses the child relation alone for both sides. Duplicate
parent rows do not multiply a match or prove parent uniqueness. This trusts
the caller's data provenance and provides no table-wide receipt.
`duckdb.RejectForeignViolation` converts only a clean positive count bounded
by the number of child rows into a violation naming the referencing FK.
A complete parent relation is essential even for a positive observation:
an omitted parent could turn a real match into an apparent orphan. For a
self-reference the child batch itself must be complete.

`Compiler.RestrictDeleteRows` instead counts surviving child rows whose non-NULL
key matches any old parent row the operation deletes, including cascaded deletes.
The caller supplies complete protected inputs at the action check: no deleted
child rows or obsolete keys of re-keyed children, even in a multi-table cycle.
An incomplete cascade or unknown child overlay cannot establish a safe delete.
The check ignores FK deferral; it does not schedule itself. Self-references and
other delete actions return UnsupportedOperation. `duckdb.RejectRestrictedDelete`
returns a permanent violation naming the child FK only after a clean positive
count bounded by child rows (zero for an empty delete set). Any other error
also blocks the caller; a zero count is not authorization or a validation receipt.

For a delete-only self-FK, `Compiler.SelfRestrictDeleteRows` accepts one
complete pre-operation relation and an explicit Boolean per row. It binds
that relation once, counts surviving child rows referencing deleted parent
keys, and ignores a reference when its child row is also deleted. The caller
must establish the selection, including every cascaded delete, and that no
survivor is re-keyed. Positions apply only to this batch, not another image.
`duckdb.RejectRestrictedSelfDelete` runs this statement and names the stored
child FK only for a clean positive count no greater than the surviving-row
count. With no deleted parents or no survivors, only zero is possible.
Neither layer installs an action, executes a mutation or issues a receipt.

`Compiler.RestrictUpdateRows` checks distinct-table ON UPDATE RESTRICT using
the same surviving children plus old and new parent images. The caller must
supply every directly or transitively updated parent and pair the two batches
by pre-operation row identity. The compiler joins their explicit positions,
not scan order or old/new key equality. It counts a child only if its key
matches an old key and at least one referenced component of that parent changed
(NULL-safe, binary for strings). Changing only other fields doesn't count;
swapping two keys still changes both rows. `duckdb.RejectRestrictedUpdate`
classifies the clean count like the delete check. Neither helper establishes
the pairing, discovers dependencies, schedules actions or executes an update.

`integrity.PreviewProtectedUpdate` establishes a narrower pairing for **direct**
effects of one bounded, single-target UPDATE. It proves the request principal,
compares the expected catalog record with `AtRecord` at the caller-pinned
snapshot, and reads the selected table through a fresh protected flat scan.
The DuckDB query computes every assignment from the original row, not from
another assignment. It keeps duplicate rows and original positions, marks
only SQL TRUE, and rejects a selected NULL for a required physical field.
The result holds immutable before and after rows and a match mask. A match
need not change a value. The preview has no trusted result-delivery path
and does not prove a complete transaction overlay, check WRITE, enforce
constraints or authorize staging. It cannot replace either input to a
multi-table rule without proof that the other participants and all effects
are present at the required validation point.

`PreviewIsolatedUpdate` additionally inventories every stored table and rule on
that record under explicit limits and refuses any FK involving the target.
It checks the whole after-image for statement-time obligations (including a
deferred primary key's immediate NULL check) before checking deferred rules.
Only that preview can build a disposable local replacement: `BuildReplacement`
re-authenticates the original caller, recaptures the exact protected table and
verifies the direct overwrite and both complete row bags. No match produces no
child. The caller owns the returned bytes; the preview performs no upload or writer admission.

`PlanIsolatedUpdate` independently binds that single-table profile to a frozen
request and exact catalog record, refusing indexed targets. `AdmitWriter` uses
the catalog's ordinary reservation, credential and exact-base checks. Its
`Build` accepts compute and staging resources, not a request, base,
table or attempt ID. It reruns the protected UPDATE and constructs only in
the admitted attempt's namespace. The caller must maintain both holds.
`RewriteBuild.Validate` reruns the original operation, reopens the replacement
and checks the exact stored payloads before issuing a receipt. Preparation,
commit and recovery use the ordinary catalog path; no production owner,
continuous maintenance or final fence is established by the fixture.

`PlanSelfUpdate` admits the same request shape but permits self-referential
ON UPDATE NO ACTION and RESTRICT. It binds that policy at planning, then
replays the complete rule inventory and paired before/after rows both for
the build and for validation. A deferred NO ACTION permits a key swap when
all final child references still resolve. RESTRICT can refuse that same swap
because the referenced parent row changed identity. A retained read-only
`PreviewSelfUpdate` does not acquire the writer's ability to build. Neither
writer supports CASCADE, cross-table FKs or index maintenance.

The registered UPDATE fixture also nominates the parent metadata and every
new output for collection after terminal resolution. When the child wins, a
cursor admitted on the parent just before history expiry keeps its metadata
protected across expiry. Closing that cursor makes only the parent metadata
eligible: the child's metadata log is not a retention root. When the pointer
send loses, only the new outputs are eligible. In each schedule a fresh Store
recovers the sealed plan, completes it against the fake Blob store, and a
separate cold native read verifies the winning rows. Only the original
metadata is nominated by the fixture; the new files come from listing the
known table and attempt, not the writer's file list. This does not discover
unknown attempts or exercise live Azure deletion.

`RequestUpdateTables` uses that same rule inventory for one UPDATE against
a caller-authenticated snapshot. Starting from the named writer, it follows
inbound ON UPDATE CASCADE edges breadth-first to find all potential writers,
even when the assignment would leave the parent key alone. Each potential
writer needs both its inbound children (changed-parent actions) and its
outgoing parents (child-key existence) in the read set. Merely reading a
table does not expand it. Cycles do not add another visit; distinct tables
and shortest cascade depth are separately bounded. These are operation sets
only, not proof of actual changes, permissions, a write owner or an overlay.

`PreviewSelfUpdate` permits a single-table preview when every incident FK is
a self-reference with ON UPDATE NO ACTION or RESTRICT. It refuses even
a no-op CASCADE. Given the complete paired images, it checks immediate local
rules, then RESTRICT against changed parent rows and post-update child keys
independently of deferral. It checks immediate FKs next, then deferred rules against
the complete after-image. A key swap can satisfy existence but fail RESTRICT.
This preview cannot build a replacement and does not permit a write.

`PreviewChildUpdate` is a separate two-table observation. It scans the target
and an expected distinct parent at the exact same record under the shared flat
pair budget. Only after both READ admissions and scans does it check that every
incident FK on the target is outgoing to that parent, with at least one such
FK. The parent's unrelated rules do not fire: no parent row changes. It checks
the child's complete after-image, including deferred existence, against the
selected parent rows, not their current-head replacements. It returns only a
local child observation, never a build, grant, transaction receipt or rows for
delivery.

`PlanChildUpdate` binds this same child and its expected parent to the original
record. All incident FKs must point from the child to that parent. Registration
records both reads and only the child write; registering an inferred integrity
dependency requires no caller READ and does not grant it. This implementation
uses ordinary protected scans and therefore requires caller READ on the parent
as well as the child, not a privileged internal probe. Build and validation independently
repeat the protected pair scan and child rule checks; an outgoing ON UPDATE
CASCADE does not fire because the parent does not change. The receipt names
both readers but only the child's edit. A parent READ revoked after building
prevents validation. This is not a two-table write.

`PreviewParentUpdate` checks the other two-table direction: the sole writer is
the referenced table and all incident FKs belong to one unchanged child. An
incoming CASCADE is unsupported. For RESTRICT, it gathers matched parents'
old and new images with the same mask, checks the unchanged child's rows for
references to changed old keys after the immediate local checks and before
the immediate FK checks, then checks deferred obligations. Child existence uses the entire new parent
image, not just matched rows. Neither two-table preview permits a build.

`PlanParentUpdate` registers this non-cascading parent operation at its exact
base. The named child must account for every incident FK and remains read-only.
Build and validation each scan both tables under current READ grants and replay
the bound direction. A key swap under deferred NO ACTION may leave every child
reference valid even though the same swap violates RESTRICT. Only the parent's
metadata can change; registration is not permission to read the child or
authority to publish.

For an update-only self-FK, `Compiler.SelfRestrictUpdateRows` takes complete
before and after images in the same row-identity order, including unchanged
rows. It binds each image once. The after image supplies both the current
child keys and the new parent keys; the before image supplies the old parent
keys. A post-update child matching a changed parent's old key counts even
if another parent took that key. Obsolete child references do not count.
`duckdb.RejectRestrictedSelfUpdate` bounds the count by the after-image
row count. Neither helper establishes pairing, handles inserts or deletes,
or authorizes a mutation.

`CreateTable` accepts initial definitions. `AddConstraint` and `DropConstraint`
are typed transaction operations; FK definition also requires REFERENCES on
the parent. Resolve new definitions through the ordered schema overlay before
data execution. Definition/graph validity is never deferrable: missing tables,
columns, eligible keys, or incompatible types fail immediately. A new rule
validates all existing overlay rows when added. V1 has no NOT VALID, disabled,
or skip-validation mode.

Dropping a table, key, or column still referenced by a constraint is rejected
unless the dependent constraints were explicitly removed first. There is no
implicit DROP CASCADE. Type evolution must preserve key/FK compatibility or
explicitly drop/redefine the affected rules and revalidate data. Constraint
changes publish atomically with table changes; derived reverse-FK graphs must
match the catalog's definition digests.

### Row semantics and timing

The implemented `Compiler.Check` accepts the trusted overlay's table/constraint
key, its frozen CHECK and an explicit prebound relation, not a schema alone.
It checks the table and definition IDs against that key, then compiles a read-only `COUNT(*)`
filtered by `NOT` of the typed predicate: UNKNOWN is filtered out along
with TRUE, while every FALSE row counts. Its one signed int64 result is
labelled `violations`. The stored predicate is compiled directly, not re-frozen
inside a larger wire plan. String equality and inequality, including their
null-safe forms, explicitly select binary collation rather than inheriting
the session default. SELECT and DELETE expressions use the same binary string
comparisons, including on a connection configured with a nonbinary default.
This predicate rule does not select a collation for DISTINCT, sorting or grouping.
The compiler does not scan tables, prove that its
input is the complete authorized overlay, return an integrity receipt or
admit a write. The native test supplies its own complete fixture relation.
`Compiler.CheckRows` instead selects that key's definition from the supplied
table and embeds its caller-supplied batch in the same bounded, parameterized
relation as `Compiler.Rows`. No session registration or existing native table
supplies rows in this form. Neither the batch nor a zero count proves origin,
authorization, or completeness of the transaction overlay.
`duckdb.CountCheck` executes that materialized form on a caller-owned restricted
database and returns a count only after result cleanup. It requires exactly
one non-NULL signed int64 between zero and the input row count. A positive
count is an observation; translating it into a statement failure and proving
which rows must be examined remain the integrity layer's responsibility.
`Compiler.NotNullRows` compiles the corresponding read-only count for a
stored NOT NULL rule by stable field ID on a bounded candidate batch. A NULL
in the selected field remains visible even if Iceberg marks it required;
NULLs in other required fields still refuse the batch. In particular, a
candidate missing two physically required fields cannot be diagnosed one
rule at a time by these probes. It must not be treated as passing either rule.
Materialized NOT NULL and direct column `CHECK (field IS [NOT] NULL)`
tests can bind decimal, fixed binary and finite floating-point values.
The CHECK path does not relax physical requiredness. Neither scan enables
other predicates on those types or issues a receipt.
`Compiler.UniqueRows` counts distinct conflicting key groups in this same
bounded relation, omitting any key with a NULL component. It uses the stored
field IDs and binary string equality. Local UNIQUE and primary-key scans also
group exact decimal and fixed-width binary components, including composite
keys; this does not extend FK binding or MERGE eligibility. A local scan
does not check a batch against rows
absent from it or decide when a deferred constraint must run.
`Compiler.PrimaryKeyRows` instead counts a group once if it has multiple
rows or any key component is NULL. Only PK fields may carry candidate NULLs
contrary to Iceberg requiredness. A zero count over a batch is not evidence
of table-wide uniqueness or permission to publish.
`duckdb.RejectLocalViolation` dispatches these four single-table rule
kinds from the exact table-owned definition. Only a verified positive
count after native cleanup becomes a permanent `ConstraintViolation`
with that definition's ID. Nil means no violation was observed in the
supplied rows, not that rows were complete or final validation passed.
The probe does not consult transaction constraint modes. A combined PK
observation cannot enforce just the always-immediate NULL condition while
its uniqueness condition is deferred.
`Compiler.PrimaryKeyNullRows` supplies the separate observation: one count
per row with any NULL key component, ignoring duplicate non-NULL keys.
It does not select a transaction mode or implement deferred validation.
`duckdb.RejectPrimaryNullViolation` executes just that NULL-only check and
classifies its verified positive count under the original PK's ID. A nil
result leaves the deferred uniqueness obligation pending.

The timing model follows explicit SQL deferral, with a typed operation as the
statement boundary. It does not emulate PostgreSQL's row-order-dependent
non-deferrable uniqueness errors.

- NOT NULL and CHECK are always immediate and cannot be declared deferrable.
  Iceberg-required fields remain mandatory even without a separate NOT NULL
  record. CHECK passes on TRUE or SQL UNKNOWN/NULL, and fails on FALSE;
  NOT NULL is the separate rule that forbids NULL.
- UNIQUE uses NULLS DISTINCT: any NULL key component excludes that row from
  duplicate-key conflicts. PRIMARY KEY additionally requires every component
  to be non-null and there is at most one primary key per table.
- MATCH SIMPLE FK checks exempt a child key with any NULL component.
  Otherwise the complete key must exist in the referenced key of the same
  base/overlay. Both child insertion/update and parent deletion/key update
  require enforcement; checking only outgoing child references is insufficient.
- UNIQUE, PRIMARY KEY, and FK default to `deferrable=false` and
  `initially_deferred=false`. Only declared deferrable constraints may use
  deferred checking. A deferrable PK's uniqueness may be deferred, but its
  non-null requirement remains immediate.
- `SetConstraintMode` is a typed ordered operation over explicit constraint
  references. Switching to DEFERRED requires a deferrable rule; switching to
  IMMEDIATE first validates its pending changes against the current overlay.
  Failure aborts the request. New constraints otherwise start in their
  declared initial mode; mode changes are request-local, not catalog changes.

`integrity.StatementCheck` resolves one post-statement row obligation from
the table's own stored rule and a read-only request-local mode map. It
distinguishes the complete local or FK check, the immediate NULL-only part
of a deferred PK, and a row check left pending. An absent override uses the
declared initial mode; an invalid present override is not absence. No answer
enforces referential actions, changes mode, records pending work, validates
a row or discharges the final check.

`PreviewPairUpdates` exercises a read-only two-table overlay. Planning and replay each check both
writer UUIDs and all incident FKs in one complete catalog inventory before reading rows. It accepts
2–64 UPDATEs targeting both declared writers, with no explicit reads or
requested results. The tables must have no incident FKs. The protected
pair scan reads both at the same exact catalog record under a shared scan
budget. Each statement changes only its own working image, checks local
rules due at that statement, and leaves the other image unchanged. Both
final images must pass all local rules before either can be returned.
This preview does not grant writes, register a writer, build replacement
files, prove common ownership or publish a catalog change.

`PlanPairUpdates` binds that request on one observed head and refuses
indexes on either target. Its writer registration binds both exact table
IDs for reads and writes and their constraint definitions. It must use
the reserved command, the original base and current grants on both
targets. The admitted writer's preview always uses the registered
command and record and checks a fresh credential. `PairUpdateWriter.Build`
repeats that replay, recaptures each original image with current READ and
verifies each proposed native overwrite under the registered attempt.
An UPDATE that matches but assigns the same value still needs a replacement;
a table with no matching statement gets none. Failure returns neither image.
`Build` returns local files only. `BuildFiles` retains the descriptors of
its own replay. All builds of the writer share one declaration attempt;
only the build that received every acknowledgement can confirm the stored
inventory. Validation repeats the protected replay and checks the stored
files against both candidate heads, including the old head of a writer
with no match. The receipt is bound to the reserved command; it is not
proof of ownership or permission to send a pointer. Two misses produce
no table files: the empty inventory and unchanged heads still require
validation for both writers. `PreviewPairMixed` and `PlanPairMixed` accept
interleaved UPDATE and DELETE when both kinds occur on the two declared
targets. The plan retains the selected replay profile for the lifetime
of the registered attempt; `PlanPairUpdates` still rejects DELETE.
`PlanScanPairUpdates` separately opts into a full scan for that UPDATE-only
profile when at least one base writer has a constraint index. The joint
receipt drops all descriptors of each replaced table and preserves every
descriptor of a table with no match. `CatalogState.ProjectScanPair` checks
both substitutions against one persisted base; the metadata-only projection
does not permit this downgrade. No new index is built.
`PlanScanPairMixed` uses the same explicit downgrade for interleaved UPDATE
and DELETE, including a delete-all replacement. `PlanPairMixed` still refuses
indexed targets.
`PlanPairDeletes` accepts a DELETE-only sequence on both FK-isolated,
unindexed writers. `PlanScanPairDeletes` opts indexed writers into the same
scan-and-drop policy: a zero-match writer keeps its head and descriptors.
`PlanPairInlineAppend` admits inline APPENDs on two FK-isolated writers,
optionally interleaved with UPDATE and DELETE. Both writers must be targeted;
the command cannot request separate reads, query sources, results or mode
switches. Each inline source must fit 4096 rows and 4 MiB encoded. A later
edit sees earlier appends on its own writer. `PlanScanPairInlineAppend` opts
indexed writers into the same scan-and-drop descriptor policy as paired UPDATE.
`PlanPairQueryAppend` admits 2 through 64 operations targeting both writers.
At least one APPEND uses a query. Two source-free queries may append without declaring a reader. For a one-way copy, an
UPDATE, DELETE, bounded inline APPEND or query APPEND must also target the source.
A query APPEND may scan its own destination, using the image immediately before that statement.
Reciprocal copies target both writers without a separate
edit. The operations may interleave in any order, including a copy before the
first source edit or a destination edit that changes a row just copied. A
source-free projection may limit or skip its single possible row. A table
scan may specify LIMIT 0 with or without OFFSET. A scan projecting only COUNT, direct-field MIN, MAX or
INT32 SUM, and optional literals, with at least one aggregate and no GROUP BY,
may page its single aggregate row without a tie breaker. On empty filtered input, COUNT returns zero;
each extremum or sum is a typed NULL. For a typed materialized plan, `MIN` and `MAX` can also take an ordered
literal: nonempty input returns that literal, not an input field, and empty input returns its typed NULL.
Joined result estimates account for both representations. `SUM` of an INT32 literal adds it once per qualifying
row (once per distinct non-NULL value with `DISTINCT`) and returns nullable INT64. The compiler still checks
the bound aggregate types.
With the same clauses absent, a literal-only projection may page without a tie breaker too: each
qualifying input produces the same tuple. LIMIT and OFFSET still apply to that multiplicity, not to
one implicit aggregate row. Unlike a source-free query, the scan still requires its declared reader.
HAVING can suppress the lone global result before pagination; a false or unknown predicate contributes no row.
An aggregate-only ORDER BY on that result needs no tie breaker.
For explicit groups, ORDER BY on the complete group key, with the same stable IDs and bindings,
also permits a page. Aggregates may precede the full group key to rank the groups.
Direct-field aggregates may summarize non-key fields: sorting their individual inputs is
unnecessary because the group, not an individual input row, occupies the page position. Only groups that pass
HAVING occupy those positions. A page may instead order by a subset of the grouping fields when every
projected field is covered by that order and each projected COUNT, SUM, MIN or MAX is exactly present in the
ordering, including its arguments, bindings and DISTINCT flag. Hidden aggregate rankings do not invalidate that coverage. Groups tied
on the order then contribute identical visible tuples. An all-literal grouped projection needs no ordering.
Neither exception changes multiplicity. Predicate binding and type checks still apply before execution.
Otherwise, for both query APPEND and MERGE, a positive limit or offset on a scan requires an ungrouped projection
of direct fields, literals, COALESCE calls, signed integer arithmetic, comparisons, null tests or Boolean combinations. ORDER BY must cover
every projected value: direct fields match by exact stable ID and binding, and an exactly ordered supported scalar
expression determines its output. A comparison or signed arithmetic result does not generally determine its
operands. For a direct signed integer field `x`, however, adding zero, subtracting zero, multiplying by one,
dividing by one or computing `-1 - x` preserves distinct field values, including NULL, across ties.
`ORDER BY NOT flag` determines the original Boolean field, including NULL. So do `=` and `<>` with a non-NULL
Boolean literal on either side: their three possible sort values distinguish true, false and NULL.
A null-safe comparison to a non-NULL Boolean literal has only two results: it distinguishes the
present values, but determines the whole field only with a separate key that distinguishes NULL.
Ordering by both
`COALESCE(field, literal)` (Boolean or signed integer) and a null test on the
same bound field determines its original value, without shadowing any other explicit ordering. `IS DISTINCT FROM`
or `IS NOT DISTINCT FROM` with a typed NULL on either side supplies the null test; ordinary comparison to NULL
does not. Ties then cannot change
the projected row bag. The declared read set must name exactly
the writers scanned by the queries: copying in both directions requires
declaring both; a source-free projection adds no reader. Each scan sees the
rows at its statement position, not later
edits; each APPEND checks its projected schema against the destination. If no
query adds rows and no local destination edit matches or adds rows, the destination
retains its metadata and remains in the receipt.
`PlanScanPairQueryAppend` opts into the same replay for indexed writers.
Only changed heads lose their indexes; a destination key collision rejects
the whole pair before file construction.
After each statement, both working batches together must fit 4 MiB
encoded, counting both result schemas. An oversized intermediate image
fails even if a later DELETE would shrink it. This post-compute check
does not bound native execution, peak memory or concurrent requests.

`PreviewUpdateSequence` exercises these boundaries on one protected flat
table with no incident FKs. It accepts up to 64 ordered UPDATE and mode
operations and 64 explicit constraint references. Each UPDATE reads the
preceding candidate; deferred debt names the constraint, not a stale
row image. Switching a pending rule to IMMEDIATE checks the latest rows
before the next operation. The final scan checks every local rule.
This returns an observational batch to a trusted caller, not a writable
overlay, a receipt or permission to serve the rows.

`PlanUpdateSequence` registers the complete frozen command at one exact
base for an unindexed isolated target. Its writer replays the sequence
on build and again on validation under fresh READ. A match in any UPDATE
requires one final overwrite; no intermediate rows or mode changes are
published. If every UPDATE misses, no overwrite is built. It supports
neither indexed declarations nor cross-table obligations.

`PlanMixedSequence` requires both UPDATE and DELETE on that same isolated,
unindexed target. The UPDATE-only planner still refuses DELETE. A DELETE
computes a fresh selection mask over the current rows, retains only the
unmarked rows in order and carries their schema even if none survive.
Checks and mode switches then see those survivors. Only the single final
overwrite is eligible for validation; this profile does not admit inserts,
MERGE, DDL, FK actions or additional tables.

`PlanAppendSequence` is a separate profile on an unindexed FK-isolated
table. It requires at least one inline APPEND and allows UPDATE, DELETE and
constraint-mode changes in the same registered command. Input columns must
match the selected native schema exactly in order, name and type. Each
append rejects a NULL for a required field, performs no coercion or default
insertion, and caps its combined overlay at 4096 rows and 4 MiB encoded,
also enforcing frozen-value bounds. An empty append still checks its schema
but does not by itself require a rewrite. Later predicates and mode switches
see appended rows. Only the checked final overwrite can be published by the
fixture path; query-sourced appends, indexed targets and wider transactions
remain unsupported here.

`PlanQueryAppendSequence` requires at least one typed query as an APPEND
source. A source-free projection adds no declared read; a direct target
scan must declare that exact read and follow the same stable-page rules as a paired query APPEND. Each
page may project nested deterministic scalar operations, including signed integer arithmetic, when all operands
are determined by the ordering. Expressions over literals alone add no ordering requirement. This does not waive
native type, overflow or division checks. Each
scan runs over the immutable rows immediately preceding the APPEND, not
over the original snapshot or its own output. The same combined image
bounds and column checks apply even to an empty projection. Joins, reads
of other tables and query results returned to the caller are not supported.
`PlanScanQueryAppendSequence` applies these rules to an indexed target and
uses the descriptor removal or full rebuild described below.

`PlanDeleteSequence` admits repeated DELETEs or one DELETE with at least one constraint-mode
change on one FK-isolated, unindexed writer. Repeated predicates see only
surviving rows. A standalone DELETE retains its separate path; mode-only requests are not deletes.
`PlanScanDeleteSequence` applies the same checks to an indexed writer.
`PlanScanUpdateSequence`, `PlanScanMixedSequence` and `PlanScanAppendSequence` require an indexed target
but use the same isolated-table replay and never read index answers. A matched
overwrite may remove the old descriptors or replace them with a complete
set rebuilt from the verified final child. A delete-all rebuild has a manifest
but no count run. Neither intermediate keys nor old descriptors can be attached
to the new head; the combined declaration, validation and preparation use the
same registered writer as the scan. The unindexed planners remain unchanged.

CHECK expressions must be deterministic, row-local, and type-checked. Allow
only an immutable subset of the typed expression/function allowlist; reject
subqueries, aggregates, cross-table references, clock/random functions, and
external I/O. Freeze equality, null, and collation semantics with the engine
and codec versions. Iceberg required/identifier fields may reflect compatible
rules, but never replace Iceflow enforcement.

After each typed operation and its cascades finish, validate immediate rules
over its affected state. Before any publication, validate all affected rules,
including deferred ones, against the final overlay. Append checks new keys
against existing rows as well as the new batch; merge and COW paths obey the
same persistent invariants. Missing index coverage, resource exhaustion, or
deadline expiry is an error, never permission to omit a check. Full scans of
pinned rows are the normative enforcement path; indexes only accelerate it.

### Dependency expansion and cascading actions

Compile effective dependency sets from the pinned graph and prospective
constraint changes before data execution:

- Effective reads include explicit sources, target rows, referenced parents,
  and inbound child tables needed for integrity checks.
- Effective writes include explicit writes and every potentially affected
  transitive cascade target for the requested key updates/deletes. Include
  effects on further referenced keys; do not stop after one FK edge.
- Require current WRITE on every effective write target at admission and
  commit, and one owner/generation with all individual epochs. Read-only
  dependencies may have other owners and do not confer caller READ rights.

The closure is conservative and bounded; it may reject a cross-owner cascade
even when particular data would ultimately produce no child mutations.
Only compiler-generated integrity dependencies may expand the caller's sets.
The persisted effective sets and definition digests are rechecked before
publication. A discovered unplanned dependency fails the attempt rather than
expanding authority or ownership after execution has started.

The private `integrity.discoverDelete` covers one part of that planning: given
one existing delete target and an already validated, caller-pinned snapshot
with unchanged definitions, it indexes the stored inbound foreign keys. A
CASCADE child becomes a possible write target and is itself expanded; a
RESTRICT or NO ACTION child is a check read, with the original action retained
even when another rule also makes that child writable. Limits cover all
catalog tables and definitions inspected, distinct participating tables and
shortest cascade depth. It reads no row data, authenticates no snapshot or
grant, and derives neither definition digests nor final request-wide effective
sets. It inspects only scalar FK projections (no definition clone); an
ambiguous identity or an unresolved FK parent even on an unrelated table
refuses discovery. `integrity.SelectSnapshotDeletes` uses this inventory for
one materialized delete-only analysis. It accepts a direct mask for the target
only, requires a caller-protected batch and hydrated schema for every
participant, and takes the FK definitions exclusively from the supplied
snapshot. It scans the discovered cascades in constraint UUID order and
requires the supplied schema to agree with any hydration already in the
snapshot (a relation that no CASCADE scans is not checked against its batch
schema by selection alone), and returns fresh masks, including all-false masks for check-only tables, and
every inbound rule as **unchecked**. It does not evaluate RESTRICT actions
or validate survivors. `integrity.CheckSnapshotDelete` computes that selection
internally. It resolves all affected FK modes before scanning cascade pairs,
partitions each complete input once, and runs all discovered
RESTRICT actions before statement-end FK checks. Distinct-table RESTRICT
compares surviving children with deleted parents; self-RESTRICT uses the
complete marked relation. Each immediate FK check compares surviving children
with surviving parents. Each deferred FK is bound but not scanned for orphans;
its key is returned as still owed. A completed `DeleteObservation` privately
retains these rules and their original hydrated table definitions, not the
input batches. Its `RecheckDeferred` requires fresh complete batches for
exactly the distinct child and parent roles, counts each table's rows once,
and rechecks the full inventory regardless of edits to its public slices or
maps. A successful recheck does not consume any obligation. The caller must
establish that definitions remain unchanged and that every current image is
authorized and protected. Neither helper applies deletes or updates
transaction-wide pending work. No mutation executor calls them.

V1 supports NO ACTION (default), RESTRICT, and CASCADE for update/delete.
NO ACTION validates references at the FK's selected check time. RESTRICT
must reject violating changes in the triggering operation, even for a
deferrable FK; it cannot wait for a later operation to repair them. CASCADE
updates/deletes child rows as part of the triggering operation. Deferring an
FK check never defers its cascading row changes. SET NULL/SET DEFAULT and
arbitrary user triggers are outside v1.

Cascade planning tracks pre-operation row identities and old-to-new key
mappings, including explicit writes in that operation. Assign private row
identities during bounded, spillable staging; preserve them through the
cascade evaluation and never expose/publish them as user columns. Do not
re-match already changed keys as unrelated original rows, which would corrupt
key swaps or self-referential updates.

`Compiler.CascadeUpdateEdges` and `duckdb.ReadUpdateEdges` enumerate the
original parent/child position pairs for one stored ON UPDATE CASCADE using
the same bounded old-key join as DELETE, but checking the update action.
They include unchanged parents, exclude NULL child tuples, and preserve
distinct row positions with equal values. This fixes which original child
referenced which parent; it does not choose any new child values.

`PreviewCascadeStep` observes one closed two-table case: all FKs incident
on either table are ON UPDATE CASCADE from the child to the sole
directly updated parent. It protects and scans both, computes the direct
parent image and follows each FK's original row positions. All matches share
one edge budget. An unchanged key assigns nothing; a changed key assigns
the whole tuple in declared component order. A child field assigned twice,
even through different FKs, receives the common value or `CascadeConflict`
if the assignments disagree. Multiple matching parents for one child under the same FK are
unsupported. It rejects NULL for a required physical child field. Before
freezing the child, it charges both complete after-images against one 4 MiB
encoded limit, counting a propagated value at every child position. A
self-cascade charges only the final image of its one table. This is a
logical output bound, not a bound on native or Go memory. The
returned complete child image is a **candidate**, not a validation receipt:
no transitive closure, local or deferred
validation, write authority, staging or publication is supplied.

`PreviewCheckedCascadeStep` accepts the same restricted request, not the
images of a previous step. It repeats the protected reads and checks the
parent's immediate local rules before applying the action. It checks the
child's local rules on the complete resulting child image, FK existence
against the resulting parent image, and all initially deferred obligations
at the end of this single-operation preview. Neither image is returned on
failure. These observations cannot be used to stage or publish an overwrite.

`PreviewSelfCascadeStep` reads one protected table with a single self FK
and no other incident FKs. The referencing fields must be disjoint from the
referenced fields, so no cascading assignment can trigger another change
to the parent key. It matches the original rows, then applies their effects
to the direct UPDATE result. On a directly matched row even an explicit
assignment that retained the old value must agree with the cascade. Its
change mask counts only differences from the direct result. This is a
candidate, not a row-rule check, a recursive evaluator or a write permit.

`PlanSelfCascadeUpdate` registers this one-hop profile for a single
result-free UPDATE, with a fixed budget of at most 4096 original matches.
The exact-base plan admits only one incident self CASCADE and no indexes.
Both build and validation independently check field disjointness and replay
under fresh READ. Each checks immediate local rules on the direct image
before following the original edges, then checks the combined image,
including immediate FK existence and all deferred rules. Only that combined
image can become the registered overwrite. No retained preview, recursively
triggered key change or cross-table cascade is accepted.

`PlanCascadePair` binds a distinct, unindexed
parent and child. Every incident FK must cascade from that parent to that
child. The exact-base registration includes both UUIDs as readers and
writers even if no key will match. It checks WRITE on the induced child;
it proves neither current READ nor same-owner authority. `CascadeWriter.Build`
checks both complete images under fresh READ, then recaptures each original
and reopens each local Iceberg overwrite. A direct match always rewrites
the parent; only a changed referencing row requires a child overwrite.
No match returns neither. `CascadeImages.DeclareOutputs` retains the two
tables' original descriptors in one location-ordered inventory and spends
the writer's single declaration pass. A late intent cannot complete an
unacknowledged pass. `Validate` independently replays the cascade under
fresh READ, reopens the original files against each recaptured base, and
confirms their declarations and stored bytes. It binds the two admitted
writers, even an unchanged child, to one data-mode receipt and catalog
candidate. Neither that receipt nor preparation supplies the final fence.

`PreviewRecursiveSelfUpdate` admits one protected scan when every incident
FK is a self ON UPDATE CASCADE. Each rule's original matches contribute to
one total row-pair and component budget. Starting with changed direct
cells, it propagates replacement values breadth first over matched
components. Each newly changed cell consumes one slot; agreeing revisits
do not. An unchanged direct assignment on a matched row still binds that
cell. Each breadth-first wave checks competing assignments before required
NULLs, then checks remaining depth and cell capacity before applying any
of its proposals. At the fixed point, every component of every fired tuple must agree,
including components that did not propagate a change. Depth bounds the
shortest distance from a changed seed. This yields a candidate only: a
physically nullable PK, for example, can receive NULL without any claim
that it would pass constraint checks. No cross-table recursion, staging,
writer admission or publication is provided.

`PreviewFinalSelfUpdate` repeats that protected computation under the same
deadline and checks the complete fixed-point image against all local and
self FK rules. It does not show that an intermediate write was legal at
its own boundary. Neither preview returns a replacement or a write permit.

Use a bounded worklist to reach the complete cascade closure before the next
operation. Deduplicate identical effects; deletions are idempotent and dominate
updates to the same row. Conflicting assignments to the same surviving row/
column fail with `CascadeConflict`, never arbitrary traversal-order results.
Self/cyclic relationships are subject to the same visited-work, depth, row,
memory, and disk limits. Nonconvergence or exhausted bounds aborts the entire
request without a partial cascade. All resulting rows must still satisfy their
immediate and final constraints.

The private `integrity.deleteWalk` computes only delete-only reachability in
an already supplied graph of pre-operation `(table, position)` identities.
Its row bound counts distinct reached identities; its work bound charges
every seed and reached edge occurrence, including duplicates. Its depth
bound measures shortest distance from any seed. A reached row missing an
adjacency entry fails rather than becoming an implicit leaf. Invalid bounds,
a missing graph or a reached zero table ID are refused. This walk is in
memory only, not spillable, and stops on its first observed error. This neither
constructs the graph nor establishes its completeness.
It does not implement the validator, stage rows, merge update assignments,
enforce a byte quota, or authorize or execute a cascade.

`model.Batch.Partition` separates marked from unmarked rows of one frozen
batch without re-matching keys. Both results preserve the original order and
typed schema, including an empty side. Their row pointers and schema remain
private frozen data; neither result retains the caller's mask. This primitive
does not establish that the mask includes every direct and cascaded delete.

`Compiler.DeleteMarks` separately derives direct marks from the typed DELETE
at a selected index in a frozen transaction request. It checks the table name
and namespace against the caller's selected table, numbers its pre-operation
positions in a private VALUES relation, and emits a read-only SELECT. Only
TRUE marks a row; a missing predicate marks every position. `ReadDeleteMarks`
requires one position and a non-NULL Boolean for every input row, in any
native order, and successful native cleanup before delivering a mask. Neither
the operation name nor the resulting mask authenticates a table or permits a
mutation.

`integrity.CheckRequestDelete` connects these observations for a DELETE only
if it is the first non-query operation: a preceding mutation or mode change
would invalidate the assumption of starting rows and definitions. It does
not verify that preceding queries succeeded. It checks that the snapshot maps
the exact target name to the supplied table ID and that the frozen request
declares that name for writing before discovery. A read declaration alone
does not suffice. Cascade children need not be explicitly named by the caller.
It refuses any
caller-provided direct mask, discovers the
participants and resolves the stored initial constraint modes before predicate
I/O. Neither typed first-mutation entry accepts caller mode overrides. It then checks
the derived marks against the row and work bounds before any cascade scan
and then through the same cascade and inbound-FK path as
`CheckSnapshotDelete`. It does not sequence or apply the request's operations.

Before reading rows, `RequestDeleteTables` derives two UUID-sorted lists
for that operation from its declared target and the catalog dependency walk.
Potential writers include the target and transitive ON DELETE CASCADE
children, independent of predicate matches. `RequestDeleteSources` returns
the read list: it includes every potential writer and every inbound check-only
child, even if the DELETE later matches no rows.
The list covers neither preceding queries nor later operations. When supplied
as cursor sources, all these tables require current reader grants, including
system-discovered children. Do not copy the cursor list into a writer's caller
sources: effective write dependencies and execution authorization are separate.

For a DELETE that leaves definitions unchanged, `Store.BindDefinitions`
resolves an explicit committed snapshot and computes the catalog's publication
hashes. It returns the whole constraint-graph digest and the constraint-set
digest for each selected table, including an empty set's real digest. The
caller selects the UUIDs: this does not prove that the set is complete, hash
future DDL, check the rows or establish a write fence.

`integrity.PlanSingleDelete` combines those observations for the request
profile with exactly one DELETE of its only declared writer, no declared
reads and no result projections. It proves the credential matches the
context and frozen request, discovers participants from `Store.Current`, and
requires the binding lookup's authenticated record digest to equal that
view's snapshot digest. An advancing head does not rebase the plan. It
returns the observed base and prospective `ExecutionPlan`, with no unrelated
name bindings, grants, pin, owner check, reservation or publication authority.
The `DeletePlan` retains the planning Store and frozen request but no
credential. Its `PinWriter` takes only a fresh credential, durable identity,
held reservation and deadline. It proves the principal again and supplies
its own command, base and execution plan to exact admission; the caller
cannot substitute another predicate or binding map at that step.
`Store.PinWriterAt` accepts that observed base as an expectation alongside
ordinary writer pin arguments. Each admission compares the authenticated
current snapshot ID, record location and digest, and generation; it does not
take the caller's table contents or ETag as evidence. A different record is
a refusal, even if the DELETE's tables are unchanged. A successful pin
registers the attempt, not permission to publish or proof that the supplied
plan was produced by this planner. This restriction applies to that call,
not the identity or ticket. Never fall back to ordinary `Pin` on refusal;
a permanent precondition error alone does not distinguish a stale base
from a lost reservation.

`CaptureRequestDelete` accepts a caller-pinned snapshot ID, not catalog
definitions. After checking the context principal against the frozen request
and authenticating the supplied credential as that principal through the Store,
it resolves that ID and its authenticated record key through `Store.AtRecord`
on the same store used for read admission. Every table cursor compares the
selected snapshot's canonical record location and digest with that key
before resolving its closure, even when the table's own metadata matches.
It discovers dependencies from that committed ancestor and reads
each table head in UUID order through `CaptureFlat`. The ancestry lookup
itself neither checks grants nor creates or extends the caller's pin.
Each read opens and closes its own registration for the request principal.
The caller receives the captured rows and native files only if every read
and cleanup succeeds and the aggregate row and native-byte limits hold.
These limits apply to retained results, not peak memory or I/O. There is
no simultaneous-grant check or shared registration in this helper.

`PreviewProtectedDelete` feeds the frozen schema and rows from every capture
directly into the first-mutation analysis. It accepts no independently supplied
target, relation map or delete mask. Only native parent images of actually
changed tables accompany the preview; a successful no-match needs none.
If analysis fails after capture, no parent or preview is returned. The caller
still keeps the snapshot pinned and supplies the isolated native engine;
discovery and analysis use the same resolved catalog definitions.
`DeletePlan.Preview` runs that analysis with the planning Store, frozen request,
observed base and selection limits already held by the plan. It authenticates
a fresh credential and passes the planning record key to each table cursor,
without selecting a new head. The caller must still keep the base protected;
neither this preview nor its native parents identify an admitted attempt.

`DeletePlan.AdmitWriter` keeps a private copy of that plan with the registration
returned by its exact-base writer admission. `DeleteWriter.Build` takes neither
a preview nor parent images: it reauthenticates, captures the planned tables
under current READ grants, checks deferred inbound foreign keys on the frozen
survivors and builds replacements locally. The target's protected cursor
supplies the storage scope, and the admission supplies the attempt key. A
caller-supplied scope or attempt can only restrict those values. The caller
maintains the reservation and registration and must stop on their loss.
Neither this path nor the standalone prospective builder returns an authority
token or validation receipt; publication must not trust a caller-owned build.
For readback, the admitted builder privately retains its verified descriptor
set, table names and original child byte slices, not another copy of file
contents. `DeleteBuild.ReadbackInventory` uses only those records. It
refuses a standalone or caller-assembled build; changing the exported
maps or descriptors cannot substitute another set. Each original byte
slice is checked against its descriptor before its GET. Only the complete
successful read sequence returns inventory bytes, not a publication receipt.
`DeleteBuild.ReadbackCandidate` pairs those same bytes with a prospective
catalog state. From the retained base and admitted write set it changes only
the metadata reference of each verified replacement table. It refuses to
change a table with any catalog constraint or index; it cannot rebuild an
index or certify transaction-wide validity. A no-match retains the base
state. `Store.ConfirmIcebergInventory` checks the size and digest of every
local payload before any storage I/O, then checks the listed files against the
writer's recorded execution and upload intents **before** reading payloads.
The same Store used for admission performs those reads through its configured
Blob client; the candidate caller cannot substitute a reader. Even an empty
inventory must match its recorded execution. The caller still owes lifetime
protection; the account configured in composition is a trusted precondition.
A failed payload read or control check returns no candidate, including the state.

`DeleteBuild.RecheckCandidate` first replays the frozen operation from the same
plan with fresh credentials and protected captures, including check-only tables.
It checks deferred obligations against that replay's survivors and reopens the
original children against the newly captured parents. It then confirms the
inventory through the admitting Store. It takes neither the prior candidate
nor the caller's exposed pairs as input. This historical comparison assumes
trusted native compute and caller-maintained lifetime; it cannot rebase,
certify current ownership or issue a validation receipt. The replay checks
current READ grants, not current write or execute grants.

`DeleteBuild.ValidationInputs` performs that replay itself, then projects the
base and candidate for a single existing target that is both the sole reader
and sole writer. It refuses target constraints or indexes and scans the whole
base for an inbound FK even if the plan lists no other participant. This
restriction applies even when no rows matched; unrelated tables can have
constraints. `CatalogState.ProjectEdit` compares the persisted table and grant
images against the authenticated base with only the expected metadata change,
and requires the same generation and proof. The expected head comes from the
build's retained output set, not the candidate. It then uses publication's
semantic encoding for the target images and the whole catalog's table-state
and constraint-graph digests. The replay compares both graphs to the admitted plan.
`Store.CheckWriterCommand` recomputes the transaction ID and request digest
from the frozen command, reloads its durable identity and compares that
identity to the registration's recorded status and intent. `CheckDeleteBasis`
uses the same command check and requires the stored base UUID, sequence,
location and digest, both singleton participant sets including name and UUID,
the target's definition digest and the graph to match the replay.
Only then does `ValidationInputs` return the attempt key, request digest,
base reference and target. These are
inputs for a receipt, not a `VALID` record or permission to persist one.

`DeleteBuild.Validate` obtains its own fresh validation inputs; it cannot
promote an earlier caller-owned candidate or projections. On success it
encodes a local version-one `DATA` validation record, including the target's
before and after images even for a no-match. Its local validation timestamp
does not attest to server time. The encoded receipt and inventory must each
fit the supplied byte ceiling. The caller must retain the exact receipt
bytes: another replay need not encode the same timestamp. No write of
`validation.pb` or `objects.pb`, current authority or publication is implied.
The native interruption tests install these exact bytes with a private
create-only fixture client. They exercise real Prepare, Commit and cold
resolution against fake storage and the fixture's revocable publisher grant.
The grant is not evidence that the publisher is an incumbent owner, and
the fixture is not a production control uploader or a public DELETE route.
`ValidatedDelete.ConfirmStored` retains its validator's original control
bytes independently of the mutable result fields. It calls the admitting
`Store.MatchWriterEvidence`, which checks the local registration against
the recorded status and intent before comparing `objects.pb` and then
`validation.pb` byte for byte. Both observations must succeed to return
either reference. Missing is not permission to resend; matching is not
proof that both remained present, that a pending operation settled, that a
writer is live, or that a caller's candidate still matches the validation.
`ValidatedDelete.PrepareStored` additionally requires a fresh credential for
the original context and request principal. It matches the stored evidence
and assembles the original admitted command, plan, identity, pin and ticket
with its own retained candidate and no projected results. Only after matching
both controls it renews the original registration through `Store.Renew` and
calls the admitting `Store.Prepare` once with that conservative expiry. It
does not use the public candidate, accept caller-assembled arguments, renew
the ticket, check current grants or enter Commit. Historical evidence alone
cannot revive a closed registration. An error is not an abort.

Before any native payload transfer, `DeleteBuild.DeclareOutputs` can record
the bound build's own upload intents. It authenticates afresh and checks all
local files before any catalog I/O. For each file `Store.RecordUploadOnce`
derives its local stop from the matching writer's actual registry expiry,
without renewing it; the Store checks the execution, prefix and role and
submits one create-only intent to its control dispatcher. It never resends
after an unanswered create. A final sequential comparison checks the recorded
intents, not the payloads. `DeleteBuild.CheckDeclarations` repeats only that
observation: an absent intent is retryable, and a late final intent can
complete the observed set before any payload exists. At Prepare an
undeclared file in a stored inventory is invalid. Copies share one declaration call after preflight;
no process-wide exclusion follows. Neither an exact readback nor a local
single-use flag funds recovery or contains outstanding creates. The limited
dispatcher does not support these writer declarations; the native fixture
uses the test dispatcher. No production payload uploader is composed.

`CapturedDeletePreview.BuildReplacements` builds the changed tables in UUID
order with their proposed native snapshot IDs and the same prospective attempt.
It checks the aggregate child file count and byte budget after each table and
reopens the entire set through `ReplacementOutputs` before returning any
graphs or descriptors. No-match needs no staging; failure returns no partial
set. This local build neither discharges deferred checks nor records or uploads
any object.

`PreviewRequestDelete` runs the same checks and also returns the frozen
survivor batch and selected schema for each table that actually lost rows.
An all-deleted table has a typed empty batch; a no-match or check-only table
has no entry. It reuses the partition already checked, not the public masks.
Only callers opting into the preview retain those images. Changed tables
are not the effective write set; the preview neither stages a file nor
discharges pending checks.

A separate format operation, `tableio.StageFlatParquet`, writes a caller's
flat image to one sealed file in a disposable staging scope. Its caller must
establish that the columns are in the selected schema's order. It also checks
the exact labels and types at each position, then writes the schema's stable
field IDs; it never resolves an identity by label. A caller that supplies the
wrong schema or swaps same-typed values under the right labels cannot be
detected by this encoder. The caller owns cleanup.
This operation takes no catalog or Blob writer, derives no partition values
or file metrics for an Iceberg commit, and grants no right to publish.

`ReadFlatTable` also captures the selected table ID, metadata reference, schema
and default partition layout. `FlatTable.StagePartition` uses that layout to
encode a nonempty image as one disposable file. In an unpartitioned spec it
emits no partition value. For a single Boolean, integer, date, time, timestamp or
timestamptz identity it checks every value in
the same Arrow record it encodes. All-NULL values form one partition distinct
from false or integer zero; mixed partitions cannot produce one file. A void transform is not an empty partition tuple. The result names
the spec and partition field (distinct from the source column), the observed
value, row count and sealed content. `Columns` records each stable data field's
value count (including NULL), NULL count, and sum of compressed column-chunk
bytes. Counts come from the encoded record and sizes from the finalized
writer metadata, not the file length. Replacement manifests also record a
NaN count for each floating-point field: zero when none of its non-NULL
values is NaN, absent for non-floating fields. New additions can carry measured
file-local bounds under the table metrics policy. The staging result itself has no
durable path, manifest entry or write authority.

`StagePartitions` groups a complete image within the same format bounds
before creating files. Distinct identity values appear in first-occurrence
order; rows keep their relative order within each file. The file-count limit
is checked before output begins, but capacity for each file is acquired only
when needed. Failure closes just this call's files and returns no list.
An empty typed image produces no file. This is local staging, not atomic
upload or catalog publication.

`catalog.Scope.DataOutput` constructs a canonical Parquet path strictly under
one table, transaction and attempt, with a caller-supplied nonzero file UUID.
`Scope.IcebergOutput` uses the same namespace for data, metadata JSON, Avro
manifests and manifest lists; other roles are refused.
Constructing the path neither allocates the name nor proves the registration
may use it. `Store.RecordUpload` separately checks the admitted attempt and
its table output prefixes before recording the intent. The intent and the
publication inventory must both use a managed filename matching the declared
role, under the same grammar used for garbage collection.

`tableio.BuildOverwriteMetadata` constructs a v2 child locally from a selected
metadata reference and its exact bytes. It advances the sequence once and
moves main without clearing its retention settings. The proposed list need
not exist: this builder verifies neither its entries nor writer admission.
Overwrite and compaction builders and the flat overwrite verifier accept `write.metadata.delete-after-commit.enabled`
only when absent or exactly `false`. Matching parent and child settings cannot authorize native deletion.
`Manager.CaptureFlat` gets both the flat rows and their exact current graph in
one protected scan. It uses the admitting store's configured scope, copies the
bytes independently of the decoder, and returns neither result if a read,
handle close or cursor release fails. Like the schema and flat row readers, it
requires the exact table UUID, logical name and metadata location/digest from
the requested catalog snapshot. Admission compares them after checking current
grants, before resolving the closure or registering a cursor. This check does
not authenticate other supplied table fields or establish ongoing deletion protection.
`ReadFlatImage` reads the current flat rows of a supplied bounded set of native
objects without opening any name. Its checks of bytes, roles and completeness
are not a comparison with the parent's tombstones, verification of retained
history, or a substitute for an authenticated catalog read.

For new flat overwrite files, supplied column sizes and value counts must match
the Parquet footer, and supplied NULL and NaN counts must match the decoded
columns. A supplied lower or upper bound must include every non-NULL, non-NaN
value; a wider interval is valid. Supported types are booleans, integers, floats,
doubles, decimals, dates, times, microsecond timestamps, UUIDs, strings and binary
values (including fixed binary).
Floating endpoints may be infinite but not NaN. Negative zero precedes positive zero;
a double bound may retain its four-byte encoding after promotion from float.
Boolean bounds use one byte, zero for false and one for true; this verifier
does not interpret other single-byte values. String endpoints must be valid UTF-8;
both strings and binary values use unsigned lexicographic byte order. An empty
string or binary endpoint is a value, not an omitted bound. UUID endpoints use
the same unsigned byte order but require exactly 16 bytes. For fixed binary,
the verifier accepts full-width endpoints in unsigned byte order. It refuses
shorter bounds as unsupported rather than padding them; an overlong bound
is corrupt metadata. Decimal bounds are one to sixteen bytes of signed big-endian
unscaled coefficient at the selected field's scale. Each endpoint must fit its
declared precision; comparisons use neither floating point nor rescaling.
Other bound types on additions are unsupported.
Flat replacement writers emit exact Boolean, signed integer, floating-point,
temporal, decimal and UUID endpoints from staged values in Iceberg's single-value encoding.
They skip NULLs and NaNs, omit both endpoints when no ordered value remains,
and order negative zero before positive zero. A `write.metadata.metrics.column.<name>`
override takes precedence over `write.metadata.metrics.default` for that exact
flat name. Replacement and compaction refuse an invalid default even when every field has an override.
DROP and ordered rename/reorder previews validate metrics overrides before removing or moving them.
Single-field RENAME also refuses to move a malformed metrics override; it does not interpret unrelated properties.
`none` omits all column metrics; `counts` omits bounds; `full`
and `truncate(N)` retain these measured bounds without shortening them.
Fixed binary bounds also keep their full width. For strings and variable binary
`full` preserves the exact endpoints, including empty values. Truncation keeps
at most N Unicode scalars or N bytes respectively. A shortened upper endpoint
advances the rightmost prefix element that has a successor; if none does,
only the lower bound is stored. These settings affect
new manifest entries, not Parquet footer statistics or historical tombstones.
Optional split offsets on additions may name any increasing subset of the
nonempty Parquet groups, using the first schema column's first page as in
the pinned Iceberg writers. New flat replacement manifests record every such
offset from the staged writer's finalized footer, including on compaction.
Verification compares physical starts even when footer group order differs
from physical order; it does not reorder the decoded rows. Other splitting conventions are unsupported
for rewrite verification. Ordinary flat scans use neither bounds nor split
offsets to skip rows.
`ReadFlatOverwrite` additionally compares the two current graphs during the
same manifest walks. The child's metadata and list must point back to the
selected parent, and every former live file must have exactly one tombstone
with its original path, row count, size, partition and sequences. Tombstones
retain the original column sizes, counts, bounds and split offsets; these are
compared with the parent descriptor, not inferred from the surviving rows. The child
must preserve every decoded parent snapshot record and add only its new one.
It must also preserve every named branch and tag, moving only main's target
without changing the retention fields on the reference. The decoded table
location and property map must be identical, including retention defaults.
This compares Iceberg's decoded keys and values, not raw JSON, the deployment's
effective policy or the location's suitability. A data-only overwrite must
preserve both `last-column-id` and `last-partition-id` exactly: passing the
individual file's watermark checks does not suffice, since previously allocated
IDs may no longer appear in any retained field. The default partition spec ID
and every decoded spec, including nondefault ones, must be preserved. Registry
order is immaterial; field order and transform parameters within a spec are not.
The same rule applies to the schema registry: keep every schema by ID and
compare its decoded definition using Iceberg schema equality. An identical
field list under another ID is not a substitute, even for the current schema.
The newly authored snapshot must explicitly name the child's current schema ID.
Older snapshots retain their original records, including any omitted schema ID.
Every newly authored manifest must match both that schema's ID and its decoded
definition, even if it contains only tombstones. This check does not require
manifests in the parent to have been written under its current schema.
Decoded sort orders must also be preserved by ID, including source IDs,
transform, field precedence, direction and null placement. The default order ID
cannot change. Each tombstone must retain its live parent file's optional sort
order ID, distinguishing absent from explicitly unsorted (zero). A positive ID
must name a retained order; a negative ID is invalid. The flat writer does not
sort its output, so additions may declare only zero or omit the ID. These checks
do not establish that a parent file is physically sorted.
The child's snapshot log must retain the parent's decoded entries in order and
append exactly the new main snapshot ID and timestamp, even when timestamps tie.
That timestamp must equal the child metadata update time and not precede the
parent metadata update. This compares the transition, not the validity of the
parent's history. The metadata log must append the exact parent metadata location
and update time and retain the ordered suffix selected by iceberg-go's
`write.metadata.previous-versions-max` policy (default 100, floor one).
The closure resolver, both `BuildOverwriteMetadata` and `BuildFlatReplacement`,
and the overwrite verifier refuse nonempty
table or partition statistics registries, even when the child retains one unchanged.
The standalone row reader need not read statistics to produce the rows. Refusal
neither verifies a sidecar nor reads it. Comparing the log entries does not verify the contents or
availability of historical files. This narrow
whole-file profile permits no carried-over entries or shared current object
names; it does not decide which rows the DELETE ought to have removed.

`BuildFlatReplacement` constructs this current graph locally for an existing
parent snapshot. A same-schema refill may start from zero live files: it
writes only additions, not repeat tombstones for historical files. A table
without a current snapshot and an empty-to-empty rewrite are refused. An
evolved restore may likewise refill an empty unpartitioned snapshot under
the selected retained schema, subject to the same registry checks as a
populated parent.
It uses the decoded layout to stage the supplied rows, retains native
descriptors for tombstones and refuses mixed live partition specs or live
files with negative or undeclared positive sort IDs. New files omit the ID. Empty
survivors need no data file. It closes only its own temporary files and returns
bytes, not an upload inventory, registration, permit or publication result.

`DeletePreview.CheckReplacements` binds exactly one such pair to each changed
table's selected metadata identity. It reopens each pair once in UUID order,
comparing the original row bag used for analysis as well as the survivors.
A no-match needs no pairs. This does not authenticate the supplied graphs,
verify unchanged participants or settle deferred constraints.
`DeletePreview.CheckDeferredSurvivors` separately replays this DELETE's deferred
inbound FKs against its immutable post-operation images, including unchanged
check-only participants. It cannot certify later operations or discharge a
transaction-wide constraint obligation.

`DeletePreview.ReplacementOutputs` additionally requires every child object to
match the exact table, prospective attempt and native role. It bounds aggregate
child object count and payload bytes before decoding, and returns descriptors in
location order. This list contains no bytes and is neither a recorded upload
intent nor confirmation of a stored object.
`catalog.IcebergAttempt.Inventory` encodes a sorted Iceberg-only list in the
existing `InventoryRecord` format and returns the attempted `objects.pb`
location, exact byte length and digest. Its limit is on encoded control bytes,
not the sum of listed object sizes. It cannot cover index-producing attempts
or prove that any object was recorded, created or confirmed.

`IcebergAttempt.CheckOutput` separately reads one named flat output through a
caller-supplied GET bound to the authorized storage account. It checks the
attempt, table, role and original local bytes before I/O, then requires a strong
ETag, matching reference, matching bytes through exact EOF and a clean close.
The caller supplies read authority and lifetime protection. Success describes
one read; it is not evidence that a set is complete or that its bytes remain
protected. Neither Prepare nor Commit calls it.

`DeletePreview.ReadbackOutputs` derives that DELETE's expected child files with
`ReplacementOutputs` before issuing any GET. It checks each file through
`CheckOutput` in location order and returns descriptors only if every read
succeeds. It reads no files for a no-match. Sequential observations establish
neither simultaneous presence nor continued protection; this worker operation
is not part of the catalog publication lane.
`ReadbackInventory` derives the same complete local set and encodes its
attempt-scoped `objects.pb` within a separate byte limit before any GET.
It returns the bytes and reference only if every ordered readback succeeds;
it creates no control or data object and includes no constraint indexes.

`Compiler.CascadeDeleteEdges` separately compiles the matching
`(parent_pos, child_pos)` pairs for one stored ON DELETE CASCADE and its
pre-operation input batches. Positions refer to those batches only. It
binds one batch for a self-reference, retains all pairs for duplicate
keys, and treats strings as binary and NULL components as nonmatching.
It limits the result to the supplied edge bound plus one overflow witness,
clamping to the input Cartesian bound before adding one. This bounds rows
returned by the query, not DuckDB join memory or work. `duckdb.ReadDeleteEdges`
rejects an overflow rather than delivering a prefix. It accepts only two
actual BIGINT positions in the corresponding input ranges, rejects repeated
pairs, and returns a caller-owned set only after iteration and cleanup
succeed. Neither layer validates parent uniqueness.

`integrity.SelfCascadeDeletes` connects that scan and walk for one to 64
distinct, explicitly selected self-referencing ON DELETE CASCADE rules. Given a complete protected
pre-operation relation and an explicit mask of direct deletions, it returns
a fresh mask including transitive descendants across those rules together.
Its edge bound includes unreachable pairs and charges the same pair once per
rule that matches it; the work bound also charges each reached edge occurrence.
If the edge budget is spent, a later rule must still prove that it has no
matches; its scan can transiently retain one pair before refusal. Its row bound counts only the
traversal. Each supplied row receives an explicit adjacency, even if it is
a leaf; that cannot reveal rows the caller omitted. An empty selection does
not excuse a malformed FK or failed scan. Masks computed independently for
several rules cannot simply be unioned: a row reached under one rule can
have children under another. The walk therefore starts after all selected scans succeed.
The helper does not discover other inbound FKs, apply deletions, re-key rows,
or grant authority. The validator and mutation executor do not call it.

`integrity.CascadeDeleteMasks` uses the same scan and walk across explicitly
supplied table images. Both roles of every listed rule must have a matching
table-ID entry, there may be no extra image, and each row needs a direct
selection bit. `InputRows` additionally bounds the sum of all supplied row
counts, not just reached rows. A position is always paired with its table ID.
The result contains a separate mask for every image, or no masks on failure.
Rules are bound and scanned in caller order: the first failure stops the
operation, so a budget refusal can precede a later binding error. Each rule
can require a full join; neither the edge budget nor the walk bounds limit
native join work. This helper does not discover omitted tables or rules,
derive the effective write set, check grants or owners, or apply a delete.

### Restore and maintenance integrity

Restore keeps the current constraint definitions, not the historical ones.
Validate the restored field schema and rows against all current local,
outbound, and inbound rules using the current/private overlay of other tables.
Restore does not implicitly cascade into unselected tables. Selected tables
in a multi-table restore are evaluated together; later ordered operations may
repair only violations of explicitly deferred rules before final validation.
Missing required fields, incompatible referenced types, or a remaining
violation rejects the transaction.

Historical constraint restoration, weakening, or dropping requires explicit
authorized constraint DDL, including REFERENCES for new/changed FKs.
Compaction and snapshot expiration preserve definitions and current logical
rows; their metadata/index maintenance must not bypass the same final-state
invariants. A restore must rebuild/rebind any indexes it retains to the
restored rows and current definitions, or explicitly return to scan mode by
removing their descriptors. It must never adopt an obsolete historical key index.

## Auxiliary Indexes and Hot Cache

### Immutable constraint indexes

Parquet/Iceberg remain the authoritative row representation. Auxiliary formats
such as immutable SSTables are permitted for key-count and reverse-FK indexes;
they introduce no external durable database or local WAL requirement. Keep a
correct bounded full-scan validation path. Enable an index format only after
its writer/reader, equality, update, recovery, and scan-equivalence gates pass.

Each table's separate `constraint_indexes` array contains at most one descriptor
per constraint: `constraint_id`, manifest location, and manifest SHA-256, sorted
by constraint ID. Only PK/UNIQUE/FK constraints accept key-count descriptors;
NOT NULL/CHECK still use row validation. An absent descriptor selects scan
enforcement, not absence of the constraint. Semantic definitions contain no
index reference, so their digest cannot recursively depend on the index that uses it.

An immutable, versioned manifest binds:

- Table UUID, constraint ID, and the semantic constraint-definition digest.
- Exact Iceberg metadata digest, current data-snapshot identity (or explicit
  empty-table state), key-schema digest, and key-codec version.
- Complete-build state and an ordered oldest-to-newest list of immutable runs,
  with location, SHA-256, byte length, and verified encoded-key bounds.

Ready means complete coverage of the indexed row set. Unpublished, partial, or
in-progress builds cannot answer absence. A manifest's key-schema digest covers
ordered field IDs, exact types/widths/precision/scale, requiredness, collation,
and governing null/equality semantics. Metadata digest equality alone does not
prove that reusing a run under a changed schema is safe.

V1 indexes store absolute unsigned key counts, not row pointers. Counts above
one must be representable in a private overlay for deferred uniqueness.
Run values are eight-byte big-endian unsigned 64-bit counts.
A newest entry replaces the older count; zero is a tombstone and stops lookup,
not a reason to continue into older runs. Every run's Bloom/membership filter
includes tombstone keys. An absent key in the complete merged index has count
zero only after all relevant runs and private changes have been accounted for.
V1 compaction merges the full manifest into a new complete baseline; it may
omit zero counts only because no older runs remain in that new manifest.
Historical manifests continue to protect their own old runs.

Use bytewise SSTable comparison and a versioned, equality-only key codec.
Encode ordered typed scalar values using the canonical value rules after
conversion to the declared key types. The codec is width-exact: `int32` and
`int64` encodings are not interchangeable. V1 key types are the gate-approved
boolean, integer, exact decimal, date/time/timestamp, string, UUID, and binary
scalars. Floating-point, multi-valued, and non-binary-collation keys are rejected
in v1. Do not infer SQL range ordering from encoded byte order.

The private `service/index` equality codec covers boolean, int32,
int64, date, time, timestamp, timestamptz, UUID, exact decimal, string,
variable binary and fixed binary. The
first byte is 1. A primitive component starts with its protobuf primitive
enum; its value is a boolean 0/1, four/eight big-endian two's-complement
bytes, or the UUID's original 16 bytes. Date uses signed epoch days; the
other temporal tags use their distinct protobuf microsecond representations.
A decimal uses tag `0x80`, one byte each for declared precision and scale,
and 16 big-endian two's-complement bytes for the validated unscaled integer.
String and variable binary each have their own primitive tag and an eight-byte
big-endian byte length followed by their exact bytes. Strings must be UTF-8;
there is no normalization or case folding. Fixed binary uses tag `0x81`,
four big-endian bytes of declared width, then exactly that many data bytes.
No component is rounded or cast to a wider type.
NULL omission still validates the entire tuple. These bytes exclude field
IDs and requiredness: matching bytes never establish schema compatibility.
Its private projection binds top-level fields by stable ID, exact type and
requiredness in the hydrated table schema. It owns the binding and projects
rows in physical schema order into index key order. The bounded in-memory
baseline counts all provided rows, including duplicates at key capacity,
and sorts distinct keys bytewise. It cannot establish that its input is the
complete table. Under the same binding, a bounded merge of two such complete
row-image counts emits only absolute replacements for changed keys, with
explicit zeros for removed keys. Exceeding the run's distinct-key bound
fails without a partial result even if the two individual baselines fit.
The private native writer writes sorted, distinct keys as SET records with
eight-byte unsigned counts and a whole-key Bloom filter into caller-lent
memory. Both the uncompressed key/value payload and the completed SSTable
must fit that memory. A failed write returns no file length; the scratch
bytes need not be unchanged. Before returning a file length, the writer
reopens its own bytes, enumerates every SET key and count, and checks that
a whole-key filtered lookup can find each one, including zeros. This does
not validate an externally supplied file. The ceiling does not bound Pebble's scratch
allocations or provide durability.
`index.BuildLocalBaseline` reopens the exact live flat image with `ReadProjectionImageRows`.
Baseline construction, replay and stored comparison use the flat read profile: a decimal or
fixed-width binary key need not be rewritable to verify its counts. They do not establish that a
candidate can be written. The inventory row ceiling still applies before Parquet decoding.
It takes the native snapshot ID (or its absence) from that scan and the key
definition from `catalog.DeriveIndexKey`, not from a proposed manifest. A
present snapshot with no indexable rows has zero runs and retains its snapshot
ID. The caller owns the attempt-named manifest bytes and the run buffer; no
file is uploaded, registered, or accepted as a basis for a negative lookup
by the build. `index.Manager.BuildAt` produces the same local files from a
published table instead of a supplied native image. It authenticates the
requested catalog record, reselects the table and constraints there, checks
the expected UUID and metadata identity, and reads all native rows under a
fresh protected cursor. The manager's run and key limits still apply. The
destination attempt supplies names, not permission to store the files.
`Baseline.CountLocal` accepts one tuple in the built key's exact types and
order. It checks the original files' hashes, even for an omitted NULL tuple
or a miss, before seeking its own SSTable with the whole-key Bloom filter.
It reads no storage and checks no current grant; a local count cannot stand
in for a protected lookup or validation of a write.
`Baseline.Files` exposes the original file descriptors in
inventory order and borrows the payload bytes. After a caller declares and
uploads them, `Baseline.Confirm` checks the original descriptors and local
bytes against the recorded writer execution, individual upload intents and
fresh Blob bodies. It returns prospective `objects.pb` bytes only. The
lower-level `Store.ConfirmIndexInventory` does not interpret opaque payloads
or prove completeness: a manifest-only inventory can confirm even when a run
was declared separately. Neither call stores the inventory or publishes an
index, and the native Iceberg-only inventory path still refuses index files.
`Baseline.Recheck` tests a different property: it authenticates the caller,
resolves the selected catalog record, and scans its native rows under fresh
READ. It derives counts from the record's own constraint and hydrated schema,
checks the manifest's binding, and compares every count to the build's
digest-checked local SSTable. An empty index must still match the selected
native snapshot and have no run. Neither replay nor confirmation by itself
validates a proposed catalog edit or establishes current write authority.
`CatalogState.ProjectIndexEdit` checks a proposed installation or replacement
of exactly one key's descriptor. Its inputs are a caller-trusted base and
expected descriptor; it compares the entire persisted image and derives
both sets of semantic hashes from the actual tables. It refuses a no-op, a
changed metadata head, or any unrelated persisted change. The comparison
does not check the caller's authority or create a validation receipt.
For a prospective rewrite with both native and index outputs,
`Store.ConfirmIndexedRewrite` merges the two location-ordered lists into one
attempt inventory. It requires the same target table, one constraint manifest
and at most one run, and checks all listed upload declarations before reading
the payloads. This is a byte check, not proof that the index describes the new
rows or that the inventory covers the whole rewrite.
`RewriteBuild.BuildIndex` independently replays the registered row request
under fresh READ and compares its result with the private overwrite before
building a local baseline against the child's metadata and snapshot. It uses
the original attempt and the target's replayed constraints. It changes no
declaration, receipt or catalog candidate.
`CatalogState.ProjectIndexedHead` checks the combined persisted edit for
one rebuilt key. Both the head and any replaced manifest require fresh
locations. A base with an index on any other key is refused, rather than
retaining a descriptor bound to old rows. This comparison checks no file
contents and does not issue a receipt.
`ProjectRebuiltHead` compares up to 64 sorted, distinct rebuilt descriptors
against the same new head in one catalog image. Every old key must be
covered, a new descriptor must name an existing indexable constraint, and
the new names cannot alias either target head or any old target manifest.
The projection does not inspect native files. `RewriteBuild.DeclareIndexes`
separately verifies the registered child and builds the requested keys from
it, each with its own bounds and scratch buffer. It checks every local file
before spending one shared declaration pass. `ValidateIndexed` replays the
child, verifies each original baseline against it and confirms their combined
inventory before issuing a receipt. A caller cannot omit an old key or mix
individual declaration passes. None of these checks authorizes index lookups.
`RewriteBuild.DeclareIndexed` reauthenticates, builds that local baseline,
checks the combined inventory and consumes the original writer's shared
declaration pass before the first send. It records each intent once in
location order, then reads back the declarations. Losing an answer permits
neither an indexed retry nor a native-only pass, even from a copied build.
The native-only validation path requires the native declaration mode, so it
cannot certify a candidate that omits an index declared by the mixed path.
For an isolated UPDATE, a supported self-FK UPDATE, a parent or child UPDATE with one read-only FK peer,
a supported ordered scan-mode sequence, or a keyed MERGE over inline rows or a distinct read-only source,
`ValidateIndexed` replays the operation, reopens the
child, and checks every originally declared baseline against the child rows.
It ignores replaceable public descriptor fields. It compares all listed bytes
to storage, requires the inventory reference retained after the successful
declaration, and issues a data-mode receipt for the head and rebuilt keys
together. The existing preparation path compares its privately retained control
bodies before preparing the candidate. A lost declaration yields no validation
handle, even if it later lands. A read-only peer keeps its original head and
index and requires a fresh READ grant. Multi-target writes, general index maintenance and
using this index to authorize a negative lookup are not established here.
No production path persists this encoding or answers a lookup with it.

`index.CheckStored` compares one stored zero- or single-run baseline with
an independent full native scan. `tableio.Manager.ReadFlatIndex` selects
the descriptor and constraint definitions from the exact catalog record,
not the caller's table fields. One single-table cursor covers the rows,
manifest and optional run; each fetch borrows afresh in its role. Their
source bytes share a 4 MiB limit, which is not a bound on closure discovery
or decoder memory. The checker derives the counts from rows, checks the
manifest's entry count and endpoints, writes its own run into caller scratch,
and compares the finished bytes. It never opens a stored SSTable. This can
refuse a differently encoded but equivalent file; no match or miss is
returned and success grants neither future read access nor write authority.
`index.Manager.Verify` uses this same comparison through the configured catalog
and table reader. It requires the caller's exact selection and expected manifest
location and digest. A supplied length must match; codec and definition, when
enriched, must match together. Its scratch and encoded keys cannot exceed the
manager's run and key limits even when the caller lends a larger buffer.
The scanner refuses a stored run over the effective scratch limit before the
role-specific cache read, independently of the shared 4 MiB source budget. This
caller-driven check neither installs an index nor changes the table's mode.
`index.Manager.CountAt` performs the entire verification for **each** requested
tuple, then seeks the verified local encoding under the same deadline. It
validates tuple width, types and NULL policy even for an empty baseline.
The count applies only to the selected snapshot; this is not an index-only
optimization, a reusable grant, or an integrity decision.
`CountsAt` amortizes that protected scan over one batch of up to 4,096
tuples. It opens at most one iterator on the reconstructed run, retains
input order and duplicates, and discards all counts on any tuple or cleanup
error. A second call performs a new protected scan.

With `MaximumRuns` greater than one, the manager also verifies complete baselines whose key ranges
together cover the scan. `ReadIndexRows` preflights every run's scope and their combined lengths
against the configured run budget and remaining source budget before fetching run payloads through
the cache. Each file must also fit the caller's reconstruction buffer, but their sum need not.
The retained key/count payload still has to fit that buffer. Closure discovery is separate. The verifier visits descriptors in minimum-key order,
not manifest precedence order. Each must account for the exact slice of sorted full-scan counts
in its range, including both endpoints. It recreates each SSTable in the same scratch buffer and compares
all bytes; no key may be left over. Only then may a batched lookup binary-search the verified scan
counts. Ranges may overlap only if each independently reproduces every current count in its range;
even a superseded count must match. General replacement history and tombstones remain outside this profile.
`CheckStored` and `ReadFlatIndex` retain their single-run ceiling.

UNIQUE NULLS DISTINCT and MATCH SIMPLE FK indexes omit any key containing NULL;
PK NULLs are rejected before indexing. A NULL bucket must not invent references
or duplicate conflicts. Parent/child types must have identical non-null equality
representations, while their nullability may differ. Cross-table probes use
the target index's bound codec/schema after applying the FK's ordered mapping.
Unsupported or incompatible mappings use a proven equivalent scan or fail,
never an approximately encoded probe.

Type promotion, requiredness changes, key order/collation changes, or changed
constraint semantics invalidate old run encodings and require rebuilding (or
explicitly returning to scan mode). Metadata-only rebinding may reuse runs
only when the complete logical rows and indexed key-schema/semantics are
unchanged, as for snapshot expiration that preserves the current data.
Merely changing `metadata_sha256` in a wrapper is not sufficient.

Apply old/new row-image counts for every insert, update, delete, merge,
cascade, and restore; validate counts and never permit underflow/overflow.
Counts accelerate membership/uniqueness checks only. They cannot enumerate
affected child rows; v1 cascade execution still scans/stages those rows for
its full-table rewrite.

Verify the manifest before using its key bounds. Fetch bounded candidate
SSTable files completely and verify length/SHA-256 before decoding or trusting
filters; authenticated partial/block reads need a separate future gate.
A Bloom-negative in one run is not a negative for the complete manifest.
Missing/corrupt objects, unknown codecs, and failed fetches never mean zero.
Emit a typed `IndexUnavailable` diagnostic and telemetry; a fallback must scan
the exact verified data snapshot within the same resource/deadline budget.
If that cannot complete, fail closed. A writer using scan fallback must rebuild
or remove the unusable descriptor in its new catalog state, never publish it
as a valid index for changed rows.

`integrity.PlanScanUpdate` explicitly selects scan mode for one indexed UPDATE
target with no incident FKs. Its registered build and validation reopen the
original native rows and check local constraints without querying a run. A
matched overwrite removes all target descriptors in the same catalog edit;
the receipt binds both descriptor sets. No match builds nothing. The original
descriptor must still be resolvable for closure registration: this path does
not recover from missing or corrupt index objects.
`integrity.PlanScanMerge` applies the same descriptor policy to keyed MERGE.
It registers the target and any distinct source at one record and rechecks
both under fresh READ. Only a changed target row bag gets a replacement.
The source's metadata, constraints and index descriptors remain unchanged.
`PlanScanChildUpdate` and `PlanScanParentUpdate` extend scan mode to the
existing single-writer FK profiles. They scan both registered participants
and apply the same FK timing and action rules as the corresponding unindexed
writer. Only the target loses descriptors; neither planner permits a second
write, infers READ permission on the peer, or permits an incoming cascade.

Build row metadata first, then index manifests bound to its digest, then the
validation receipt and catalog proposal. Iceberg metadata has no back-reference
to these manifests. All data, definition, cascade, and index changes publish
through one catalog CAS. Index rebuild/compaction is an owner-executed normal
transaction; cached or separately uploaded runs cannot advance index visibility.

Index objects participate in attempt inventories/namespace protection,
current/history/registered roots, and sealed GC exactly like managed data.
Their rebuildability does not permit early deletion. A scan fallback registers
the verified row-data closure it actually needs; GC still conservatively protects
advertised index roots and aborts destructive work if one cannot be resolved.

### Versioned write-through hot cache

Use a bounded per-instance memory cache with an optional disposable disk tier.
Entries and handles are immutable; each caller has its own reader/handle and
eviction cannot remove an artifact still in use. Account for resident bytes,
in-flight fills, replay buffers, local files, and handle counts in instance
admission. Cache loss/eviction is normal and never loses a committed write.

The raw-byte object cache uses `model.ObjectKey` containing the complete location
and expected SHA-256. Its handles expose only the verified original bytes, not
a decoded message or a promise about its interpretation; identical bytes can
therefore share a raw entry across consumers. Every decoder still checks its
expected message type and supported format version. A raw hit cannot bypass
that validation.

Decoded/typed object-cache keys additionally include the interpretation and
format version; raw-byte identity is not sufficient for them. Cache only
objects with a verified immutable identity. Key-count entries also include
table/constraint UUIDs, manifest digest, codec version,
and encoded key. Both positive and negative counts are versioned. Apply the
current attempt's private deltas before using a cached base count; pending
duplicates and zero tombstones must survive deferral and repeated updates.

After a confirmed immutable Blob upload, or verification of an identical
existing object, writers may populate the shared immutable-object cache.
Unconfirmed uploads stay private and cannot satisfy durable preparation.
Prepared manifests/cache entries are not published table state: public name
resolution still starts at the committed catalog pointer. Private row/key
overlays remain attempt-scoped. Never acknowledge a write based on dirty
cache state; Blob persistence and the catalog CAS determine commitment.
Cache admission/fill failures are observable but cannot reverse or obscure an
already durable commit.

Every caller independently passes current authorization and lifetime admission
before using cached data. No TTL cache establishes the current pointer/ETag,
ACLs/grants, generation, lifetime registry, deletion tombstones, or transaction
outcome. Parsed immutable snapshots may be reused only after a fresh authoritative
pointer selection. A cache hit by itself never extends a registration, revives
a cursor, or allows admission of expired/tombstoned data; the public cache's
[read-root borrow](#read-roots-and-borrows) that every hit requires renews its
caller's live registration explicitly and refuses an expired one. Immutable
versioned keys avoid a distributed invalidation protocol; stale versions remain
merely evictable bytes.

The initial shared cache covers Go-side immutable metadata/manifests and
constraint indexes. DuckDB's native Azure filesystem is a separate I/O path;
do not claim its Parquet reads use this cache or Go singleflight automatically.
Shared Parquet caching requires a proven binding/filesystem integration with
the same identity, lifetime, and isolation rules. Until then, measure native
DuckDB reads separately and leave them remote.

### Singleflight and cancellation

Use `github.com/gostdlib/base/concurrency/sync.Flight` to coalesce concurrent
immutable metadata/manifest/SSTable fetches for the same full object identity
within an instance. Do not coalesce mutable control/current-pointer reads
across admissions: a late joiner could otherwise receive a pre-revocation
view. There is no cluster-wide fetch lock or credential forwarding.

Producer work has its own bounded service-work context; waiters honor their
own cancellation, authorization, and registrations. One canceled waiter cannot
cancel work needed by other valid waiters. Share immutable values or independent
handles, never a shared consumable `io.ReadCloser`. Bound distinct flights,
waiters, transfers, retry duration, and memory/disk reservations.

For GC-eligible objects, a flight's entire I/O lifetime must remain covered by
live root protection. Borrow/pin references to participating registrations;
handoff may use another already-registered covering root, never an expired pin.
On loss of the last covering registration/waiter, cancel and join I/O before
releasing protection. Pre-admission gate-protected reads must not create a
flight that outlives that gate without established registration coverage.
Permanently retained catalog/evidence objects do not need an extra data pin.
Cache locks and flight bookkeeping never span Blob I/O or wait for network
delivery. Failures propagate as errors, not cached absence.

`make test-cache-model` runs `service/cache`'s test-only, finite ownership
model of these rules, a narrow preimplementation step toward the index/cache
suite's cache-isolation and accounting invariants, not the cache or that suite.
Under trusted fixture authorization, explicit upload confirmation, atomic steps
and fixture capacities, it exhausts the enabled interleavings within each of
four fixed fixtures over two immutable objects, an expected digest that differs
at one of their locations, two physical cache-file slots and at most three
callers. Each fixture fixes its callers' keys and authorization, permitted
cancellation or expiry events and capacity; the model does not enumerate every
combination of those choices. An oracle that never reads
the policy's guards checks each transition for full-identity hits, shared
entries of only confirmed and verified bytes, each caller's own admission, a
worker-owned offer that a handoff transfers or disposes of exactly once,
independent caller pins, eviction that keeps pinned bytes, and charges that
match retained bytes within the capacity. Reachability goals, including a
failed cleanup that keeps its bytes and charge and a cold refetch after
eviction, must be met, and each single guard removal must yield a replayable
counterexample. It never calls
`cache.New`, `Get` or `Publish` and runs no `sync.Flight`, whose pinned `Do` and
`DoChan` accept but do not consult their context; the [public cache
runtime](#public-cache-runtime) below and its runtime tests exercise independent
waiter cancellation, producer and root handoff, flight capacity and
undelivered-result ownership. Production authority and lifetime providers,
live Azure, physical quota, native I/O and combined-load gates remain unmet.

`service/cache`'s private `entry` is a local leaf of the [public cache
runtime](#public-cache-runtime) below, which builds one for each verified fill
or publish: a memory entry over an exclusively owned, immutable byte slice that
the runtime verified itself, or a disk entry through `newEntry`; both fill
through the `fetch` leaf's shared bounded drain. `newEntry` validates its
required arguments, a nonempty seal buffer that its caller lends and keeps
charged included, then seals one caller-owned `staging.File` with
`File.SealWith` through that buffer alone, allocating none of its own, and
returns only after every read into it has finished. It accepts the file only
if the sealed size and SHA-256 equal a trusted, confirmed `model.ObjectRef`'s;
its key is the reference's unnormalized location and digest. A size or digest
that differs is
a permanent storage `ObjectUnavailable` error, and every failure leaves the
sealed or unsealed file's cleanup with the caller. On success the entry owns
that cleanup and the whole ceiling stays reserved; a `Scope` that created the
file must stay open until the cleanup succeeds. `acquire` refuses an evicted
entry with a permanent `InvalidArgument`, a done context as a request error and
a full per-entry handle bound as a retryable `ResourceExhausted`, and otherwise
pins the entry for one read-only handle that keeps only a cancellation-free
view of its context. A handle's first `Close` releases its pin; its retained
reader then fails with a permanent `InvalidArgument` while other handles keep
reading, and reads otherwise preserve the file's exact `io.EOF` and
classification. Eviction is logical: once the entry is evicted and holds no
pin, it calls `File.Close`, and never again after one succeeds; a failure is
returned unchanged and leaves the cleanup pending with its whole charge for a
retry by a later eviction or `Close`, though the failed `File.Close` may
already have closed the descriptor or removed the name. A retry makes only the
steps that `File.Close` still lacks, and its permanent descriptor or directory
close failures recur and keep the charge. Locks run handle, then entry, then
the file's own lock, and reads and cleanup are synchronous local I/O that
cancellation does not interrupt.
`make test-cache-entry` runs these contracts over real staging files in
private temporary directories and the actual ledger, with a private backing
wrapper for read and cleanup faults and joined schedules against a held read
or cleanup. The runtime adds `hold` and `share`: a delivery pin, taken while
the index keeps the entry resident, lets a fill hand an entry that an eviction
raced to its waiters, and `share` serves an evicted entry only while such a pin
is held. The entry itself has no Blob confirmation, Flight, root handoff,
registration or authority, physical quota or native I/O.

`make test-cache-flight` runs `service/cache`'s test-only Flight runtime probe:
five tables of fixed, table-driven probes, twelve rows in all, of the actual
pinned `sync.Flight`, keyed by complete `model.ObjectKey`s, over that entry,
real staging files and the actual ledger. It is not a production coalescer and
adds no production code. Each callback submits one `newEntry` build as a job,
through a Group of its own, to the Limited pool that all of the probe's builds
share, under a bounded producer context, never a waiter's, and joins that job
with the Group's `Wait`, which ignores cancellation, before it returns; it sets
the outcome itself, without a second `Set`, of a job that the pool declined or
that the ended producer context kept from running. Callers share only a
borrowed `*entry`, never a handle. Only the cancellation and capacity schedules
run each caller as a Default-pool job that receives under its own context and
acquires its own handle; the key and recovery schedules receive every result
and acquire each caller's handle on the test goroutine, and the shutdown
schedule receives its results only through the teardown join and acquires no
handle. A duplicate registered while the build is held joins it, while
another location or expected digest runs its own build; a
waiter canceled while the build is held exits as the producer context stays
live and another waiter later reads, and one canceled once its result is
buffered receives it as `ResultOKCanceled` and is refused a handle without
retiring the entry; a held producer slot does not stop Default-pool waiter or
control work; after a shared failure, or eviction and cleanup of a shared
entry, a fresh call of the key runs fresh work; and a close under an
already-ended cleanup context, before any result is received, ends the producer
context, joins every accepted job and every result, and only then disposes of
every file and entry, whether the shared build was still held, and is refused,
or had built an entry whose results nobody received. `DoChan` never closes its
result channels and buffers one result per participant, so the probe's teardown
joins every call's result, an abandoned waiter's included, without a bound and
whatever its cleanup context, before it evicts an entry or closes a file; only
the test process's timeout bounds that join, and no local I/O is claimed to be
cancelable. It owns each file until `newEntry` accepts it and each entry until
every result is received. Its Limited pool bounds only its own builds, not
`DoChan`'s goroutines or any instance-wide count of flights, waiters or
handles. Its `ResultOKCanceled` schedule relies on the pinned Flight's sending
results in registration order, and a received result does not join the
Flight's goroutine. Its cold rebuild is a caller's fresh call, not an index's
loss and recovery. It has no root registration, handoff or last-root
cancellation, production waiter cancellation or shutdown, authority or lifetime
provider, Blob confirmation, index or fill path, physical quota, DuckDB or
native I/O or combined load; the [public cache runtime](#public-cache-runtime)
below, not this probe, is the runtime evidence for Flight ownership.

`service/cache`'s private `fetch` is a synchronous leaf that reads one
immutable Blob object into a staging file and hands it to `newEntry`; nothing
outside tests invokes `fetch` itself, and the Flight probe does not call it.
The public cache runtime's fills reuse its parts: the one `Get` and reference
check, the body's one `Close` attempt and its bounded drain, which the runtime
also applies to a memory payload and to `Publish`'s source, so their length,
end, digest and error rules are this leaf's. Its required arguments are a
`blob.Store`, a trusted, complete
`model.ObjectKey` whose location is in exactly the canonical form that the
Store reports, a fresh, empty, unsealed `staging.File` that its caller owns
exclusively and a positive per-entry handle bound. Invalid arguments fail with
a permanent `InvalidArgument` error and a done context with a request error,
both before `Get`. It calls the Store's `Get` exactly once, with the caller's
own context and the key's exact location, and never retries; a failure of
`Get`, a body read or the body's `Close` that is already classified is kept,
and any other, a raw context error included, becomes a retryable resource
`TemporaryUnavailable` error, since no error text is read. A `Get` with neither
a body nor an error is `Internal`. The returned reference must have the key's
exact location and digest and a size that is not negative, or the fetch fails
before any read with a permanent storage `ObjectUnavailable` error, so a key in
another location form fails as a mismatch. It reads the body into one fixed
32 KiB scratch buffer and appends each read with `File.Write`, and then lends
that same buffer to `newEntry`'s seal, so the reported
size sizes no allocation and the file's ceiling, refused with staging's
permanent `ResourceExhausted` error, bounds the appends. Only an exact
`io.EOF` after exactly the reported size ends the body: bytes past it fail with
a permanent `ObjectUnavailable` error before they are appended, a shorter body
with a retryable one, as the Blob store's own verification classifies a short
stream, and a wrapped or joined `io.EOF` is a read failure. The short-body
error that `fetch` creates carries warning-level log metadata. A read count
outside the buffer is `Internal`, and 100 consecutive reads that report neither
a byte nor an error fail with a retryable error that keeps `io.ErrNoProgress`.
A read's own failure wins over its bytes, a size mismatch and a cancellation
meanwhile. The context is checked before each read and after each read that
does not fail, and once it has ended that read's bytes are not appended. Every
non-nil body, even one returned beside an error, gets exactly one `Close`
attempt, even after cancellation; a failed `Close` is joined after any earlier
failure, is never retried and keeps `newEntry` from being called, so the file
stays unsealed. Only after a clean end and `Close` does `fetch` pass `newEntry`
the key's location and digest and the verified size, and the seal then checks
the file's size and SHA-256 independently. Every failure returns no entry and
leaves the file, its appended bytes and its whole reservation with the caller,
the file sealed only once `newEntry`'s seal has started; on success the entry
alone owns the file's cleanup. `fetch` has no time bound, interrupts nothing
that has started and starts no goroutine. It proves no authorization, catalog
reachability or deletion protection: its caller must have authorized the read
and must keep a valid durable root protecting the object from before `Get`
until `fetch` returns. It takes no registration and has no admission,
coalescing, index, instance-wide handle budget or disk-use or concurrency
bound. `make test-cache-fetch` runs `TestFetch` under the race detector over a
private fake `blob.Store` and scripted bodies, real 96 KiB-ceiling staging
files in private temporary directories, the actual ledger and actual entry
reads, eviction and cleanup. It checks exact `Get`, read and `Close` counts,
the retained file, bytes and charge after every failure before the test's own
cleanup, and a deliberate compound fault of a classified read failure and a
failed `Close`. The Flight probe runs no `fetch`, and `TestFetch` runs no
Flight. Neither makes a live Azure, Blob SDK or transport, root registration or
handoff, production authority or lifetime provider, physical quota, native I/O
or combined-load claim.

`service/cache`'s private `budget` is a shared bound on the logical handles
acquired through it across entries, not on workers, descriptors or bytes.
Only the private index below constructs one, and each public `Cache` owns one
index whose budget `Args.Handles` sizes, so it bounds that cache's hits and
deliveries; a direct `entry.acquire` or another budget takes none of its
slots, so it is no bound across caches or other handle owners. The runtime
adds `share`, which acquires through `entry.share` under a delivery pin.
`newBudget` takes the context and one required
positive limit; a limit that is not positive is a permanent `InvalidArgument`
before anything is allocated, and a done context a request error. Its slots
are the pinned base `sync.Semaphore`. `acquire` refuses a nil entry with a
permanent `InvalidArgument` and a done context with a request error, then
reserves a slot without waiting: a full budget is a retryable resource
`ResourceExhausted` error with warning-level log metadata. Only then does it
call the entry's own `acquire`, whose per-entry bound and refusals still apply;
a refusal releases that reservation and is returned unchanged. Slots have no
queue or fairness, a pending reservation can make a concurrent acquisition
fail, and the context, checked before the reservation and under the entry's
lock, interrupts neither the wait for that lock, which may last through a
cleanup, nor anything after; its later cancellation neither closes a handle nor
frees its slot. The returned handle passes reads, size and every `Close` through
to the entry's handle and holds its slot until that handle's first `Close`
returns, whether its cleanup succeeded or not: that `Close` has already
released the pin, so the slot is reusable while a failed cleanup keeps the
file and its whole charge. The handle's own mutex runs its Closes one at a
time; every later `Close` still calls the entry handle's to retry a pending
cleanup, returns its error unchanged and releases no slot. No budget lock spans
an acquisition, read or `Close`, and the budget owns no entry or file, starts
no goroutine and evicts, reserves or refunds nothing. `make test-cache-budget`
runs the `TestBudget` tests under the race detector over real entries, staging
files in private directories and separate ledgers: shared exhaustion and reuse
across entries, rollback after an entry's own bound and after eviction shown by
a later acquisition, a canceled acquiring context, a refused cleanup whose
freed slot a replacement takes before a repeated `Close` retries the cleanup
without freeing that slot, and joined schedules in which the slot stays in use
behind a held read and a held cleanup. It makes no registration, authority,
descriptor or physical quota, native I/O or combined-load claim.

`service/cache`'s private `index` is a caller-driven owner of already-verified
entries, each resident under its complete `model.ObjectKey`: the location
exactly as given, never normalized, and the digest, whose all-zero value is an
ordinary one. Each public `Cache` constructs one, whose counts are
`Args.Entries` and `Args.Handles`. `newIndex` takes the context and two required positive counts, the
most entries that the index owns at once and the slots of the one `budget` that
it constructs; a count that is not positive is a permanent `InvalidArgument`
before anything is allocated, and a done context a request error. Every method
of a nil or zero index, and a lookup or eviction of a key without a location,
is a permanent `InvalidArgument`. `offer` transfers an entry only when it
returns true and no error. It refuses a nil or zero entry, one that is evicted
or cleaned up, one that holds a pin, one that the index already owns and a
closed index, each with a permanent `InvalidArgument`, and a done context with
a request error. A different entry resident under the exact key makes the
candidate an ordinary duplicate, returned false with no error even when the
index is full; otherwise a full index is a retryable resource
`ResourceExhausted` error with warning-level log metadata. A refusal or
duplicate transfers no ownership and changes neither the candidate nor the
index: a candidate that the index already owns stays the index's, and the
response grants its caller no right to evict or use it, while a caller-owned
candidate stays the caller's, which still owes any eviction that it owed before.
Nor does either make anything usable: a candidate that was readable and charged,
such as a duplicate or one that a full or closed index or a done context
refuses, stays so, while a nil, zero, evicted or cleaned-up one is no more
usable than it was. After a transfer the caller must not use
the entry or its file again. `lookup` is local: a miss returns the nil handle
and no error and shows no durable object absent, and a hit grants no
authorization, registration or object lifetime. It acquires every hit through
the shared budget under the index's lock, so the budget's exhaustion and the
entry's own bound both apply, and a refusal returns the nil handle. `evict`
detaches the resident entry at once, so later lookups miss and a later offer
may make another entry resident under the key, and then makes one
`entry.evict` attempt outside the index's lock, returning its failure
unchanged. The index keeps owning a retired entry, and counting it against its
limit, until it observes the entry's cleanup succeed: an open handle keeps
reading and keeps the file and its whole charge, and a failed cleanup stays
pending. `reap` retries each retired entry's cleanup once, joins the failures
and forgets each entry whose cleanup it observes. `close` refuses every later
offer and lookup with a permanent `InvalidArgument`, retires every resident
entry and makes that pass; it returns a cleanup failure unchanged, a retryable
resource `TemporaryUnavailable` warning while a pinned entry remains and nil
only once the index owns no entry, so the caller retries it and keeps any
`Scope` that created the files open until then. Locks run index, then entry,
then the file's own lock; the index's lock spans only its fields and a resident
entry's acquisition, never a candidate's inspection, a read or a cleanup, and
cancellation interrupts neither a lock wait nor a cleanup. For the runtime the
index also reserves places with `claim`, consumed exactly once by `install`,
`unclaim` or `discard`; a full index's `claim` reaps once and then retires
resident entries first in, first out, its one eviction policy, and a pinned
retiree keeps its place until its last handle closes. `install` transfers a
fresh verified entry in every case and retires it as a duplicate when another
entry is already resident, and `pin` takes a delivery pin under the index's
lock. The index has no expiry or LRU policy, starts no goroutine and
cannot detect an entry offered to two indexes or one object named by two
locations. `make test-cache-index` runs the `TestIndex` tests under the race
detector over actual entries, real staging files in private directories,
separate ledgers and the `faultBacking` wrapper: constructor bounds, transfer
and refusal rows that check that the resident entry offered again stays the
index's and that every non-nil, nonzero candidate that the test owns and the
index does not accept stays the test's and, unless the test evicted it, readable
and charged, hits and misses against the shared and per-entry bounds and slot
reuse, pinned and refused evictions whose file and charge remain until a
cleanup succeeds and whose place remains until the index observes it, close's
pending and refused results, and joined schedules in which a cleanup held at
its backing's `Close` blocks neither a same-key or other-key offer nor lookups
and reads. Its tests make no `Cache` or root, registration, authority, fetch or
Flight composition, configured memory or disk limit, physical quota, live
Azure, native I/O or combined-load claim; the runtime tests below cover the
compositions that exist.

### Public cache runtime

`cache.New` builds a cache from required `Args`: the Blob store, a trusted
parent `Directory`, a positive `MemoryBytes`, a `DiskBytes` that is not
negative, positive `Entries`, `Handles`, `Flights` and `Waiters` counts, a
positive `FetchTimeout` and, when `DiskBytes` is positive, the composition's
shared `disk.Ledger`. Invalid arguments fail with a permanent `InvalidArgument`
and a done context with a request error, both before anything is created.
`Entries` bounds the objects that the cache owns, resident or retired, and the
places of loads in progress, independently of `Handles`; an empty object still
takes a place. The cache is memory first. Each load's scratch buffer holds the
smaller of 32 KiB and a quarter of `MemoryBytes`, but at least one byte, and an
object is held in memory only if it fits `MemoryBytes` beside one scratch
buffer. The memory account charges every scratch buffer, every payload being
filled and every memory entry, resident or retired, until its cleanup, and the
payload is allocated only after its charge succeeded. A disk load's scratch
buffer is also the only buffer of its spill file's `File.SealWith`, and its
charge is refunded only once that seal has returned, success or failure, so
sealing reads into no uncharged or additional read buffer; the account does not
cover the seal's hash state or its error values. With `DiskBytes` zero the
cache creates no staging `Scope` and performs no file system operation at all.
Otherwise `New` creates one fresh private `Scope` under `Directory`, which alone
creates the cache's files; it adopts or removes no other directory. Each spill
file's ceiling is charged both to `DiskBytes` and to the shared Ledger, and the
spill charge returns only once the file's own `Close` has succeeded. Pressure on
entries, memory, disk or the Ledger retires the resident entry that became
resident earliest, first in, first out, and tries again, at most `Entries`
times; a pinned retiree keeps its bytes, charges and place until its last
handle closes. An object that fits no enabled tier is a permanent request
`ResourceExhausted` error before any read, and momentary exhaustion a retryable
resource `ResourceExhausted` error. Byte and count arithmetic is checked for
overflow.

`Cache.Get` takes `GetArgs`: the complete key, the caller's
`*catalog.ReadRoot` and the caller's fresh `auth.Credential`. Every Get, hit or
miss, first borrows the key from the root, as [read roots and
borrows](#read-roots-and-borrows) describes: the root authenticates the
credential as its principal, checks the current grants and durably renews its
registration. The cache never retains the credential and delivers bytes only
while that borrow is live. A hit is delivered at once through the index's
handle budget. A miss joins the one fill of its key in progress or starts a new
fill generation, bounded by `Waiters` waiting reads, which count a caller that
left until its fill settles. Each generation is its own `sync.Flight` key, so a
later generation never receives an earlier one's outcome, and a key's new
generation starts only after an abandoned predecessor's I/O has joined, so no
abandoned fill's I/O duplicates a live one's. Each waiting read's request job
parks on the Default pool, outside the producer bound, and calls the Flight's
synchronous `Do`, whose context the pinned Flight ignores; the one producing
callback submits the fill's I/O to a Limited pool of `Flights` slots, under the
fill's own context, which derives from the cache's, never a caller's, and ends
at `FetchTimeout`, and joins it through a Group before it returns. The fill
makes one Blob `Get` and checks the returned reference, then verifies the
body's exact length, its exact `io.EOF` and its SHA-256 through `fetch`'s
drain before an entry becomes visible; every non-nil body gets exactly one
`Close` attempt, even after cancellation.

The borrows of a fill's waiting reads cover its I/O. A read that stops waiting,
because its context ended, its borrow lapsed or its root's `Close` started,
closes its borrow at once only if another waiting read's already-admitted, live
borrow of the same exact key still covers the fill. Otherwise it leaves its
borrow to the fill, which is canceled and closes each borrow so retained only
once its I/O, including the body's `Close`, has joined. A root's `Close`, which
waits for its borrows, therefore cannot release a registration while the cache
reads under it, and one read's departure never cancels a fill that another live
borrow covers. A read that leaves returns at once; the cache keeps its seat,
job, retained borrow and any result until they join, and closes a handle made
for a read that already left. A delivery requires the read's context, a live
borrow and an entry whose verified length equals the length the root's closure
recorded, unless that is unknown; a mismatch is a permanent storage
`ObjectUnavailable` error. A delivered `Handle` owns the borrow, checks it
before and after each read, withholds and zeroes a read whose borrow lapsed
during it, runs its reads and `Close` one at a time and closes the borrow on its
first `Close`. No cache lock spans Blob or file I/O, a wait, a join, an index
or entry operation or a borrow's `Close`.

`Cache.Publish` warms the cache after a confirmed upload; it is not a Blob
write or a transaction outcome. Its caller guarantees that the object of
`PublishArgs.Object` is its own confirmed immutable upload or a verified
identical object: a `model.ObjectRef` proves nothing about Blob state, so that
confirmation is the caller's trust boundary. Publish reads exactly the
reference's length and then exactly `io.EOF` from the caller-owned
`blob.Reader` under the call's context, verifies the SHA-256 and only then
installs the entry. It never closes the source, grants no read authority,
leaves a resident key alone without reading, and its error never reverses or
reclassifies a durable outcome that its caller observed. A Publish concurrent
with a fill of the same key may read the object a second time; one entry stays
resident and the verified duplicate is retired.

`Cache.Evict` retires the resident entry of its key and retries every pending
cleanup. `Cache.Close` refuses later calls, cancels every call and fill, waits
until every fill's I/O and body `Close`, every parked job and every watcher has
joined, and only then closes the borrows that fills retained; it then retires
every entry, retries every cleanup and, once the cache owns nothing, closes the
disk tier's `Scope`. A wait that its context ends, an entry that an open handle
pins and a failed cleanup each return an error that leaves the cache closed and
keeps its remaining entries, charges and `Scope` for a later `Close`. Every
failed cleanup stays owned, charged and counted against `Entries` until a retry
succeeds. The cache never closes a caller's read root.

`service.compose` creates one `disk.Ledger` from the configured temporary
storage total and headroom and passes it, `config.CacheLimits` and the fetch
timeout to `cache.New`. The engine, transaction and cluster owners are still
placeholders that receive the raw limits, so the Ledger accounts only for the
cache's declared bytes: no combined, all-owner or physical disk quota is
enforced. The cache's `Directory` is the configured temporary root itself, so
its `Scope` is a fresh randomly named directory there, not yet the per-instance
`cache/` directory of the layout below, and the application's placeholder
partial-close path does not yet close a cache whose later composition failed.

`make test-cache-runtime` runs the catalog's `TestProtect`, `TestReadRoot...`
and `TestCacheRuntime...` tests and the cache's `TestNew` and `TestCache...`
tests under the race detector. The catalog tests run an actual `Store` over the
package's in-package fake Blob, policy and control fixtures and its injected
clock, and an actual `Cache` whose `Get`s borrow from actual read roots: hits
that are refused once grants are revoked, a credential is forgotten or
another principal's, a root is closed or its registration expired; a captured
location with another digest, an uncaptured key and stored bytes that no longer
match their digest; a held Blob body across which the `Close` of the root
whose reader started the fill durably releases after handing the fill to
another root's already-admitted reader, whose seat a waiter-bound refusal
shows, while that reader receives the verified bytes of the fill's one Blob
`Get`; a last root whose `Close` cannot release until the body's `Close` has
joined; and handles whose reads fail past their borrow's stop or once their
root is closing. The cache tests run actual caches over a fake `blob.Store`
and fake leases: hits and misses, classified fill failures, handle checks,
cover handoff and retention, independent producer capacity with parked
waiters, close with held fills and held handles, a duplicate fill beside a
`Publish`, `Publish` verification, first-in-first-out eviction, cleanup
retries, the disk tier with a shared Ledger, a spill whose seal, whether it
succeeds, reads other bytes or ends with its context, rereads the file into the
load's own scratch buffer while the memory account holds that buffer's charge
at each of the seal's context checks, and
a memory-only cache that never
touches its directory. `make test-cache-model`'s `TestModelCacheHandoff...`
tests add a bounded interleaving model of the lease handoff, with one
counterexample per removed guard; the model alone proves nothing about the
runtime. None of these is live Azure, a production authority or lifetime
provider, a physical or combined disk quota, native DuckDB I/O or combined
load, and those gates remain unmet.

## Query Execution

### Query request

The protobuf request contains a typed query plan:

- Logical table references and aliases.
- Selected column references.
- Typed literals.
- Join type and join predicates.
- Filter expressions.
- Grouping and aggregate functions.
- Ordering expressions and direction.
- Limit and offset.

Expressions use protobuf `oneof` fields rather than free-form text. Operators,
join types, ordering directions, and functions are enums. Version 1 includes an
explicit function allowlist and has no "raw expression" escape hatch.

The compiler:

1. Validates the plan's shape, depth, node count, and resource limits.
2. Resolves every logical table against one lifetime-registered catalog
   snapshot, or the transaction's private overlay.
3. Authorizes every resolved table using current admission ACLs.
4. Resolves every column against the pinned Iceberg schema.
5. Constructs one query with `gostdlib/db/sqldb.Builder`.
6. Adds only compile-time constant SQL through `Builder.Add`.
7. Adds generated, collision-free engine binding names with `Builder.Ident`.
8. Adds each literal and metadata location with `Builder.Value`.
9. Adds structural choices with `Builder.Keyword` or trusted enum mappings.
10. Returns `safe.Query` and copied bound arguments.

Logical identifiers retain exact case and Unicode. DuckDB compares even quoted
identifiers using ASCII-case-insensitive rules, so quoting alone cannot implement
this contract. Resolve caller aliases and columns before SQL generation, using
exact names and stable table/field IDs. Reject duplicate logical aliases in the
same scope, but allow distinct bindings such as `Orders` and `orders`.
Give each binding a generated name such as `_if_t0` and each bound field a name
such as `_if_f17`; self-joins have separate binding IDs. User names never serve as
engine binding identities. Qualify every field reference by its generated
binding; derived relations receive their own collision-free projection names.
Resolve references to logical output aliases before generation, not through
DuckDB's case-insensitive alias lookup. Map result columns back by projection position and
the resolved output schema, preserving requested labels rather than accepting
DuckDB's automatic name deduplication.

The scan bridge must establish a lossless bijection from the pinned Iceberg
field IDs to engine columns *before* name-based binding can merge columns.
Native `iceberg_scan` is allowed only when the pinned integration proves that
its output preserves those fields and exposes a verified ordering/mapping.
An unverified ordinal, case-insensitive name lookup, or renaming after values
have already been conflated is not a mapping. Otherwise use a gate-approved
field-ID-aware Iceberg/Arrow scan bridge that assigns generated names before
DuckDB registration. If neither route is proven, return `UnsupportedSchema`
before execution or publication; do not silently restrict, fold, or merge names.
Create, evolution, and restore must check that the resulting schema has a
supported read/write mapping.

The same binding layer serves predicates, CHECK expressions, joins, key/FK
validation, cascades, and mutations. Parquet output must carry the intended
Iceberg field IDs, with a verified reverse mapping; internal engine aliases
must not rename the catalog schema or lose field identities. Interoperability
gates cover `x`/`X`, nested names where supported, joins of case-distinct tables,
renames/drop-and-add/reordering, old snapshots, and copy-on-write round trips.

Each native pinned table is introduced as a common table expression whose
metadata location is a bound value and whose complete column list comes from
that verified field-ID mapping. The caller never supplies a Blob path or
metadata location.

For example, the compiler emits the shape below while binding both the metadata
location and filter value:

```sql
WITH "_if_t0" ("_if_f1", "_if_f2", "_if_f3") AS (
    SELECT * FROM iceberg_scan(?)
)
SELECT "_if_f1", "_if_f2"
FROM "_if_t0"
WHERE "_if_f3" = ?
```

Here the scan gate has verified that the three output positions correspond
to field IDs 1, 2, and 3; the CTE column list alone does not establish that fact.

Every identifier segment is quoted separately. A logical name such as
`sales.orders` is never passed to `Ident` as one dotted string.

### Safe DuckDB adapter

The DuckDB dialect uses:

```go
var duckDBDialect = sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent)
```

The builder keeps the default identifier deny list and may add DuckDB-specific
dangerous keywords for defense in depth. Quoting is the primary identifier
defense; values are always bound.

The engine boundary is:

```go
type Statement struct {
	Query safe.Query
	Args  immutable.Slice[any]
}

func (s Statement) validate() error

type Engine interface {
	Query(ctx context.Context, statement Statement) (Rows, error)
}
```

`Statement.validate` rejects `!Query.IsSafe()`. No production package calls
`safe.NewUnsafe`, and a repository check fails CI if it appears outside an
explicit security test.

The implemented compiler subset emits `SELECT` over no source or one already
bound relation (`_if_t0`, `_if_f<id>`). It requires the exact logical binding
and its complete top-level field map and resolves names before emitting SQL.
It does not open metadata, establish that native mapping, or run DuckDB. Its
Boolean, int32, int64, finite float32/float64 and string literals are cast positional parameters.
DATE literals add a bound signed day count to the Unix epoch; native DATE projections accept civil
years 0001 through 9999 and return UTC epoch days. TIME literals add a bound integer microsecond
interval to midnight. The collector requires the native driver's UTC day 0001-01-01 and exact
microsecond precision, so `24:00:00` cannot be mistaken for midnight. Flat Parquet TIME requires
INT64 with a local microsecond TIME annotation, not a bare integer or a nanosecond value.
Flat Parquet UUID requires a UUID-annotated 16-byte fixed column. Bare fixed bytes
do not become a UUID, and a UUID is not variable binary. The local query compiler
binds UUID literals as canonical text cast to native UUID; the collector checks
UUID column metadata and the sixteen returned bytes.
TIMESTAMP and TIMESTAMPTZ literals in civil years 0001 through 9999 bind
signed BIGINT microseconds to DuckDB's `make_timestamp` and `make_timestamptz`
respectively, without casting between the two kinds. The collector checks the
exact native column type even for empty results; non-NULL driver times must be
UTC, in range and microsecond aligned. CSV prints the timezone-free calendar
without a suffix and the UTC instant with `Z`. Flat Iceberg data files store
both types as signed INT64 with a microsecond timestamp annotation. Its
UTC-adjusted flag must agree with the Arrow type and selected field. Reading
does not convert units or time zones. CSV seed input requires the same text
as export, with all six fractional digits.
Dates support ordering and MIN/MAX without an integer cast;
equality and inequality (including null-safe comparisons) require matching
types; NULL tests and Boolean `AND`, `OR` and `NOT` compile without folding
their operands. Filters must be Boolean. `ORDER BY` resolves each expression
in the same input scope (never by output label) and emits the normalized
direction and null placement explicitly. `LIMIT` and `OFFSET` are bound
signed-64-bit row counts; larger wire values are unsupported. An absent
limit differs from zero. These clauses shape the result, not a guarantee of
bounded native work or cursor backpressure. Other plan shapes fail closed.
`make test-query-compile` checks generated SQL and argument ownership.

The optional `make test-duckdb-native` target exercises the compiler output
through the candidate Go binding and the pinned `sqldb` adapter: bound types
and NULL comparisons, and case-distinct fields mapped to distinct physical
columns in two isolated in-memory databases. Only opt-in tests import
the native driver, using the separate module's graph. `make test-duckdb-iceberg` separately prepares
`iceberg_scan(?)` and binds exact old, new and quoted local metadata paths
from a real two-snapshot fixture. The independent reader and DuckDB agree
on the rows. In a second flat fixture a rename, promotion, field reorder and
same-name replacement preserve the independent values and types in both
the retained and new data files. In a third, ordinal aliases in the known
field-ID order distinguish `x`, `X` and `x_1` across a reorder. A fourth
fixture exports two columns from generated aliases in reverse ID order with
explicit Parquet field IDs. PyArrow checks the footer and both rows, PyIceberg
imports the file, renames and reorders a column and appends another file, and
DuckDB reads the expected values at both exact metadata paths. This proves
neither a general mapping nor a service export or publication. The ordinary native target also interrupts
an active query and reuses its connection, but the driver produced every
value of a 65,536-row probe before the caller fetched one. Do not implement
cursor backpressure by relying on `Rows.Next`. A lower-level probe found that
the native streaming buffer reduced read-ahead for a plain projection but not
for a sort on the same values. A streaming result flag is not a bound on
upstream operators, and the probe's deprecated native API is not the service
driver. Protected I/O, spill,
streaming and production binding remain gated.

`duckdb.ProjectWindow` bounds native input differently: the caller selects a
row window from an already materialized, frozen table, and only that window
is bound in the SQL statement. `Compiler.WindowRows` compiles columns,
literals and scalar expressions in input scope, which excludes aggregates
even inside predicates and `COALESCE`. It accepts no filter;
applying a global sort, DISTINCT, aggregate or LIMIT independently to each
window would change the answer. Each call closes its native rows before
returning a batch. It does not bound the scan that produced the input,
authorize a page, or implement cursor backpressure.

`service/tableio` also has two private, synchronous flat-file operations. The
writer maps input positions to positive Iceberg field IDs, not result labels.
It checks the typed bijection and required fields before creating one charged
staging file. Success transfers that sealed file, its length and its SHA-256
to the caller; failure attempts removal and leaves any refused cleanup with
the scope. Inputs are flat boolean, int32, int64, float32, float64, date, time,
microsecond timestamp and timestamptz, UUID, string and binary, at most 64 columns, 4096
rows and 4 MiB each of encoded schema and batch. The file has its own grant.
The reader takes one caller-protected `ReaderAt`, its confirmed size and a
selected schema without defaults. It checks footer IDs against the decoded
schema, resolves reordered and renamed fields by ID, promotes signed int32 to
int64 and returns NULL for an absent optional ID even if a retired field
has the same name. Both paths represent dates as signed days since 1970-01-01 in a
DATE-annotated INT32; an integer field cannot substitute for a date or vice versa.
Same-width reads of unannotated FLOAT and DOUBLE retain their IEEE bits.
Flat Parquet writers for table staging, local seeds and CLI exports disable dictionary encoding
for those two physical types so distinct NaN payloads in the same column remain distinct.
A FLOAT can widen exactly to a selected DOUBLE, except for NaN; DOUBLE
cannot narrow to FLOAT. A nullable ADD of either width retains the
old files and projects typed NULLs. An unordered, unpaged single-table projection
may select a float field alongside `IS NULL` or `IS NOT NULL` on a direct field,
without grouping, DISTINCT or HAVING. Those result expressions may combine direct field null tests
with `AND`, `OR` or `NOT` in both whole-table and windowed projections. A whole-table query may also filter
these rows with direct field null tests combined by `AND`, `OR` or `NOT`; windowed projections cannot filter.
Null tests inspect presence, not the floating-point value.
Every float in the supplied batch or window must be finite or NULL. This
does not add float keys or general floating-point expression support.
Schema-only ADD also accepts a nullable Iceberg decimal with its precision
and scale, or nullable fixed binary with its declared width of 1 through
4096 bytes. Existing fields in an ADD, DROP, RENAME, REORDER or bounded
rename/reorder sequence must fit the bounded read profile; none rewrites the underlying
Parquet fields. DROP still refuses unrecognized or unbound properties, statistics and retained layout
dependencies, and keeps duplicate rows that become identical after projection.
During registered binding validation `CaptureProjection` captures the selected
parent under fresh READ and `ReadProjectionImage` scans the replayed child's
metadata over the same files. Existing rows must project typed NULLs for the
new ID. Neither `CaptureFlat` nor `ReadFlatImage` admits more types for rewrites.
Metadata-only PROMOTE can widen decimal precision up to 38 without changing
scale. Registered binding validation compares the exact unscaled values at
the original precision; it never rounds or rescales to establish equivalence.
When writing flat Parquet, table staging and CLI result export use the same conversion from
validated base-ten coefficients to Arrow decimal128. Scale belongs to the field, not the
coefficient conversion; neither writer converts through floating point.
The same direct-field shape can bind fixed binary as a DuckDB BLOB. The
selected field supplies its width (never inferred from native bytes); a
non-NULL result of any other length is an engine error. Empty relations and
NULL results retain that type. Whole-table direct projections can deduplicate
fixed-byte values and order them lexicographically before LIMIT/OFFSET.
A direct projection may apply Boolean combinations of column null tests before deduplication,
ordering and pagination, including on decimal relations. Cursor windows
still refuse filters. A global aggregate query can also count rows, non-NULL direct fields
and distinct field values, or select lexicographic MIN/MAX of a direct field
without losing its declared width. The same combined column null tests
may restrict the aggregate input, including on decimal relations. With no
qualifying rows the aggregate still returns one row. This does not admit fixed-width literals, grouping
or mutation keys.
Both paths represent Iceberg binary as unannotated
Parquet byte arrays. UTF-8 annotated byte
arrays are strings; neither type is substituted for the other. The reader
refuses nested, repeated, external and ambiguous columns, and refuses reserved
Iceberg metadata field IDs even on columns outside the projection. A row group's
optional ordinal must equal its zero-based footer position. For a nonempty
group, its optional file offset must point to its earliest physical data or
dictionary page, not necessarily the first schema column's page. The reader
checks these declarations before delivering any group. The small-file
profile bounds input, page size, declared aggregate
uncompressed bytes and encoded output separately at 4 MiB, with at most 64
row groups, 64 columns and 4096 rows. A flat scan charges its schema once and passes its remaining
encoded-row budget into each file decoder. An over-budget group is not delivered; a whole-file read
returns no partial batch. With no row bytes left, the scanner does not open a file declared nonempty.
These are format limits, not process
memory quotas. Neither operation selects live files, applies deletes, checks
constraints, admits a request, uploads data or publishes a snapshot.

The compiler freezes bound arguments before handing a statement to the engine
or retaining it for a cursor. `immutable.Slice[any]` protects the outer slice
only: mutable binary values and other reference-bearing arguments must be
copied or rejected according to the typed-plan allowlist.

The blueprint also carries a frozen `ResultSchema` in `Statement.Result`.
Result columns are ordered labels and types, not Iceberg schema fields: duplicate
labels and case-distinct labels must survive. `engine.Binding` records the
logical table name/alias separately from generated engine aliases and field-ID
mappings. Frozen protobuf wrappers return deep copies at mutable wire boundaries;
their ownership and validation bodies remain unimplemented.

### DuckDB lifecycle

Each live cursor or non-cursor execution owns an isolated DuckDB database
instance and temporary directory. An isolated connection to a shared instance
is insufficient: `memory_limit`, `temp_directory`, and
`max_temp_directory_size` are database-global settings. The query pool bounds
concurrent engines, including idle cursors retaining an engine, so memory and
disk limits remain enforceable.

Initialization:

1. Open an in-memory or temporary DuckDB database.
2. Configure `memory_limit`, `temp_directory`, and
   `max_temp_directory_size`.
3. Load the Azure and Iceberg extensions.
4. Configure one Azure credential source.
5. Compile the typed plan into a safe statement.
6. Execute the statement with the admitted execution/cursor deadline.
7. Produce bounded pages on demand; retain iterator state between fetches
   without holding catalog or shared cursor-state locks.
8. Close DuckDB and remove its temporary files only after execution and I/O
   stop. Cursor close/expiry also releases its replay page and registration.

Mutations do not interpolate a local `COPY` destination into SQL. DuckDB
streams result batches to the Iceberg/Parquet writer, which writes to the
server-created local staging file through a filesystem API.

### Resource limits

Configuration stores sizes in bytes. Binary defaults use
`base/values/sizes`; documented Azure decimal limits remain explicit decimal
values.

The engine enforces:

- Maximum concurrent queries.
- Maximum open cursors per principal and instance, including exhausted cursors
  retaining their final page.
- DuckDB memory limit per query.
- Maximum local temporary bytes per query.
- Query deadline.
- Cursor idle timeout and immutable absolute deadline.
- Maximum rows/bytes per cursor page and bounded replay-cache memory.
- Maximum result bytes or rows.
- Maximum tables bound per query.
- Maximum affected constraints, effective dependency tables, cascade work/rows,
  staged row identities, and private key-count/index bytes.
- A shared instance-wide reservation for spill, staging, results, cache,
  upload retries, and Raft files plus headroom; the spill cap alone is
  insufficient.

Exceeding a caller-controlled limit returns a permanent request error. Local
disk exhaustion and service-wide resource pressure are classified separately.

### Go binding boundary

DuckDB is behind an `Engine` interface. A spike must verify the selected Go
binding supports:

- Context cancellation.
- Loading the Azure and Iceberg extensions.
- Configuring a per-query temporary directory.
- Streaming rows without unbounded buffering.
- Keeping an iterator alive across bounded cursor fetches and stopping
  consumption under client backpressure.
- Parameter binding in `iceberg_scan` and all allowed expressions.
- Clean shutdown after cancellation.

The binding is not selected in this design. No DuckDB-specific type crosses the
engine package boundary.

## Table Operations

Every catalog-changing operation below is an `ExecuteTransaction` operation
(or an authorized internal/admin transaction) using the same lane, lifetime,
ownership, idempotency, and outcome protocol. References to the input table
mean the current private overlay after earlier ordered operations, falling
back to the pinned base. Only the final overlay is published.

### Create table

1. Validate the logical identifier, Iceberg schema and lossless engine mapping,
   initial constraints, and
   explicitly supplied initial ACL. Require current namespace CREATE or cluster-administrator
   authority; WRITE on another table is not creation authority.
2. Confirm the table does not exist in the input overlay; obtain a provisional
   Raft assignment consistent with the common owner for the effective write set.
3. Use iceberg-go to create initial table metadata under an immutable name.
4. Prepare a catalog snapshot containing the new table.
5. Recheck creation authority at commit and publish the new UUID,
   current-generation owner, initial data ACL/constraints, and empty restore/
   reference grant sets through the global transaction. Never inherit a dropped
   table's grants or constraint identities.

### Drop table

Remove the entry from the final overlay after current authorization and owner
checks and rejection of remaining inbound FKs. Do not synchronously delete its
files; registered readers and retained history remain protected. V1 rejects
drop-and-recreate of the same logical name within one transaction; later
creation has a new Iceberg table UUID.

### Append

1. Bind source tables from the private overlay and pinned base.
2. Use DuckDB to write one or more staged Parquet files.
3. Collect exact record counts, file sizes, partition values, and column
   metrics required by Iceberg.
4. Enforce constraints against existing rows and the batch, with declared
   deferral and final validation; update the private key state. Use iceberg-go
   to append the uploaded data files to a new table snapshot.
5. Publish the new metadata location through the catalog transaction.

### Update and delete

Version 1 uses full-table copy-on-write:

1. Read the current private table version rooted in the pinned snapshot.
2. Execute a controlled DuckDB query that applies the predicate and mutation,
   including inbound FK checks, cascades, and immediate constraints.
3. Write the complete resulting table to new Parquet files.
4. Create an Iceberg overwrite that removes all old data files and adds all new
   files.
5. Publish the new metadata location.

This is intentionally expensive but simple to validate. A later version may
use iceberg-go scan planning to identify candidate files, rewrite only those
files, and retain unaffected files.

### Merge

Merge is also a full-table rewrite in version 1. Its typed request names an
active, non-deferrable PRIMARY KEY, or UNIQUE constraint whose columns are all
non-null by schema/constraints, using its stable constraint ID. This persisted
definition supplies the ordered target keys; there is no separate implicit
merge-key configuration.

`Merge.target_key` carries the table UUID and constraint ID. Freezing preserves
older requests without it for identity lookup; `integrity.BindMergeKey` refuses
to bind them. The binder checks the supplied overlay table, the persisted key's
ordered flat components (including decimals and fixed and variable binary keys) and assignments to matched key fields. It performs no
source scan, authorization, write or publication.

The bounded inline-source check (`duckdb.CheckMergeSource`) requires a batch
with the target schema's labels, order and exact types. Its `target` and `source`
bindings expose the same stable field IDs. It accepts only a conjunction of
equalities covering each target key component exactly once. DuckDB checks
the entire inline source for duplicate and NULL-bearing groups, with binary
string equality even under a nonbinary default collation. This also rejects
NULLs when the persisted target key is UNIQUE. Query sources, general
predicates, matching, action evaluation and publication are not provided by
this check.

`MatchMergeSource` then obtains one target position or no match for each source
row; two matching targets are an error, never a choice. `ReadMergeCandidate`
supports up to sixteen ordered clauses. It uses native SQL CASE on paired
pre-operation rows within each match class: only the first TRUE selects an
action, and FALSE and NULL fall through. Matched actions delete or assign
non-key fields from explicitly qualified, exact-type source or original target
fields; assignments within a clause read the same before-image. Unmatched source rows can insert
a complete row from exact-type source fields. Each key component must copy its own
source field; non-key destinations may copy a different field, including a key field.
Targets absent from the source can be deleted or
updated from their own original fields without changing the key.
Any of the three assignment classes can also supply an exact-type literal for
a non-key destination. Binding validates even an unselected clause's literal;
a well-formed typed NULL is not a required-field violation until selected.
Non-key payload columns may be decimals or fixed-width binary. Conditions
compare them at their declared types and a selected assignment copies the exact
coefficient or bytes. Matching on decimal or fixed-width binary keys likewise requires identical
source and target declarations, including for an empty source. No implicit rescaling or padding is allowed.
The source is not a stored target image: a NULL in a non-key source column
can participate in a condition. An action that actually assigns or inserts
that NULL into a physically required target field fails the whole preview.
`integrity.PreviewIsolatedMerge` obtains its target through a current-grant
protected read of the original record, refuses incident FKs, and checks all
local constraints against the final image. It also accepts a source-free
typed SELECT: after that protected read it runs `duckdb.Project` with no
table binding and a 4 MiB result ceiling, then checks the zero- or one-row
batch through the same key, schema, match and action path as inline rows.
Alternatively, a query may scan the target directly when that table is
also its sole declared read. Both sides use the same protected, complete
pre-operation table image; `ProjectRows` receives no other binding. A
distinct declared source is read from the same historical record: the caller
must hold both tables at the exact record and `ReadFlatPair` enforces the
shared input and output limits and authenticates each read. The query
binds only the source image; the target image determines matches and actions.
Writer planning binds both table IDs as reads but only the target as a write.
A retained paired preview cannot build a local replacement; the registered
writer must rerun the paired read in `Build` and again in `Validate`.
The receipt identifies both reads but carries edit evidence for the target alone.
Joins, derived inputs, LIMIT and nonzero OFFSET on table scans remain unsupported.
For registered forms, validation replays the original query from
the registered request, not a caller-supplied result batch. Its local replacement builder
recaptures the exact original selection under fresh READ, refuses indexed
targets and verifies both row bags when it reopens the Iceberg overwrite.
None of these operations admits a writer or publishes the child.

`PlanMerge` and `MergePlan.AdmitWriter` bind the one-target command, key ID
and constraint graph to an ordinary exact-base writer registration. The
writer's `Build` derives output names from that registration, not a supplied
attempt. `MergeBuild.Validate` repeats the protected operation and local rule
checks, reopens the private child, checks the current record and durable plan,
and confirms the exact stored payloads before issuing a data-mode receipt.
The fixture uses the ordinary prepare, commit and lookup path; no production
executor, owner, final fence or continuous registration maintenance follows
from this evidence.

Source keys must be type-compatible, non-null, and unique; v1 rejects duplicate
source keys rather than selecting an unspecified winner. Matching uses the
constraint's equality semantics. Merge updates non-key columns or inserts new
keys; changing matched key columns requires an explicit update operation.
The result obeys every active constraint, not just merge-key uniqueness.
Subsequent appends and other writes enforce the same persisted key invariant.
DuckDB computes the relation; iceberg-go publishes its replacement snapshot.

### Schema evolution

`tableio.Manager.PreviewAddColumn` implements only an authenticated read-side
projection. It opens an exact catalog record and table head, checks a proposed
nullable flat field against the native `last-column-id`, and derives the new
schema ID from the largest retained schema ID, even if an older schema is
selected. It does not create metadata, reserve IDs, validate an execution
overlay or authorize a schema change.
`PreviewAddMetadata` applies the same edit to local v2 JSON under its own
fresh protected read. It extends the original selected schema, retains
previous schemas, snapshots and unrelated native fields, and records the
exact parent under the table's metadata-log retention limit. It does not
upload the bytes or make the preview a mutation.
`PreviewRenameMetadata` uses the same protected path and metadata-log
retention, editing only the name of the selected top-level field by ID.
It preserves the column watermark, refuses a schema definition already
in history, and does not apply or authorize a DDL transaction. Metrics,
statistics, bloom-filter and compression overrides keyed by the exact old
name move with the ID. Neither ADD nor RENAME silently adopts an existing
override under the destination name.
Moved bloom-filter and statistics switches must spell `true` or `false` (case-insensitive);
their original spelling is retained. DROP and ordered rename/reorder check even the switches
on untouched or removed columns. A physical `write.parquet.dict-encoding-enabled.column.*`
path is not a logical field name: an ADD or RENAME cannot safely adopt or rebind it and refuses the edit.
`PreviewPromoteMetadata` widens signed int32 to int64 or float to double at
the same stable ID and name. The preview does not inspect data values. For
float promotion, registered binding validation requires finite non-NULL
values to round-trip exactly to the source width, including the sign of zero.
Nonfinite values cannot pass that validation. The preview refuses statistics files
and any retained partition or sort key that uses the promoted ID. Layouts
on other IDs are unchanged. Like the other local previews, it neither rebuilds indexes
nor validates constraint, FK or overlay compatibility.
`PreviewDropMetadata` removes one top-level field by ID while retaining
earlier schemas, snapshot references and the field allocator. It refuses
the last field, implicit historical snapshot schemas, properties other than known
write overrides on exact current column names, statistics
and partition or sort dependencies even in inactive layouts. This local
preview removes the dropped column's overrides and preserves its siblings' overrides;
it does not authorize or register a DROP or erase the old column's data.
`PreviewReorderMetadata` accepts only a complete, nonidentity permutation of
2–64 current field IDs and requires explicit historical snapshot schemas.
It preserves the native field definitions and allocator. The registered
writer replays this single change on its exact base. It independently
permutes the parent batch in the requested stable-ID order and requires
the child's complete field definitions and typed row multiset to match.
For multiple changes the writer supports two to 64 edits: ordered renames
and complete nonidentity reorders in a single EvolveSchema on a flat selection with explicit
historical snapshot schemas. DROP and combined rename/reorder accept known write overrides bound to current columns
and preserve a valid `write.metadata.metrics.default` unchanged. Table-level snapshot count, age and exact
Boolean `gc.enabled` settings are supported. A positive signed-32-bit
`write.metadata.previous-versions-max` is supported; `write.metadata.delete-after-commit.enabled`, if present,
must be exactly `false`. Neither operation changes these settings or deletes a predecessor file.
These metadata-only edits also preserve `write.target-file-size-bytes` and `write.delete.target-file-size-bytes`
as written when they specify positive decimal byte counts in the signed 64-bit range. Neither edit creates a
data or delete file, and these target sizes are not resource quotas.
Each override follows its stable ID through a name swap or a reorder. Each destination must be vacant at its step;
the final schema must be fresh. It allocates one schema on the original
parent, not a series of intermediate metadata objects. For an overlay containing REORDER
the binding check independently applies the requested names by stable ID,
then compares complete field definitions and the permuted typed parent rows.
Other mixed edits and
interleaved data operations are unsupported.
`integrity.PlanSchemaEdit` binds one such frozen operation on its sole
declared writer to one observed current catalog record. This narrow plan
refuses local constraints, indexes and incident FKs. `AdmitWriter` requires
the original record at ordinary writer admission. The admitted writer
previews only its request's edit under fresh READ; neither registration nor
matching bytes constitute a DDL validation receipt or permission to commit.
`SchemaWriter.Build` puts just that child metadata in a local inventory under
the admitting store's configured scope and original transaction and attempt.
It chooses a new file ID for each build. Exporting a file copies its bytes;
neither that copy nor an inventory constitutes an upload declaration.
After a fresh principal check and inventory preflight, `DeclareOutput`
spends the writer's single local declaration pass and records the metadata
intent. `ConfirmInventory` checks the recorded execution, intent and actual
payload through the admitting store. Neither operation uploads the payload
or establishes continuous protection or DDL validity.
`RecheckCandidate` independently replays the frozen edit against its exact
parent under current READ. It requires the same metadata bytes, projects
only that table's replacement head, checks the durable command, base and
participant commitments, and confirms the stored payload before returning
a candidate. It neither rechecks final write authority nor prepares a change.
`SchemaBuild.CheckBindings` additionally captures the parent's live flat
files under fresh READ, substitutes only the confirmed metadata locally, and
decodes the two schemas by field ID. DuckDB projects all fields of each
decoded batch by ID through bounded, parameterized relations. Results must
match each scan as typed multisets, and reversing the edit must recover the
original multiset without discarding a non-NULL added value or truncating a
widened integer. This is not a scan of all retained snapshots, a native
Iceberg extension scan, a validation receipt or permission to write.
For a registered DROP the comparison runs in the other direction: remove
exactly the requested field ID from the parent's typed rows and compare
that multiset to the child. Every surviving field definition, order, value
and multiplicity must agree. No constraint, index or FK bypass is added.
`SchemaBuild.Validate` runs that check afresh and encodes a data-mode
receipt binding the original base, attempt, request, effective singleton,
and both projected table states. `ValidatedSchema.PrepareStored` compares
the original inventory and receipt with storage, renews the registration
and prepares the private candidate with the original reservation. As for
restore, the caller owes continuous protection; Prepare is not Commit.

Initial mutation scope:

- Add an optional column.
- Rename a column by Iceberg field ID.
- Widen types only where the Iceberg specification allows.
- Drop a column only when no active operation or retained constraint definition
  requires it; remove dependent constraints explicitly first.

Schema changes are metadata-only when Iceberg permits. Validate lossless
forward/reverse engine field-ID bindings, CHECK types, FK/key compatibility, and any newly introduced
constraints over existing rows. Every change is published through the same
global catalog transaction.

## Local Temporary Storage

The root is configurable and contains one directory per service instance:

```text
<temp-root>/iceflow/<instance-id>/
  executions/<execution-id>/
  cache/
  raft/
```

The instance ID includes a unique process incarnation and prevents one process
from deleting another live process's files. On startup, Iceflow removes only
directories proven to belong to dead local incarnations; age is an additional
filter, never proof that another process is dead. Correctness never depends on
this cleanup.
The execution ID identifies a cursor or transaction attempt, not an individual
fetch RPC; files required by a live cursor survive between fetches.
The shared cache is outside execution directories. Execution cleanup cannot
delete a shared cache artifact or a file held by another cursor/flight.

Temporary storage may contain:

- DuckDB databases and spill files.
- Downloaded immutable metadata/index cache entries and staged SSTable runs.
- Spillable cascade row-identity worklists and private key-count deltas.
- Staged Parquet data.
- Query results awaiting upload.

No credential, catalog pointer, or sole copy of committed metadata is stored
only on local disk.

### Disk reservation ledger

`service/internal/disk` is the in-memory accounting core of the shared
instance-wide disk budget that the fourth
[blocking preimplementation acceptance gate](#blocking-preimplementation-acceptance-gates)
requires. `disk.New` takes required `Args` byte counts: a positive `QuotaBytes`
and `HeadroomBytes`, a nonnegative `FixedBytes`, and a quota that exceeds the
fixed overhead and headroom together, compared by subtraction so that no sum
overflows. Invalid arguments are a permanent invalid argument. The reservable
capacity is the quota less the fixed overhead and headroom, and the ledger keeps
the sum of its unreleased grants within it, so
`sum(active reservations) + fixed overhead + headroom <= usable quota` holds
for the declared values. They are caller declarations, not measurements.

`Ledger` and `Reservation` are copyable opaque handles to private shared state:
the copies of a ledger share one mutex and used count, and the copies of a
reservation share one charge and released flag. Their zero values are rejected
with a permanent invalid argument, never accepted as successful no-ops. Each
`New` call creates an independent ledger, so composition must construct one
ledger for a usable quota and share it among every consumer of that quota.

`Ledger.Reserve` makes one attempt to charge the whole bounded demand that work
will place on disk, before its I/O starts. It never waits for capacity, queues,
retries, resizes or touches a filesystem. A demand larger than the whole
capacity is a permanent request `ResourceExhausted` error, and a fitting demand
that unreleased grants block is a retryable resource `ResourceExhausted` error
whose metadata carries a warning log level; the ledger itself emits no log
record. The context is checked under the lock immediately before accounting:
an already canceled or expired request fails with a request
`Canceled` or `DeadlineExceeded` error that keeps its cause. Every failure
charges nothing. A grant survives later cancellation and belongs to its caller.

`Reservation.Release` credits the charge back exactly once, through any copy and
under concurrent use; repeated releases succeed without crediting again. It
ignores cancellation and is accounting only: it neither stops I/O nor deletes
files nor proves cleanup. A caller releases only after the covered work has
stopped and its bytes are gone, or after another live reservation has been
charged for the bytes that remain. A reservation that is never released stays
charged for the ledger's lifetime; no finalizer, timeout or background worker
refunds it. The ledger is not an admission permit, cleanup owner or NodeHost
owner.

The pinned `base/concurrency/sync.Mutex` guards only bounded arithmetic and
field access; every error is constructed outside it, and the ledger itself
never logs. The pinned `base` `Semaphore` counts channel-backed units and
offers no weighted byte grant with copy-safe explicit release, so the ledger
does not use it.
`make test-disk` runs the package's contracts under the race detector.

Composition constructs one ledger from the configured temporary total and
headroom and passes it only to the public cache; those limits still reach the
DuckDB engine, transaction and cluster constructors unenforced, so the ledger
bounds no combined use. Volume discovery, usable-quota measurement, OS
and filesystem limits, enforcement of written bytes, the fixed-overhead
estimate, instance-wide cleanup and crash recovery, shared production wiring
into the spill, staging, result, upload-retry and Raft owners, and the
gate's combined-disk tests remain unimplemented; the
[filesystem space observation](#filesystem-space-observation) only reads a
filesystem's operating-system counters and charges nothing. The
[staging file owner](#staging-file-owner) and its
[staging scope](#staging-scope-ownership) are the ledger's only consumers, and
in production only the public cache's optional disk tier constructs them.

### Staging file owner

`service/internal/staging` owns private, reservation-backed local staging
files, one per `File`. A `File` bounds logical bytes only: it neither
measures nor enforces block allocation, filesystem metadata or other
overhead, the volume's real capacity or quota, or the disk use of native
engines such as DuckDB spill and Dragonboat's WAL and snapshots. The package's
separate [filesystem space observation](#filesystem-space-observation) reports
a filesystem's counters without enforcing them.

`staging.New` takes required `Args`: `Directory`, `Ledger` and `Bytes`.
`Directory` is a nonempty absolute UTF-8 path without NUL bytes, used as
written, neither cleaned nor created. It must name existing, private,
disposable storage that the caller has already established as exclusively its
own; no other actor may rename, link, open, write or remove the files created
there, and the filesystem must honor ordinary local-file operations. These are
preconditions, not checks: the package does not prove that ownership, create or
discover an instance directory, clean the files of other or dead incarnations,
or defend against a hostile actor, and `os.Root` supplies none of that.
Invalid arguments are a permanent invalid argument.

`New` reserves the whole positive `Bytes` ceiling through `Ledger.Reserve`
before it touches the filesystem, so a refused grant does no filesystem work and
is returned as the ledger classified it. It then opens the directory as an
`os.Root` that it owns and makes one attempt to create `"stage-"` plus
`crypto/rand.Text()` in it with `O_CREATE|O_EXCL|O_RDWR` and permission 0600;
a collision is not retried. If no file is created, it closes any root that it
opened, releases the grant and returns the failure joined with any root-close
failure. A created file transfers to the returned `File` with no later
fallible step. Only the reservation observes the context; `New` retains none.

`File` is a copyable opaque handle to one shared state: its private
`base/concurrency/sync.Mutex`, grant, append count, seal state and cleanup. It
exposes neither path nor descriptor, and its zero value is rejected. Its
explicit-context `Write`, `ReadAt` and `Close` do not implement `io.Writer`,
`io.ReaderAt` or `io.Closer`; an integration adapts them with its own
operation's context. There is no caller-selected name, adoption, rename, fsync,
seek, truncate, resize, background worker or finalizer.

`Write` appends a whole request only if it fits the room that earlier appends
through every copy left, compared by subtraction before the write; an
oversized request is a permanent request `ResourceExhausted` error that writes
nothing. `ReadAt` rejects a negative offset and returns the exact `io.EOF` as
the end-of-input signal, as Blob's verifier does; an error that wraps or joins
`io.EOF` is a classified failure. Both check the context under the per-file
lock immediately before I/O. That is a cooperative boundary: it interrupts
neither the lock wait nor the system call, a completed operation stands if
cancellation races after the check, and cancellation never releases the grant.
A write that fails or ends short reports and keeps counting the bytes that it
actually wrote, and a short write without an error reports `io.ErrShortWrite`.
Operating-system failures keep their causes and are classified by errno:
`ENOENT` is `NotFound`, `EACCES`/`EPERM` a permanent `Unauthorized`,
`ENOTDIR`/`ELOOP`/`ENAMETOOLONG` a permanent invalid argument, `ENOSPC` and
`EDQUOT` a retryable resource `ResourceExhausted` error, known transient errnos
`TemporaryUnavailable`, and anything else, including a failure without an errno,
`Internal`. A write refused with `EFBIG` is a permanent `ResourceExhausted`:
the per-file size limit differs from contention for free space, and the
refusal does not refund the file's logical reservation. The retryable full-disk and transient errors carry warning-level log
metadata, while a descriptor-close failure is permanent whatever its errno and
keeps the default error level. The package itself logs nothing.

`Close` takes the same per-file lock, after earlier operations on the file,
and starts the irreversible closing state, so every later read, write or seal
through any copy fails before reaching the descriptor. It ignores cancellation
and runs synchronous local cleanup without a time bound: it closes the file
descriptor, removes only the private name through the owned root, treating a
name already absent as removed, and closes the root only once no removal
remains. Each descriptor is closed at most once, even when that close fails;
such a failure is permanent, every later `Close` returns it again, and the grant
stays charged for the ledger's lifetime. After a refused removal the root stays
open, and an explicit later `Close` retries only the removal, never a close or a
data operation. Independent failures are joined, and the first decides the
classification. Only a successful file close, a removed or absent name and a
successful root close permit the one `Reservation.Release`, made outside the
per-file lock, and a successful `Close` returns only after it; repeated, copied
and concurrent closes never credit twice. The per-file lock deliberately
serializes that file's I/O and cleanup; no ledger or other file's lock is held
across I/O. A dropped handle or a terminal cleanup failure leaks its accounted
bytes until the ledger is discarded.
`make test-staging` runs this package's and the ledger's contracts under the
race detector, against real temporary files and the actual ledger, with private
per-instance descriptor and root seams for partial, short and full-disk writes,
cleanup failures and an operation held inside its I/O.

Outside tests, only the public cache constructs a `File` or a `Scope`:
`cache.New` creates one [staging scope](#staging-scope-ownership) when its disk
tier is enabled, each spill `File` comes from that `Scope`'s `NewFile`, and no
production code calls `staging.New` directly. A `File` cleans only its own file,
and a staging scope only its registered files and its own directory; a ledger
shared by owners other than the cache, physical-allocation and hard filesystem
caps, native spill and Raft quotas, instance-directory ownership, crash and
dead-incarnation cleanup, and admission or authority remain unimplemented gates.

### Staging scope ownership

`staging.NewScope` takes required `ScopeArgs`: `Parent`, `Ledger` and
`MaxFiles`. `Parent` follows the rules for `Directory`: a nonempty absolute
UTF-8 path without NUL bytes, used as written, neither cleaned nor created. It
must name an existing directory that the caller trusts, on a filesystem that
honors ordinary local-file operations. Other scopes may create their own fresh
directories beside a scope's, but no other actor may mutate, open, link, rename
or remove the directory that a scope creates or anything in it. These are
preconditions, not checks: neither permission 0700, a random name nor `os.Root`
proves hostile-filesystem safety or process incumbency. `Ledger` must be nonzero
and is shared, never constructed by the scope. `MaxFiles` is a positive count of
files, not bytes, and nothing is allocated for it in advance. Invalid arguments
are a permanent invalid argument, and a done context is refused before any
filesystem call.

`NewScope` opens `Parent` as an `os.Root` that the scope owns and makes exactly
one `Mkdir` through it of `"scope-"` plus `crypto/rand.Text()` with permission
0700 before the umask. A collision is neither retried nor adopted and, like any
`EEXIST`, is `Internal`; nothing is discovered, reused or created recursively. A
failure closes the opened parent once and joins any failure of that close, and
nothing fallible follows a successful `Mkdir`. The directory charges nothing to
the ledger, so its own filesystem overhead is outside the ledger's logical
accounting. The returned `Scope` is an opaque copyable handle to one shared
state that owns the parent root and the private name. It exposes no path, name,
descriptor, root or mutable collection, and its zero value is rejected.

`Scope.NewFile` creates exactly the existing `File`. A zero `Scope`, a
nonpositive ceiling or a scope whose `Close` has started is a permanent invalid
argument, and a done context is refused before I/O. When the scope already holds
`MaxFiles` registered files, it first drops those whose successful `Close` it
observes, and it never closes a live file to make room; a scope that is still
full is a retryable resource `ResourceExhausted` error with warning-level log
metadata. None of these refusals touches the ledger or the filesystem. Otherwise
`NewFile` shares `New`'s private reservation and creation path: it reserves the
ceiling, opens the scope's directory with `os.Root.OpenRoot` on the anchored
parent rather than through `Parent`'s path, and creates the file there as `New`
does. A failure is undone as `New` undoes it, registers no file and holds no
slot; a success is registered in creation order before it returns. Each such
file has the append, exact end-of-input, copy, context and cleanup semantics of
a file that `New` created, and its own `Close` releases its own grant whether or
not the scope is closed.

`File.Close` records its success under the per-file lock only after
`Reservation.Release` succeeds, so a scope never forgets a file that still holds
bytes. That record is the scope's only view of completion: a file never calls
into its scope, and there is no callback, finalizer or background work.

`Scope.Close` irreversibly ends admission for every copy and attempts `Close` on
every registered file in creation order, even after one fails. A file stops its
own operations only when its `Close` takes the per-file lock, so a held
operation delays the scope's cleanup. Each file that closes releases its own
grant whatever happens to the rest; the scope holds no aggregate reservation. A
file that fails stays registered for the next explicit `Close`, so a file whose
descriptor close failed keeps the scope pending for good. Only once every file
has closed does `Close` remove the scope's own directory with the nonrecursive
`os.Root.Remove`, treating a name already absent as removed. It never lists,
adopts or deletes an unknown entry, recurses or cleans a sibling: a directory
that is not empty is refused with a retryable storage `TemporaryUnavailable`
error with warning-level log metadata that keeps its errno, and a retry can
succeed only after the entry's actual owner removes it. After a failed removal
the parent stays open for an explicit retry. Once the directory is gone, `Close`
makes its only attempt to close the parent; a failure of that close is
permanent, and every later `Close` returns it again. Like `File.Close`, it
ignores cancellation and runs synchronous local cleanup without a time bound; it
never returns capacity on a deadline or leaves cleanup to background work.
Independent failures are joined, and the first decides the classification,
though an `errors.Is` search for `errors.ErrPermanent` finds a permanent failure
anywhere among them.

One private scope mutex deliberately serializes the scope's creation,
registration and cleanup, including their I/O; a file's own operations keep the
per-file lock. The scope's lock may be held while a file's or the ledger's lock
is taken, never the reverse, and the per-file lock is never held while the
ledger's is taken. `make test-staging` runs these contracts with the file
owner's under the race detector, against real temporary directories and the
actual ledger, with private parent, root and descriptor fault seams. It covers
creation after a native rename and replacement of the parent's ancestor, a
deliberately injected unknown entry and a joined schedule that holds one file
operation while the scope closes and a scope sharing the ledger completes. That
is native-platform evidence for those schedules, not proof for every platform or
filesystem, and the injected entry supports no trust or hostile-filesystem
conclusion.

The only production code that constructs a `Scope` is `cache.New`, which
creates one when `DiskBytes` is positive, as the [public cache
runtime](#public-cache-runtime) describes. The only production code that closes
one is the implemented `Cache.Close`, which closes the cache's `Scope`, and with
it the `Scope`'s directory, once the cache owns no entry. The application's
`Shutdown` and its cleanup after a failed composition call `Cache.Close` once
the frontends, the cluster manager and the engine have shut down
([application lifecycle](#application-lifecycle)), but `service.New` refuses
before it builds the cache, so no running service closes that `Scope` or
removes its directory yet. Service, instance-directory and crash
cleanup, physical and native quotas, process-incarnation authority and NodeHost
startup remain unimplemented gates.

### Staging file sealing

`File.Seal(ctx)` irreversibly ends appending to a staging file and returns a
caller-owned `staging.Content`: the `Size` of the bytes appended through every
copy and the `SHA256` `model.Digest` of exactly those bytes. `Content` is a
plain value that refers to no file; `Seal` neither keeps nor caches it. An empty
file's digest is the SHA-256 of no bytes, and an all-zero digest is a digest,
not a marker of absence.

`Seal` takes the per-file lock after earlier operations on the file. A zero
`File`, or one whose `Close` has started through any copy, is refused with a
permanent `InvalidArgument`, and a context that is done by then with a
`Canceled` or `DeadlineExceeded` request error that keeps the context's error;
these refusals neither read nor seal. Otherwise `Seal` sets the one-way sealed
state before its first read, whether or not it then succeeds: every later
`Write` through any copy, even of no bytes, fails with a permanent
`InvalidArgument` before its other checks and never reaches the descriptor.
`ReadAt` and `Close` are unchanged.

Every `Seal`, a repeat included, reads the tracked appended length afresh under
that lock, in order, into one scratch buffer sized to the largest needed read
(one byte for an empty file, at most 32 KiB for any file),
and then makes one one-byte read at that length, which must report no byte and
exactly `io.EOF`; a read that ends exactly at the length may also report
`io.EOF` with its bytes. Each read count is checked before it is used. Nothing
is cached, retried, reopened, seeked, truncated, synced, reserved or looked up
by path. Bytes that end early, by an exact `io.EOF`, an `io.ErrUnexpectedEOF` or
a short read without an error, or that continue past the length are a permanent
storage `ObjectUnavailable` error, which `errors.ToStatus` maps to `DataLoss`. A
read count outside the request, or a final read that reports neither a byte nor
an error, breaks `io.ReaderAt` and is `Internal`. Any other read failure,
including one that wraps or joins `io.EOF`, follows the package's errno rules.
Each keeps the read's error, and every error returns the zero `Content`.

`File.SealWith(ctx, buf)` is `Seal` with a scratch buffer that its caller owns:
it has the same refusals, lock, sealed state, context checks, errors and
lifetime, and every read, the final one-byte read included, asks for at most
`len(buf)` bytes into the start of `buf`, so it allocates no buffer of its own.
An empty or nil `buf` is refused with a permanent `InvalidArgument` before any
read or seal. `buf` is lent for the call only: `SealWith` returns after every
read into it has finished, whatever it returns, keeps no reference to it and
leaves unspecified bytes in it, so a caller that keeps a memory charge for the
buffer until `SealWith` returns keeps it through all of the seal's reads. A
buffer of one byte is valid and makes correspondingly more reads.

The context is checked again after each read that does not fail, the last time
just before success; a read's failure is reported even if the context ended
meanwhile. A failed `Seal` leaves the file sealed, and an explicit later `Seal`
reads it again. Sealing never closes or removes the file, releases its
reservation, frees its scope slot or starts background work, so the caller still
owes `File.Close` or `Scope.Close`. `make test-staging` runs these contracts
over the per-read descriptor seam: empty, multi-chunk and copied files,
cancellation before and after reads, read faults, exact against wrapped or
joined `io.EOF`, retained charges and scope slots, joined schedules against
a held write, seal or close, and `SealWith` reads that reach the descriptor only
through prefixes of the lent buffer, including a read held into it, while
`SealWith` has not returned, that then succeeds or fails. A `Content` shows
only what one `Seal` or `SealWith` read: it
proves no fsync or durability, operating-system immutability, protection from
another actor, expected digest, quota or authority. Sealing's only production
caller is `service/cache`'s private entry, which calls `SealWith` with its load's
charged scratch buffer for each disk-tier fill or publication that it verified,
as the [public cache runtime](#public-cache-runtime) describes, and no
production code calls `Seal`.

### Filesystem space observation

`staging.ObserveSpace(ctx, directory)` returns a caller-owned `staging.Space`
with the `TotalBytes`, `FreeBytes` and `AvailableBytes` that the operating
system reports for the filesystem containing `directory`. It only observes: it
creates, changes and removes nothing, charges no disk ledger, and establishes
no usable quota, limit, reservation or admission. `directory` is a nonempty
absolute UTF-8 path without NUL bytes that names a trusted existing directory;
it is used as written, neither cleaned nor resolved in advance, and the open
may follow symbolic links in it.

On Linux and Darwin, an invalid path fails as a permanent `InvalidArgument`
and a done context as a `Canceled` or `DeadlineExceeded` request error that
keeps the context's error, both before any filesystem call. `ObserveSpace`
then makes one `os.OpenFile` call with `O_RDONLY|O_DIRECTORY` and mode zero,
so that anything but a directory is refused; one `syscall.Fstatfs` call on
that descriptor inside `SyscallConn().Control`, never through the path again,
so that a rename after the open does not change what is reported; and one
`Close` of the `os.File`, even when the query fails or its report is unusable.
It never closes the raw descriptor separately or returns it. These counts are
of Go-level calls; the standard library and C library may make further system
calls. Once the context has been checked, the open, query and close complete
synchronously without a time bound, even if the context ends, and no goroutine
is started or abandoned.

Linux counts blocks in `Frsize`, its fragment size, never in `Bsize`, its
optimal transfer size; Darwin counts them in `Bsize`, never in `Iosize`. The
unit is converted exactly to `int64`, and the counts stay unsigned until they
are checked. A report is refused unless its unit is positive, no count is all
ones, which is treated as unknown, available is at most free and free at most
total, and the total's byte product fits an `int64`; once the counts are
ordered, that one division check bounds every product. Zero counts are valid,
and nothing is clamped, rounded, wrapped or substituted.

A failed open or query keeps its cause and is classified by the package's
errno rules, except that `ENOSYS`, `EOPNOTSUPP` and `EOVERFLOW` from the query,
and an unusable report, are a permanent storage `UnsupportedOperation` that
wraps `errors.ErrUnsupported`; the `File` and `Scope` classifications are
unchanged. A failed close is permanent and never retried: it is returned alone
after a successful query and otherwise joined after the query's failure, which
decides the classification. Every error returns the zero `Space`. Every other
`GOOS`, including Android and iOS, which Go's `linux` and `darwin` build
constraints also match and which the native files explicitly exclude, refuses
with the same permanent `UnsupportedOperation` before it checks its arguments
or touches the filesystem, never with a successful zero.

One report is not an atomic snapshot and promises nothing about later
allocation: concurrent writers, APFS containers whose volumes share capacity,
filesystem, project or user quotas, reserved metadata, read-only mounts and
native engines can each make a later write fail.

`make test-staging` runs the portable lifecycle and conversion tables over a
private source seam, including a context done before the open, a context that
ends after it, a combined query and close failure and the `int64` boundaries,
and, on Linux and Darwin hosts only, the platform unit table and real
temporary-directory observations: a nonnegative ordered report, a rename after
the open, refusals of a missing directory and a regular file, a failed close
and an untouched sentinel. It runs no full-disk, mount, quota or
privilege-dependent case, and a compile-only check on another platform is not
a native pass.

No production code calls `ObserveSpace`. Usable-quota measurement,
enforcement, shared composition, crash and process-incarnation cleanup and
authority remain unimplemented gates.

## Package Design

```text
cmd/iceflowd/            service entry point
cmd/blueprint/           type-aware API inventory and compile-only contract gate
client/client.go        client.Iceflow Go facade
client/admin/client.go  administrative Go facade
proto/                  public protobuf source and generated typed RPCs
proto/admin/            administrative protobuf source and generated RPCs
service/service.go      transport-neutral application API and composition root
service/context/        generated service context package
service/errors/         generated service error taxonomy
service/init/           generated lifecycle facade and registered service setup
service/model/          shared identities, immutable values, outcomes, and private overlays
service/blob/           Azure Blob implementation
service/internal/blobname/  Blob account, container, prefix, and name validation
service/internal/constraintbind/  stored constraint lookup and foreign-key definition binding
service/internal/disk/  in-memory shared disposable-disk reservation accounting
service/internal/staging/  reservation-backed private local staging files, their sealing and scopes; filesystem space observation
service/cache/          bounded immutable object cache and singleflight
service/auth/           provider routing and immutable principals
service/auth/entra/     Microsoft Entra ID token validation
service/authorize/      catalog-backed table access checks
service/cluster/        Dragonboat integration and owner assignments
service/catalog/        catalog format, validation, and CAS
service/config/         service configuration
service/db/duckdbx/     gostdlib/db DuckDB dialect and safe adapter
service/engine/         engine abstraction
service/engine/duckdb/   embedded DuckDB implementation
service/tableio/        iceberg-go integration
service/integrity/      constraint graph, validation, and cascade planning
service/index/          key codecs, immutable index manifests, and SSTable I/O
service/transaction/    transaction state machine and coordinator
service/query/          typed plans, read orchestration, and live cursor lifecycle
service/query/compile/  typed-plan validation and safe SQL construction
service/mutation/       append/update/delete/merge planning
service/maintenance/    retention, orphan cleanup, and compaction
service/transport/      gRPC interceptors and service implementations
service/testing/conformance/  standalone conformance test module
```

Package dependencies point inward:

```text
transport -> auth/authorize -> service -> query/mutation -> transaction
cluster -----------------------------------------------> catalog/blob
transaction -------------------------------------------> cluster/catalog/tableio/blob
transaction -------------------------------------------> integrity/index/cache
integrity ---------------------------------------------> catalog/query/compile/engine/index
index -------------------------------------------------> catalog/cache/blob
cache -------------------------------------------------> catalog/blob
query/compile -----------------------------------------> db/duckdbx
query/mutation ----------------------------------------> query/compile/engine
maintenance -------------------------------------------> catalog/tableio/blob
```

The top-level `service/service.go` is the composition root: its constructor imports
concrete adapters to assemble the inward-facing interfaces. `service/init` registers
startup/shutdown and imports the application and transport; the application must
not import that bootstrap package back. Shared model values sit below
catalog, transaction, query, and storage, rather than being owned by a coordinator.
The blueprint uses generated protobuf oneofs for wire operation variants and
generated Go unions for publication/execution outcomes and maintenance commands.
Mutable transaction overlays include request-local constraint modes keyed by a
generated table/constraint tuple; staged/index output uses a transaction/attempt
tuple rather than an unstructured namespace string.

The catalog package does not import DuckDB. The engine package does not know
about mutable catalog pointers. Azure SDK types remain inside `service/blob`.
The initial DuckDB dialect and adapter live in Iceflow. They may be contributed
upstream to `gostdlib/db` only after their API and safety properties are proven;
Iceflow does not depend on an upstream contribution for version 1.

## Service Initialization

### Running the catalog-only service

For a **standalone local read server**, follow the [two-terminal quickstart](README.md#keep-a-local-query-server-running).
The explicitly tagged `iceflow-local` command in the native DuckDB module is
separate from `iceflowd`. Offline preparation writes native table files, a
signed catalog chain, its public verification key and a synthetic reader
declaration to a new private directory. No signing key is exported. Startup
copies the fixture into an isolated bounded memory backend, starts a separate
in-memory control pool, verifies the current catalog, and exposes only loopback
TLS. Table I/O gets a read-only Blob client. Catalog control operations use
the limited dispatcher; the publisher always refuses. Grants are still
checked against the current catalog. Neither backend can address Azure.
The session's bearer token and endpoint certificate are fresh per run;
retained receipts exist for that process only. The initial seed is never a
restart image. This is not a new daemon profile, a catalog initializer for
Azure or evidence of crash durability.

The [offline CSV importer](README.md#query-your-own-csv) accepts an explicit
schema and CSV together; it never infers types or substitutes sample rows
for invalid input. The Go seed binary uses Arrow Go to write field-ID-bearing
Parquet and Iceberg Go to write v2 manifests, manifest lists and metadata
before installing the signed fixture pointer. A header-only CSV yields an empty table
with the declared schema. Neither the server nor `iceflowd` imports CSV. Only `iceflow-local-seed`, built with the offline
seed tag, includes the writer and disposable signing code. Its synthetic
snapshot lineage has no publication history; it is not evidence of a commit.

To run a typed projection locally without a catalog or credentials, use
`make demo-projection`. This separate developer command (not the daemon)
prints a protobuf `Batch` with the example string and int32 `42`. To run
your own source-free `QueryPlan` in protobuf text format:

```sh
cd service/testing/duckdb
CGO_ENABLED=1 go run -mod=readonly ./cmd/project < example.textproto
```

The command accepts no SQL, table scans or file paths. After reading at
most 64 KiB of plan text it runs with a 10-second deadline, one DuckDB
thread, external access disabled and no native spill. `duckdb.Project`
compiles the plan, checks the exact native column types, reads at most one
result row, preserves NULLs and duplicate labels and limits the encoded
batch (schema included). The command reports a batch only after closing
the database. It performs no catalog admission, persistence or RPC, and
its size settings are not physical memory or disk guarantees.

From the repository root, `make smoke-catalog` needs no cloud credentials. It
starts each catalog-only daemon mode with a temporary deployment, checks the
configured outcome policy, requires a TLS RPC without a token to be refused,
and stops it with SIGTERM. A separate loopback test
uses the Go client, the real policy and signature verifier, a fixture bearer
issuer and fixture Blob storage: it reads the signed head and its parent and
checks that table names are visible only to a caller with access. The same
client observes a durable read go from pending to complete; a separate Store
using the limited dispatcher supplies the result. The GET-only frontend neither
executes the query nor fetches its stored rows.
The standalone client's outcome smoke checks an unacknowledged fixture install
over TLS: the default reader refuses, the opted-in reader reports the owner's
snapshot and sequence without rows, and another principal cannot read it.

`make smoke-native-read` runs an actual source-free typed query and its requested
result projection on DuckDB after durable catalog admission. It freezes the
native Boolean row, completes the read, checks the exact stored bytes against
the receipt, observes the registration's removal and verifies the same outcome
after restarting the Store. `transaction.RunProjectionRead` sends an existing
identity to authorized lookup rather than re-executing. After a known compute
failure it joins evaluation before releasing the registration under a bounded
cleanup context. An uncertain completion is never compensated by a second
terminal write.

The same target runs the public Go client's `ExecuteTransaction` over TLS
through `service.NewProjectionFrontend`. The transport passes the call's
credential, not just its bound principal, to durable admission. Before any
catalog I/O the frontend enforces a one-operation ceiling and its positive
`RequestBytes` ceiling on the incoming and normalized protobuf. It checks
the graph before recursive sizing and the incoming size before making its
owned copy. `Request.ProjectionRead` selects the two already-normalized immutable
queries and their source names from that copy. Neither the coordinator's evaluator
selection nor the catalog's table-pin profile check clones the full request or
refreezes its plans. This does not limit the preceding gRPC decode. The frontend
borrows an already-authorized Store and a caller-configured isolated DuckDB;
it caps concurrent executions, execution time, compiler traversal and encoded
batch bytes. Shutdown joins its calls but does not close those borrowed
resources. This path returns a new read's rows and supports subsequent
outcome-only lookup, not stored-row replay. Supplying a table manager for
the same scope also enables `DescribeTable`: selection checks the caller's
current grant, binds the cursor to the selected catalog record's location
and digest, and the verified cache reads the exact metadata under a fresh
cursor registration and borrow. Descriptions preserve Iceberg decimal precision
and scale and the width of fixed binary, including `fixed[16]` as distinct
from UUID. Flat scans accept unannotated fixed-length Parquet binary only
when its physical and Arrow widths agree, and require the selected Iceberg
field to match by ID and width. Width is limited to 4 KiB; the sum of widths
times row count across all physical unannotated fixed columns, including
NULL slots, is limited to 4 MiB per file. Standalone Parquet staging applies
the same bounds before building Arrow vectors; it emits unannotated fixed
binary, never a UUID inferred from width. Protected mutation previews use
`ReadRewriteTable` or the equally strict pair/capture profile so they cannot
stage or return a candidate merely because the read-only scan succeeds.
Decimal scans admit DECIMAL-annotated INT32 (up to 9 digits), INT64 (up to
18 digits), or fixed-length bytes of the minimum width for their precision.
Arrow decimal128 must agree with the physical annotation. The selected
Iceberg precision can be greater, but the scale must match and every
coefficient must fit the file's declared precision. A selected Iceberg
double may also read an older Parquet float with the same field ID. Values
widen exactly, including signed zeros, subnormals and infinities; a NaN
in a file requiring promotion is unsupported rather than assigning new
payload bits. Same-width reads preserve the stored bits. The decimal wire value
is the exact unscaled integer, never a float. Standalone staging encodes
that integer as decimal128 at its declared scale. Catalog rewrites of
decimal and fixed binary remain disabled. A direct materialized
projection can pass decimal coefficients through DuckDB as signed `HUGEINT`
values under the selected schema's precision and scale. This preserves the
exact values. A whole-relation direct projection may also use DISTINCT or
order by direct columns: each decimal position has one declared scale, so
integer equality and order on its coefficients are exact. DISTINCT deduplicates
the entire projected row, treating NULLs in the same position as equal, and
permits ordering only by projected fields. LIMIT and OFFSET may select a page
after whole-relation ordering; the comparison adapter requires that ordering to
cover every projected field. WHERE may combine comparisons between fields of identical
decimal declarations or fixed widths with direct column null tests and Boolean literals using AND, OR and NOT.
Only TRUE passes the filter; a Boolean NULL remains unknown even under NOT. Filtering out every input
does not remove the single global aggregate group.
On a single-table read without grouping, HAVING, DISTINCT, ordering or pagination, the same
predicates may appear beside fields in SELECT. A comparison that is unknown returns a Boolean NULL there;
it does not discard the row as an unknown WHERE predicate would. An unfiltered typed cursor window can
evaluate these comparisons independently because each result depends on exactly one input row.
This does not enable decimal arithmetic or sorting individual cursor windows. Whole-relation GROUP BY may
use direct decimal or fixed-binary fields as keys and project grouped fields
and counts: `COUNT(*)` includes every row, while an argument count ignores NULL
and an argument's DISTINCT applies within each group. Each decimal key position compares coefficients at its own
declared scale; fixed-binary positions compare exact bytes. Single-table SELECT and
ORDER BY may test a grouping key or supported aggregate with `IS NULL` or
`IS NOT NULL`. A non-DISTINCT query need not project the sort expression.
DISTINCT requires the same projected expression, including which null test it
uses; for aggregate tests the SQL adapter accepts its output alias or ordinal.
For a page, the adapter requires
ordering that determines every projected value; sorting by key nullness alone
does not order distinct non-NULL key values. This grouped profile
also accepts direct-field MIN/MAX and INT32 SUM, preserving typed NULL for
all-NULL arguments. Boolean combinations of direct column `IS NULL` or `IS NOT NULL` tests can filter
rows before grouping; HAVING may independently apply one such test to a
grouping key, even when it is not projected. HAVING can combine group-key comparisons, aggregate comparisons
and null tests with AND, OR and NOT. A Boolean literal may also appear in HAVING: with no grouping keys,
`HAVING TRUE` admits the single group even when WHERE removed all rows and only a literal is projected.
`HAVING FALSE` and `HAVING NULL` suppress the group. SELECT DISTINCT then collapses identical result rows, not input rows.
For a page of DISTINCT groups, the adapter requires every nonconstant output in the ordering, not hidden group keys.
A whole-relation aggregate
projection can also count rows or take COUNT, MIN or MAX of direct decimal fields,
with or without DISTINCT on a field. It can also count an already supported
typed literal: NULL counts no rows, and a distinct non-NULL literal counts one
only on nonempty input. Counts return INT64. Extrema preserve the
field's precision and scale and return typed NULL when no non-NULL input exists.
The same projection may sum a direct INT32 field, with or without DISTINCT.
Its result is INT64. A bounded batch can also sum a direct INT64 or a decimal with room for every input row,
returning a precision-38 decimal at the input scale. Floating-point sums remain unsupported.
A whole-table projection can count finite FLOAT32 and FLOAT64 fields alongside
direct counts and extrema of supported nonfloating fields. COUNT(DISTINCT field) ignores NULL and treats
the two signs of zero as one value. It returns INT64; it does not select a
floating representative, enable floating sort or extrema, or admit nonfinite inputs.
With no table manager the method refuses.
The RPC test checks that both paths refuse a saturated slot while a catalog
GET is held, and that an ungranted caller cannot obtain the warmed schema.
The access policy, closure resolver, cache and Ed25519 verifier are real over
fixture tokens, catalog storage and trust roots. This is not a new daemon
mode or production authority.

`make smoke-flat-query` runs the standalone `iceflowctl` against a loopback
projection frontend with **explicit** `FlatReads` enabled. PyIceberg writes
two long identity partitions and deletes the first from the current snapshot. The CLI
sends `examples/flat-read.textproto` over TLS and receives `surviving_id=2`;
the test compares the stored result and intent, verifies outcome-only lookup
and denies an ungranted caller the warmed data. This target requires cgo
and `ICEFLOW_ICEBERG_PYTHON` with the pinned manifest fixture dependencies;
DuckDB does not need the Iceberg extension for this path.

To run your own `QueryPlan` against the same disposable table, use the one-shot
demo from the repository root. It needs Go with cgo and a C compiler.
No Python environment, Azure account or existing bearer token is required:

```sh
make demo-flat-query
```

The output includes the CLI's `ExecuteTransactionResponse`: the read-complete
snapshot, first attempt, column type and value `2`. Set `ICEFLOW_DEMO_PLAN` to
an absolute or repository-relative path to try a different protobuf-text plan.
The one available table is `sales.items`; field ID `1` is `item_id` (`INT64`),
previously named `id`. The smoke test describes both catalog snapshots with
the CLI and checks that only the field name changed.
`ICEFLOW_DEMO_PLAN=examples/count-items.textproto make demo-flat-query` runs
`COUNT(*)` and `COUNT(DISTINCT item_id)` over the surviving row. Global counts
return signed 64-bit values, including zero on empty input; COUNT of an
expression excludes NULL. Signed INT32 and INT64 support `<`, `<=`, `>` and
`>=` between operands of the same width, and global MIN/MAX. Text operands
also support those four comparisons in binary order, without coercion. String MIN/MAX
use binary collation regardless of the connection default. BINARY MIN/MAX
compare raw BLOB values bytewise, without text conversion or collation. The extrema
preserve the input type, ignore NULL and return typed NULL on no non-NULL
input; they can share a projection with counts. Signed integer addition,
subtraction, multiplication and division operate at the wider operand width; this
does not coerce comparison operands or COALESCE arguments. There is no
floating intermediate in division: quotients truncate toward zero, NULL
propagates even for a zero divisor, and non-NULL division by zero or signed
minimum divided by minus one at the result width fails. There is no
caller-selectable collation or floating-point order in this profile. String
keys for ORDER BY, GROUP BY, SELECT DISTINCT and COUNT(DISTINCT expression)
use binary collation regardless of the native connection's default. Raw BINARY
keys support the same operations on byte strings without a text collation.
SELECT DISTINCT
eliminates duplicates across the complete flat projection; its order keys must
be directly projected fields. GROUP BY accepts one or more distinct direct
fields of the bound table, by name or ID. Its projections may use predicates
and COALESCE over those keys and COUNT, signed-integer, text or BINARY MIN/MAX, or INT32 SUM. Grouped
results can order by expressions in that same scope. DISTINCT can order by a projected grouping field
or the same projected aggregate; an unprojected aggregate is not an order key.
INT32 SUM widens to INT64, skips NULL inputs and returns a typed NULL if none remain.
On a complete, bounded single-table batch or materialized join, SUM of a direct INT64 field returns decimal(38,0).
On either bounded relation, an INT64 literal has the same SUM result type. It contributes once per
qualifying input row (once per distinct non-NULL value for DISTINCT), not once per aggregate output row.
SUM of a direct decimal field or typed decimal literal returns decimal(38,s) at the input scale s when the precision leaves
enough digits for the complete row bound: none for at most one row, one for up to ten, and so on. For a literal,
the magnitude of its known coefficient times the row bound must fit 38 digits, irrespective of declared precision.
Joins use the bound on pairs including unmatched preserved rows. For a Boolean literal join predicate,
the compiler uses the exact number of rows before filtering and grouping, without relaxing the join admission limit.
For a direct field, rows introduced only by NULL extension contribute nothing to SUM. When no pairs can match,
each row of a preserved input contributes at most once and an unpreserved input contributes nothing. This does not
apply to non-NULL literals: even a row with NULL-extended fields contributes the literal.
On either relation a literal FALSE or Boolean NULL in WHERE reduces the aggregate input bound to zero.
HAVING and pagination cannot provide this bound: they operate on the aggregate result.
A literal FALSE or NULL in HAVING does reduce the join's delivery bound to the schema alone, even for a global aggregate.
The DuckDB result stays an exact HUGEINT coefficient. The PostgreSQL fixture adapter translates before it
knows the materialized cardinality, so it limits fields to precision 34 and checks known coefficients against
4,096 repetitions, including on joins, unless its bound WHERE predicate excludes every row. A direct ordinary
comparison (`=`, `<>`, `<`, `<=`, `>` or `>=`) to a literal NULL is UNKNOWN even when the other operand is NULL.
It therefore excludes every row; `IS DISTINCT FROM` and `IS NOT DISTINCT FROM` do not have this property.
For a supported scalar literal, `IS NULL` and `IS NOT NULL` have definite Boolean results, including when the
literal is itself Boolean FALSE. Testing a field's presence instead cannot by itself prove the input empty.
For AND, OR and unary NOT, both binders track whether the condition can yield the required Boolean
value without equating UNKNOWN with FALSE under negation. They visit at most 64 expression nodes for this
refinement; an unexamined operand supplies no proof. Binding and execution still include the entire predicate.
An `IS TRUE` or `IS FALSE` test cannot hold when the tested predicate cannot produce that Boolean.
The materialized scan accepts the equivalent null-safe comparison with the Boolean literal on either side.
The opposite test can admit UNKNOWN, so the same exclusion does not apply to `IS NOT TRUE` or `IS NOT FALSE`.
For field-specific SUM bounds they also inspect required AND conjuncts, with a separate 64-node budget.
Each equality or null test applies only to its resolved input field. No fixed value is inferred from an OR or NOT child.
As a supported join's entire ON condition, the same ordinary comparison rules out matches, not preserved
outer rows. The compiler counts those rows before WHERE and does not reduce the input-pair admission cost.
Both binders accept precision 38 for a DISTINCT literal or a typed NULL literal: at most one
non-NULL value contributes regardless of row count. The typed compiler also accepts a DISTINCT sum of a direct
grouping field without spare digits: at most one non-NULL value contributes in each group. A same-ID field
from a different binding is not the grouping field. The SQL fixture adapter checks this condition against
the resolved GROUP BY keys, including keys named by output label or position.
Both binders also admit an ordinary or DISTINCT full-precision field sum under a direct `WHERE field IS NULL`
on that same binding: every surviving row contributes NULL to that sum. Other aggregates still see those rows.
Neither an outer join's ON condition nor HAVING supplies this guarantee.
Direct `WHERE` equality (`=` or `IS NOT DISTINCT FROM`) between the field and a decimal literal of its
exact type fixes its coefficient, in either operand order. An ordinary sum must fit at the row bound;
a DISTINCT sum needs room for just one copy. A range or equality to another column does not fix the coefficient.
For a materialized join, the compiler can also bound a direct field's DISTINCT sum by the row count
of its own input. Repeated matches duplicate values; outer extension introduces only NULL, which SUM ignores.
The SQL fixture adapter cannot use these runtime cardinalities.
Joined output sizing also accounts for a literal FALSE or NULL filter. Ungrouped projections and keyed groups
then charge the schema alone. A global aggregate still charges its single candidate row: projected literals
retain their full size, counts are zero, and sums and extrema are typed NULLs. Input and pair limits remain unchanged.
A projected wide sum requires an explicit `numeric(38,s)` cast at the input scale (`numeric(38)`
also works for zero scale). An unprojected sum can rank groups or be tested for NULL in HAVING without
a cast: neither exposes the numeric type as a result column. Unbounded prebound queries cannot use either widening.
A literal-only SELECT over a bounded decimal or fixed-binary input can still be a global aggregate: a supported
aggregate in ORDER BY establishes the single group, and HAVING may retain or discard it even on empty input.
A Boolean HAVING
predicate may use these aggregates and group keys. Every aggregate argument
is compiled against input rows and may not contain another aggregate.
The fixture SQL adapter can compare an integer aggregate to a grouping field
of the same width on either side of the operator. It does not implicitly widen
a key to match `COUNT` or interpret an output alias as a grouping field in HAVING.
Empty input forms no explicit groups. A projection of global aggregates
forms one group even on empty input. Each output may compose an aggregate with
typed literals, predicates or COALESCE, as in `examples/max-item-or-zero.textproto`;
an output may also be field-independent (for example a bound report label);
every input field in the projection must occur inside an aggregate argument.
HAVING may contain the only aggregate: a field-independent projection such
as `SELECT 33 FROM t HAVING COUNT(*) > 0` returns one row for nonempty
input and a typed empty result otherwise. HAVING without an aggregate also forms
one implicit group: `SELECT 33 FROM t HAVING true` returns one row whether the
input contains many rows or none. HAVING retains the group only when its predicate
is true. Without group keys, every input field in HAVING must be inside an
aggregate. A single-table query can order by an aggregate without projecting
it. Even when the only aggregate appears in ORDER BY, a literal projection
returns one row for empty or nonempty input before pagination.
An order key cannot read a field outside an aggregate in that group.
Computed grouping keys and nested aggregates remain unsupported.
The harness starts and stops its own TLS server, uses a fresh fixture catalog
for each run, and neither retains receipts between runs nor enables writes.

**Admission requirements for a two-table flat join.** A bounded native join
over two materialized batches does not authorize either input. Do not route a
join through the source-free path or use two independent current-head reads.
An explicitly enabled frontend must require the operation and post-operation
result to use the same two distinct table names and exactly that declared read
set, with no writes. Resolve both names and constraint digests from one
authenticated catalog view, check current read grants for **both** UUIDs and
install one ordinary durable read registration at that exact base. Head drift
before admission is a refusal, not permission to rebind one side. Existing
identities use ordinary authorized lookup, never recomputation.

Each protected scan must use the corresponding admitted table's metadata key,
the shared snapshot UUID **and** catalog record key, the caller's credential,
and a deadline no later than the durable holder's original stop. Each cache
borrow checks its role and current grants. Bound the total retained bytes,
cells and possible row pairs across inputs, not merely each table separately.
Require both grants before delivering a result: a successful second-table
borrow says nothing about a grant withdrawn on the first. No partial table,
result or replacement base may escape a read, authorization or cleanup failure.
An uncertain completion is never compensated with another write. The
single-table `FlatReads` setting alone must not opt in to this profile.

For a self-join, both direct scans must name the same table under distinct,
explicit aliases, and the request declares that table only once. The joined
frontend checks and pins its one UUID at the exact base, scans it once, and
uses the same immutable schema and row batch for both inputs. Aliases do
not confer separate grants or reduce the compiler's logical row-pair or
output bounds. Delivery still requires current access to the stored UUID.

The catalog's `PinJoinedRead` binds both UUIDs to one exact base. The
transaction coordinator can pass the tables, in query order, and that base's
record key to an explicit joined evaluator. For this path
`CompleteReadForCaller` first authenticates the command principal, then
performs ordinary durable completion, reauthenticates, and checks current
grants against **all** UUIDs from the verified stored intent before returning
rows. A denial at delivery does not undo `READ_COMPLETE`. The check observes
current grants; it does not prevent subsequent revocation. A one-table durable
read binds its protected scan to the admitted catalog record's location and
digest as well as the snapshot and table UUIDs. It uses the same delivery check
for its admitted table. The last protected scan is not a grant to return rows
after evaluation.

The source-free durable projection uses the same completion protocol with
an empty read set. Fresh authentication is still required. If the sole
completer observes a verified pre-write result-size refusal, it releases
the pin with that cause; it does not leave a pending attempt. An uncertain
completion, including an unreadable status, never authorizes release.

`NewProjectionFrontend` enables this path only with `JoinedReads` and a scoped
table reader. The default daemon does not set it. `ReadProjectionPair` uses
the read-only schema profile, not `ReadFlatPair`'s rewrite profile. Both cap the two
scans together at 4 MiB of object bodies returned to the scanner and 4 MiB
of retained encoded batches; those are not physical memory or closure-enumeration
limits. The native compiler additionally bounds total cells, row pairs and
worst-case result size. The operation and result use the same materialized
inputs. Direct INNER, LEFT, RIGHT and FULL same-type field joins and a
predicate-free CROSS join support qualified field projections. Each ON
condition can combine cross-relation field comparisons with AND, OR or unary NOT,
retaining their grouping. NOT of UNKNOWN remains UNKNOWN; only TRUE matches.
The SQL adapter resolves an unqualified ON field only when exactly one input exposes that name after
column aliasing. Qualifying the other operand does not disambiguate it; the typed plan carries the
resolved scan binding and field ID regardless of the SQL spelling.
A pair matching two alternatives contributes one row, not two.
Each comparison uses `=`, `<>`, `IS [NOT] DISTINCT FROM`, or an ordered
operator (`<`, `<=`, `>`, `>=`). Only `IS NOT DISTINCT FROM` matches two NULLs;
only `IS DISTINCT FROM` matches a NULL to a non-NULL value. Fixed-binary
join keys compare exact bytes at the same declared width; a different width or
a variable-length binary key is a type mismatch, even on an empty input.
Decimal keys likewise require equal precision and scale; their signed
coefficients compare exactly without conversion to floating point. A joined
WHERE filter can compare ordered values of either type, with the same exact
type requirement as the ON clause. A CROSS join
returns every pair, including pairs with NULLs; the pair bound applies before
filters or limits. An outer join preserves each
unmatched row on the indicated side(s) with typed NULLs for the absent side,
even when one scan returns no rows. The worst-case FULL row count is the
larger of the Cartesian product and the sum of input row counts. For a Boolean literal ON condition,
the output bound uses the known match outcome: TRUE matches every pair; FALSE and NULL retain only
unmatched rows from preserved sides. INNER, LEFT and RIGHT also accept a direct Boolean field or a direct field's
`IS [NOT] NULL` or Boolean truth test as the entire ON condition, optionally negated once. A bare field matches
only on TRUE; negating it matches only FALSE, not NULL. These predicates test the input value before
NULL extension, not as WHERE filters. INNER, LEFT and RIGHT can also combine field tests with
cross-relation comparisons or compare a direct field with a same-type literal inside ON. Two direct
fields of the same input can also be compared there; neither operand sees an outer-extended row.
Boolean literal terms may appear alongside those comparisons. `key_match OR NULL` matches only true keys,
whereas `key_match AND NULL` never matches. Outer rows are preserved after evaluating the whole predicate.
The fixture adapter preserves nested AND, OR and NOT in non-FULL joins under its shared predicate depth and node limits.
The literal is bound in its original operand position; a pair satisfying both sides of an OR is still one match.
A null test in a grouped projection or ORDER BY instead sees
the grouping field after extension. Testing the opposite binding is not equivalent to testing that field.
No cardinality discount applies to a field test. The pair limit is unchanged. The output bound counts rows and NULL messages; neither an empty input
nor a match failure waives either table's grant. Native execution is not
authority to return the rows. SELECT DISTINCT eliminates duplicate projected
tuples after NULL extension, with binary collation on string columns. Ordering
a distinct result requires the projected field or COALESCE with the same bound
operands in the same order, and the same `IS [NOT] NULL` test if one was projected.
A direct field's null test sees any NULL introduced by the
join, even if the original field was required. A merged key's null test sees the COALESCE result,
not either input in isolation. Matching just one operand, the other table's field ID
or an output label is insufficient. Pair and output
limits apply before duplicate elimination.
An ungrouped, nonaggregate join may project scalar literals alongside fields,
including under DISTINCT. Decimal literals use the same signed coefficient representation as joined fields;
fixed-binary literals retain all bytes and their declared width. Budget each literal's encoded size for every possible
output row before DISTINCT or pagination; an empty join still returns no rows.
Literals need not appear in the ordering for a page because their values cannot
distinguish two rows.
An ungrouped join may project or order by COALESCE of two
direct fields of identical logical type. This lets a typed FULL JOIN expose a
merged key even on right-only rows. Each projected value is budgeted at the
larger of the two source widths, including a possible typed NULL.
A join may instead project whole-result aggregates with optional scalar literals and sort its single group
by supported aggregates, including ones not projected. `COUNT(*)` includes every
joined row that passes WHERE, including NULL extensions; `COUNT(field)` skips
NULL, and `COUNT(DISTINCT field)` also removes duplicate values under the
same binary string collation. `COUNT` of a supported non-NULL literal counts the
joined rows, or at most one with DISTINCT; a NULL literal contributes nothing.
`SUM` widens an INT32 field to INT64; `MIN` and
`MAX` keep the ordered field's type, including decimal precision and scale
or fixed-binary width. Empty input produces one row before pagination: counts
are zero and sums and extrema are typed NULLs. Output accounting includes
the largest possible encoded value for each projection separately, even for
repeated extrema. GROUP BY may partition the joined rows by distinct directly
bound fields, using binary string collation. A grouped projection can mix
those fields with the same aggregates. When the entire grouping tuple comes from one binding,
the number of output groups cannot exceed that input's rows plus one all-NULL tuple if the other
side can contribute unmatched rows. This tightens output accounting only, not the join pair bound.
Ordering accepts direct grouping
fields and the same supported aggregates. The SQL adapter can group or sort
direct date and Boolean inputs as well as integers, including NULL values introduced
by an outer join. Dates compare by calendar day and use the same four-digit
ISO literal decoding as a single-table filter. Boolean join keys support equality and inequality, including
null-safe comparisons between inputs. For INNER, LEFT and RIGHT joins the SQL
adapter accepts `ON NOT (comparison)`: negating ordinary equality preserves
UNKNOWN for NULL operands, while negating `IS DISTINCT FROM` matches two NULLs.
These joins also accept a qualified Boolean field tested with `IS [NOT] TRUE`, `FALSE` or `UNKNOWN` as the
whole `ON` condition. The comparison uses the input value before outer extension and never returns UNKNOWN.
`USING` uses ordinary equality, so NULL
keys do not match. A merged or qualified Boolean can itself be the predicate,
including under NOT or an IS truth test. HAVING still requires a grouping key
when referencing a bare field. Ordered Boolean comparisons use `false < true`;
if either operand is NULL their result is UNKNOWN. This does not add Boolean extrema.
It accepts counts, INT32 sums and extrema of integers
or explicitly C-collated text in ORDER BY
without projecting them. Collating the sort result alone does not choose the
collation used by MIN or MAX. The adapter also accepts projected aggregate
names or positions, but still requires all grouping
keys for pagination. HAVING accepts scalar Boolean expressions over literals,
grouping fields (including NULL-extended keys), and aggregates, including ones
not projected. Input fields need not be grouping keys inside an aggregate.
HAVING does not expose projection aliases or permit nested aggregates. With
at least one aggregate projection, optional literal outputs and no grouping keys, HAVING filters the single
whole-join group, even on empty input; false or unknown yields no result row.
HAVING and an aggregate in ORDER BY can each introduce that group even when only literals are
projected. Neither permits a free input field in the projection or ordering.
Grouped SELECT DISTINCT removes duplicate output tuples, including literal positions, after HAVING and before pagination.
It may order by a projected grouping key or projected aggregate, but not a hidden one.
A typed join may project or order by one `IS NULL` or `IS NOT NULL` test on an aggregate. Its result is
a non-NULL Boolean even for the implicit group on empty input; under DISTINCT the order must repeat
the projected test, not merely its aggregate operand. The SQL fixture adapter requires an output label or
position for this DISTINCT ordering; a hidden aggregate need not have a cast solely to expose its result type.
Typed joins also project or sort by a comparison of an aggregate with another aggregate, a literal or a grouping
key of the same logical type. Ordinary comparisons may produce SQL NULL; distinctness comparisons cannot. DISTINCT
ordering must repeat the complete projected comparison. SQL fixture translation compares counts over stars or
direct columns to each other or to a bare signed decimal integer literal on either side. The literal must fit
BIGINT exactly; the adapter does not infer casts for arbitrary aggregate comparisons.
Empty input
has no explicit groups. The worst-case output budget allows one group per joined row even under DISTINCT.

Only one read-only operation and one result projection at operation zero
are supported. Both scan the one declared table. `Store.PinTableRead`
derives the effective stable ID, constraint-set digest and constraint graph
from the authenticated catalog and refuses a changed base at admission.
The durable attempt keeps its original conservative expiry. A **separate**
cursor root protects the exact pinned table for materialization; its release
does not complete the attempt. Every metadata, manifest and live data read
resolves a unique captured location and role and takes a freshly authenticated
borrow. `Manager.ReadFlatTable` accepts unpartitioned data or one Boolean, integer or temporal identity
partition without partition evolution: each manifest spec must match its table
metadata, its partition tuple must contain the partition field ID, and every
returned row's source value must match the tuple in both nullness and value. It neither prunes
files nor reconstructs absent data columns from paths or tuples. It refuses
other partition transforms, delete manifests, oversized inputs and unsupported
schemas. Deleted manifest entries are not live files. A scan's 64-object
closure cap and 4 MiB source limit are separate from admission: verification
walks retained snapshots before registration. The local native frontend's
resolver uses `tableio.WithClosureBudget(64, 4*sizes.MiB)` **per resolution**.
The resolver requires only `ClosureSource.Get`. Multi-table resolutions reserve GETs and declared bytes for
later selected tables' metadata and index roots, and one distinct-object slot for every such root.
Each index manifest keeps its GET, declared bytes and object slot reserved until it is opened, including while
earlier manifests' runs are checked on that same table.
Unknown lengths reserve no bytes but remain subject to the budget when the GET returns.
It counts repeated GETs, rejects excess calls before sending, and closes an
oversized response without consuming its body. If a body exceeds its declared
length, verification stops after at most one excess byte, including for Parquet
and index runs. Premature EOF or 100 consecutive empty reads also refuse the
closure. These checks do not interrupt a blocked transport read. The cap is on logical GETs
and admitted content lengths, not wire bytes, decoder allocations, total
transaction I/O across multiple resolutions or production deployment quotas.

The native query and post-operation result use separate statements over the
same owned frozen rows. Each binds at most 4096 input cells in a per-statement
CTE, with generated physical names derived from field IDs. Neither SQL names
from the file nor data values are interpolated. No temporary SQL table,
session-visible binding or external scan is needed. Only after durable
completion are the result rows returned. This is a bounded materialized
read, not a streaming cursor, a general Iceberg reader or a writable daemon.

`make smoke-durable-read` exercises the catalog's first durable read locally:
identify, pin, record a fixture result, repeat completion and look up its
receipt. It also checks lost and dropped replies for admission manifests, intents,
`NEW` and `READ_FAILED` status writes, and receipt-only lookup in a
fresh process given copied catalog records but no result payload. It uses fixture
storage and authentication; it runs neither the daemon nor a query engine and
does not test crash durability or writer takeover.

To serve an **existing signed catalog**, use the ordinary validated [binary
protobuf deployment bundle](#deployment-files-and-startup-loading-implementation-draft),
including its TLS material, Ed25519 public trust roots, Entra issuer and
audience, and a Blob identity scoped to read the configured catalog:

```sh
go run ./cmd/iceflowd -catalog-only -config /path/to/manifest.pb
```

By default the publication outcome policy is `terminal-only`. To allow positive
proof that a COMMITTING proposal is the exact current pointer, also specify
`-observe-head-commit` (`terminal-or-exact-head`). Without `-catalog-only` the
switch is rejected. The init facade likewise requires one unambiguous
catalog profile: applying both reader selectors in either order fails before
deployment loading. Positional arguments are rejected rather than silently
ignoring profile switches after them. Neither policy can turn a failed lookup
into an abort.

In another terminal, check **data readiness**, not just whether the socket is
listening. The read-only client accepts a valid Entra app-only access token
on stdin, not as an argument. Enter the actual public hostname and port;
system trust is used unless `-ca` supplies an explicit CA bundle. Each
explicit `-ca`, `-cert` or `-key` path must open a regular file of at most
4 MiB. Symlinks to regular files are accepted; on Unix a named FIFO is
refused without waiting for a writer. These checks precede the bearer read:

```sh
go run ./cmd/iceflowctl -endpoint "$PUBLIC_ENDPOINT" -ca "$CA_FILE" snapshot < "$TOKEN_FILE"
go run ./cmd/iceflowctl -endpoint "$PUBLIC_ENDPOINT" -ca "$CA_FILE" snapshot "$SNAPSHOT_ID" < "$TOKEN_FILE"
go run ./cmd/iceflowctl -endpoint "$PUBLIC_ENDPOINT" -ca "$CA_FILE" ancestor "$SNAPSHOT_ID" 1 < "$TOKEN_FILE"
go run ./cmd/iceflowctl -endpoint "$PUBLIC_ENDPOINT" -ca "$CA_FILE" tables sales < "$TOKEN_FILE"
go run ./cmd/iceflowctl -endpoint "$PUBLIC_ENDPOINT" -ca "$CA_FILE" outcome "$KEY" < "$TOKEN_FILE"
```

`snapshot ID` requests that exact catalog snapshot; failure never falls back
to the head. `describe`, `access` and `owner` validate namespace and table
arguments before opening a local session or reading credentials, using the
same exact-name rule as `tables`. `describe NAMESPACE TABLE [SNAPSHOT-ID]` accepts the same selector
on a frontend with protected schema reads and checks **current** grants even
for an old table. The CLI displays the description only if the returned name
matches and the table UUID is canonical and non-nil. To detect a dropped
and recreated table, `check-table NAMESPACE TABLE EXPECTED-TABLE-UUID [SNAPSHOT-ID]`
makes the same single description request and withholds output unless the UUID
matches. This checks the selected observation, not the identity at a later read or write.
`check-schema NAMESPACE TABLE EXPECTED-TABLE-UUID SNAPSHOT-ID SCHEMA.textproto` additionally compares
the complete ordered Iceflow `Schema` with an independently recorded expectation. The client validates
the bounded regular file before reading credentials. One ordinary historical `DescribeTable` must succeed
under current grants; this neither binds constraints to expected definitions nor checks any data file.
Neither selector is an option to execute a transaction in
the past; `tables` lists only the current catalog.

`tables NAMESPACE [PAGE-SIZE [PAGE-TOKEN]]` returns one page, including the
continuation token when present. Pass it unchanged for the next page; size
zero uses the server default. Before reading credentials, the CLI checks the
requested namespace. Before display it checks the page size, namespace, strictly
increasing table names and distinct canonical table UUIDs within that page.
Names must be nonempty UTF-8 without slashes or control characters; they are
not trimmed or normalized. Continuation tokens are not names. It refuses an empty
page with a continuation or a continuation equal to the one it sent.
Each page checks the current catalog and
grants again, rather than pinning one view across calls.
`outcome` requests only the caller's receipt. `describe NAMESPACE TABLE`
requires a frontend with a protected table reader and fails on `-catalog-only`.
`query KEY RFC3339-DEADLINE PLAN.textproto` submits a durable read, not SQL.
Both `query` and `stream` require an absolute deadline exactly representable in
protobuf nanoseconds. Extra fractional zeros are accepted; a nonzero digit
past nanoseconds or an out-of-range zone offset is refused before reading the plan.
In local-session mode `-` in place of the filename selects stdin; either
source has the same 64 KiB byte limit and protobuf validation. Endpoint
mode refuses the dash without consuming the bearer credential.
`iceflowctl deadline 50s` computes a prospective UTC timestamp from the client
clock without contacting a server or reading credentials. With `query`, `-format csv`
emits the one completed query's rows, not its receipt. Both unary CSV and
Parquet exports require a transaction ID, a nonzero attempt ID, a valid read
snapshot ID and exactly one retained batch. A missing or expired batch is
not a successful empty export. With `stream`, CSV encodes one
validated page at a time with the same cell encoding and a single header.
Both CSV paths render finite floats at their declared width without losing
signed zero. They reject NaNs and infinities without emitting the affected batch.
The offline CSV seed importer accepts decimal float input at its declared
width. Hexadecimal forms, digit separators, nonfinite results, overflow and
nonzero significands rounded to zero are refused before it emits any IPC.
Decimal cells use their exact signed unscaled integer and declared scale,
including trailing zeros; no floating-point conversion is involved.
TIME cells use `HH:MM:SS.ffffff` without a date or time zone, preserving all six
microsecond digits; the local seed importer accepts the same exact spelling.
Binary cells use `\x` plus lowercase hex pairs; empty binary (`\x`) is not NULL (`\N`).
It withholds terminal-page bytes until normal RPC completion. Earlier pages
can survive a failure; the exit status determines whether the export is complete.
Use the same key, absolute deadline and plan to refer to the same request;
use `outcome KEY` after a lost reply rather than assuming re-execution or
stored-row replay. If an earlier receipt supplied a transaction ID, use
`outcome KEY EXPECTED-TRANSACTION-ID [EXPECTED-ATTEMPT]` to withhold even a well-formed response
for a different transaction or attempt. Supply the positive attempt number from an earlier receipt
to check that specific attempt; this does not request historical state. Both IDs are checked locally,
not used to select or authorize the lookup. The CLI withholds a receipt with missing transaction identity,
missing nonpending attempt, malformed state, or unexpected rows. A commit, conflict
or completed read must identify its snapshot; definitive noncommit requires a known
reason. An explicit indeterminate outcome is not evidence that replay is safe.
For a saved **publication** receipt, `check-commit KEY TRANSACTION-ID ATTEMPT SNAPSHOT-ID SEQUENCE`
compares all four expected values against one outcome-only lookup. A completed read at the same snapshot
is not a commit. An expired payload does not invalidate a matching commit. The client does not make
a separate snapshot request. The server's existing outcome policy still determines what it can prove;
a failed lookup does not establish noncommit.
`check-read KEY TRANSACTION-ID ATTEMPT SNAPSHOT-ID` checks the corresponding completed-read state,
not a publication at the same snapshot. It needs no result payload and makes no claim that one is available.
`check-noncommit KEY TRANSACTION-ID ATTEMPT ERROR_KIND_NAME` compares a saved definitive noncommit
against one outcome-only lookup. It accepts only known, nonzero protobuf reason names. An absent,
pending, conflicted, or indeterminate result is not a matching negative decision.
`check-conflict KEY TRANSACTION-ID ATTEMPT CONFLICT-SNAPSHOT-ID` requires the
conflict variant and its retained fence head. Advancing the catalog afterward
does not change the expected snapshot. This outcome-only check does not retry a write.
A source-free plan requires a projection frontend; a
table plan requires its explicit `FlatReads` option. The GET-only daemon
rejects both. For example, against such an opted-in frontend:

```sh
go run ./cmd/iceflowctl -endpoint "$PUBLIC_ENDPOINT" -ca "$CA_FILE" \
  query "$KEY" "$DEADLINE" examples/flat-read.textproto < "$TOKEN_FILE"
```

`-cert` and `-key` supply a client identity when mTLS is required. All
responses are protobuf text. The CLI has no mutation or bootstrap command.
The equivalent `grpcurl` snapshot request is:

```sh
grpcurl -cacert "$CA_FILE" -import-path proto -proto iceflow.proto \
  -H "authorization: Bearer $ACCESS_TOKEN" -d '{}' \
  "$PUBLIC_ENDPOINT" iceflow.CatalogService/InspectSnapshot
```

If client certificates are required, also pass `-cert` and `-key` with their
file paths. A successful response identifies the verified committed snapshot.
Listening alone verifies neither the storage identity nor the signed catalog.
Stop the foreground service with Ctrl-C, or send SIGTERM to the daemon.
An interrupted `Serve` is a normal exit. If it reports a listener fault
instead, the daemon does not suppress it just because a signal also arrived.

This mode supports `ListTables`, `InspectSnapshot`, `InspectAccess`,
`ResolveOwner` and the admin-only `GetGrants`. For an existing durable read,
`TransactionService/GetTransactionResult` with
`{"idempotencyKey":"<original-key>","outcomeOnly":true}` returns the caller's
own state without rows. Authentication is fresh, even after the execution
deadline. A completed read's intent must name its identity, and its exact base
must be on the signed current ancestry. A different principal derives a different
transaction, even for the same key. The same request can report a failed
publication admission or a terminal commit whose acknowledgement, proposal,
intent and exact snapshot verify on the current ancestry. It does not fence
an unresolved publication or return stored rows. It can also verify a terminal
fence's retained pointer, ancestry and decision when its exact fenced snapshot
is on the current ancestry; observing that record neither takes a lease nor
repeats the fence.
It does not bootstrap an empty
catalog, pin or read table files (`DescribeTable` is unavailable), execute
queries, write, or run maintenance. It constructs no Raft manager or dispatcher;
the catalog reader receives only Blob `Get`. Without `-catalog-only`, startup
selects the full database and fails rather than falling back.

### Full database initialization

Scaffold the production service's `service/context/` and `service/errors/` packages with
`github.com/gostdlib/base/genproject`. Generate the service-owned `service/init/`
wrapper with `github.com/gostdlib/base/init/geninit`; `main` imports that
wrapper, never `github.com/gostdlib/base/init` directly.
The standalone conformance runner remains a separate test-only module.

`main`:

1. Builds one `InitArgs` with real service and build metadata.
2. Calls the generated Iceflow `init.Service(args)`.
3. Immediately defers Iceflow `init.Close(args)`.
4. Creates the service top-level context through the generated `context`
   package.
5. Starts the selected transport.

Azure clients, the DuckDB engine factory, and maintenance workers register
initializers and closers with `RegisterInit`/`RegisterClose` before `Service`
runs, using package initialization and explicit side-effect imports. Initializers
run in registration order, return setup failures, and treat the shared `InitArgs`
as read-only. Logging, tracing, metrics, signals, worker pools, and memory limits
are configured through initialization options, not reimplemented in `main`.

Registered closers run in parallel and must complete within the framework's
30-second budget. A registered service shutdown coordinator owns the ordering
of dependent resources: stop admission, cancel/drain owned work, join I/O, then
close the clients it uses. Independent closers must not close a client while
that coordinator still needs it. Failure to resolve a possible publication
within shutdown's bound leaves durable indeterminate evidence for recovery;
shutdown never fabricates an abort or releases data protection before I/O stops.
The service-owned `init` closer closes the transport's entry gate with
`StopAdmission`, then calls `Application.Shutdown`
([application lifecycle](#application-lifecycle)), and finally the transport's
`Close`, which cancels and joins the calls still running
([transport lifecycle](#transport-lifecycle)). All three share one 25-second
context; the closer logs every failure, including a Shutdown whose wait
expired, as an incomplete shutdown, and neither waits further for nor retries a
shutdown operation that is still running.

Its initializer loads the deployment configuration with `config.Load`, then
builds the `Application` with `service.New`, the TLS configuration with
`config.LoadTLS` and the transport with `transport.New`, in that order, and
publishes the `Application` and transport only once all of them succeed. A
failure after `service.New` returns joined with `Application.Shutdown`'s error.
Full database startup is not operational. `service.New` builds the Entra authenticator and
the catalog's access checker, checks the clock declaration with
`config.CatalogClock`, reads the trust roots with `config.LoadSignatures` and
builds the Ed25519 signature verifier over their keys, then fails with a
permanent `UnsupportedOperation` because the catalog's trusted publisher,
closure and control dispatch providers are not available to startup. It
fails before it builds anything that needs closing, so startup never reaches
`config.LoadTLS`. Those providers are not stubbed: a publisher checker needs
real generation, peer, incarnation and exclusive-process authority and a
production Raft manager; `tableio.NewClosureResolver` walks the supported
native Iceberg v2 and index profile across a selected catalog snapshot, but
is exercised through catalog read roots and non-deleting sweep planning only
with fixture storage and policy, not in startup or destructive GC; and a control dispatcher must durably retain exact
pending write effects, scope accounting and completion reservations, with
recovery, before it dispatches. Static configuration, an empty closure or an
in-memory dispatcher would be permissive substitutes, not those providers.

Dragonboat is initialized with an in-memory state machine and an
instance-specific disposable LogDB/WAL root. No Dragonboat path is reused after
restart. Where the deployment provides tmpfs, the Dragonboat root is placed
there; otherwise it uses the same disposable local-storage contract as DuckDB
spill.

### Application lifecycle

The transaction coordinator and maintenance manager each own a separate
`service/internal/admission` gate, shared across copies of that component.
Shutdown closes the gate, cancels admitted calls and waits for their return;
a caller can abandon its wait without reopening admission. The coordinator
retains the catalog's receipt or resolution alongside its error even when
shutdown caused cancellation. Neither component closes its borrowed clients.

`service.Application` owns call admission and the ordered teardown of the
dependencies it acquired. Its zero value, and one `New` did not return, admit
nothing.

- Every method that takes a context admits its call before it reads any other
  argument or touches a dependency. A nil Application, or one `New` did not
  return, refuses with a permanent `InvalidArgument`; one whose `Shutdown` has
  begun refuses with a retryable `CatResource`/`TemporaryUnavailable`, which
  the transport sends as `Unavailable`; and a context already done refuses
  with its `Canceled` or `DeadlineExceeded` request error, in that precedence.
  This gate is the application's own: a call the transport admitted before
  `StopAdmission` and that was still authenticating reaches it and is refused
  rather than reaching a closed dependency.
- An admitted call runs with a context that `Shutdown` cancels, with a cause
  saying that the application is shutting down, and stays admitted until every
  piece of synchronous work it owns, including each send of a streamed query,
  has returned. Cancellation does not turn an indeterminate transaction outcome
  into an abort.
- The first `Shutdown` closes admission permanently, cancels every admitted
  call and starts the one shutdown operation on the context pool's `Default`
  pool, never a `Limited` pool the caller's context carries, under a context
  that the caller's cancellation does not cancel. Every `Shutdown`, concurrent
  or later, waits for that same operation; none starts another or repeats a
  step.
- The operation shuts the maintenance, query and mutation frontends down at
  once, each on its own job so that one that does not return cannot delay the
  others, and joins those jobs. It then waits until every admitted call has
  returned, and only then closes the cluster manager, the engine, the cache and
  the catalog, in that order, each after the previous one closed. When a
  frontend fails, it closes no backend; when a close fails, it closes nothing
  after it. Neither failure shows that work using the remaining dependencies
  stopped, so they stay open, admission stays closed and nothing retries the
  operation automatically.
- `Shutdown` returns nil only once every step has succeeded. A failure returns
  the joined frontend failures or the failure of the first close that failed. A
  caller whose context ends first, even after the operation has finished,
  receives its own `Canceled` or `DeadlineExceeded` request error and learns
  nothing about the operation, which continues and still owns what it has not
  closed. Work that ignores cancellation holds the operation until it returns;
  no timer forgets that ownership, and no step aborts a transaction or releases
  publication protection its holder has not released.
- When a constructor fails, `New` releases what it had acquired under the same
  rules: it shuts down the frontends it built, then, only if all of them
  succeeded, closes the backends it built in the same order, stopping at the
  first failure. The constructor's failure stays primary and is joined with
  every cleanup failure. A dependency becomes a teardown step only from its
  constructor's successful concrete result, never through a nil value behind
  an interface.

The lifecycle is tested in-process with private teardown steps, a held catalog
read and deterministic barriers, including a `Limited` pool without a free
slot. The concrete frontends' shutdowns and the cluster manager's and engine's
closes are still placeholders, and `New` does not yet reach them, so no real
dependency has been shut down through it.

### Service context

Normal service code imports the generated service `service/context/` as plain `context`;
the standalone harness correctly uses `base/context` because it has no local
wrapper. Neither uses the standard-library context package. Keep the generated
base API re-exports, and add initialized clients only at the marked
`Background()`/`Attach()` insertion points with corresponding accessors.

Create the root with `Background()` after `Service()`. At external RPC context
boundaries use `Attach()` while preserving caller cancellation/deadlines; do not
attach a second time to a context created by `Background()`. Required Blob,
engine, and authorization clients must pass startup validation, not be replaced
with nil values or success-returning no-ops. Access pools, tasks, logging, and
metrics through this context rather than reconstructing them per request.

## Configuration

Constructors use the functional-options methodology:

- Unexported `options` value with field/default/interaction documentation.
- Optional `defaults()` with value semantics.
- `Option func(options) (options, error)`, followed in source by `With*`
  functions and then the constructor.
- Constructor variadic named `options`; a `resolveOptions(opts []Option)`
  helper avoids shadowing the `options` type inside the constructor.
- Defaults first, then options in order using each returned value and error,
  then final `validate()` and construction from the resolved values.
- Single-field checks in `With*`; cross-field checks in `validate()`. Later
  scalar options win; append-style collection options accumulate as documented.

Configuration includes:

- Azure account, container, and root prefix.
- Credential-chain selection.
- Accepted authentication providers, Entra tenants, issuers, audiences, and
  optional discovery-document URLs.
- A deployment-provisioned cluster-administrator principal allowlist, identical
  across instances; delegated grants live in the catalog, not process config.
- gRPC public and administration listen endpoints.
- Dragonboat Raft endpoint, bootstrap members, timing, and node weight.
- Recovery authority/trust roots, authorized successor/member incarnations,
  and automated recovery policy.
- Local temporary root.
- Query memory and temporary-storage limits.
- Query and upload concurrency.
- Cache memory/disk/handle budgets and bounded immutable-fetch flight/waiter
  concurrency and service-work timeouts.
- Constraint counts, key width, dependency-closure size, cascade work/depth/row
  limits, index run size/count, codec versions, and explicit scan-fallback budget.
- Per-principal/instance cursor quotas, page limits, idle timeout, and maximum
  cursor lifetime.
- Query, upload, and commit-resolution timeouts. The transaction coordinator applies the resolution
  timeout to both explicit resolution and lookup by key, never extending the caller's deadline. A timeout
  supplies no negative publication evidence. Direct catalog-only frontend lookups do not traverse the coordinator.
- Historical table-data/time-travel retention, Iceberg snapshot age/count and
  ref-retention policy, and result-payload retention.
- Capacity for permanently retained identities, catalog ancestry, evidence,
  and deletion tombstones.
- Reader/writer registration quotas, expiry uncertainty bound, hard deadlines,
  publication-lane queue/reservation limits, paired-section budgets, and the
  per-process Blob lease-acquisition ID capacity.
- The server clock declaration: the Azure Date clock's error bound, the local
  monotonic clock's rate error, the maximum Date sample age, and the assertion
  that the host is not suspended while Iceflow runs.
- Orphan grace period.
- Maintenance intervals.

Optional scalar fields use `isset` only when an explicit zero differs from
absence. Assign the result of `Set`/`Unset`, and check `IsSet()` before a
presence-sensitive `V()` read. Required nonzero IDs stay ordinary typed values.
Durations remain `time.Duration`; the design does not invent `isset.Duration`,
`isset.Time`, or a generic `isset.Of`. Generated protobuf fields are converted
at the boundary rather than edited.

An internal `isset` or Go struct's JSON marshaler does not define protobuf
presence. Explicit conversion maps meaningful unset values to absent
optional/message fields and preserves a present zero where the protobuf
contract distinguishes it. Native protobuf integer fields retain their width;
configuration integers and durations must also fit their Go destination types
without saturation, truncation, or overflow.

### Deployment files and startup loading (implementation draft)

The proposed startup contract uses a versioned binary protobuf bundle, not JSON,
YAML, textproto, or an environment-variable document. `config.Load` receives the path
of a manifest record. The manifest references exactly three component records:

| Component | Ownership |
|---|---|
| Node | Azure account/container/prefix and credential selection; public/admin listeners; local and bootstrap member descriptions; disposable root. |
| Security | TLS file references, Entra issuers/audiences, administrator principals, and recovery trust-root references. |
| Resources | Declared resource, concurrency, timeout, lifetime, retention, index, and temporary-storage limits. |

`proto/config/config.proto` owns the draft configuration wire schema. Every file has
`format_version = 1` and an explicit manifest/node/security/resources variant.
Each manifest reference contains a relative local path and the lowercase
SHA-256 of the exact component bytes. References must be distinct and resolve
inside the manifest directory; they cannot escape through `..`, absolute
paths, or symlinks. There are no recursive includes or section merges.

Read the manifest once, then bounded component bytes, verify their hashes, and
decode the expected variants strictly. Reject unknown fields, unknown enum
values, malformed UTF-8, unsupported versions, missing sections, and duplicate
identities. A manifest is at most 64 KiB; each component is at most 4 MiB.
Files must be regular, and the actual bytes read remain bounded if a file grows
after inspection. The protobuf decoder permits at most 16 nested messages;
configuration v1 has no map fields.
These are format/parser bounds, not replacement defaults for deployment budgets.
An operator publishes components before atomically replacing the manifest.
A racing or incomplete update fails loading rather than mixing generations.

The node component is a per-process launch artifact. Before each launch, the
launcher or provisioner supplies fresh local process-incarnation and replica IDs
and republishes the manifest; security and resources components may be reused.
Loading validates identity shapes and distinctness, not historical freshness or
membership authority. A local candidate joining an existing generation need not
appear in the historical bootstrap list; runtime quorum and Blob checks decide
membership.

Relative TLS/trust-root references resolve against the security component's
directory; the relative disposable root resolves against the node component's
directory. Explicit absolute paths for those resources are permitted. Native
TLS/key material remains in its native format, not embedded in the protobuf
bundle. Loading configuration does not grant recovery authority or replace
cryptographic verification of those resources.

The server certificate and private key are required. A client CA is optional:
without it, use server-authenticated TLS; with it, require and verify client
certificates in addition to bearer authentication, never instead of it.
Version 1 requires at least one issuer and administrator. Recovery trust roots
may be empty, but authority checks requiring signatures then fail closed.

Credential selection is explicit: `UNSPECIFIED` is invalid, `MANAGED_IDENTITY`
never falls back to a credential chain, and `DEFAULT_CHAIN` opts into the standard
Azure SDK chain. In managed-identity mode, an empty client ID selects the
system-assigned identity; otherwise the ID must be a canonical non-nil UUID.
In default-chain mode the configured managed-identity client ID must be empty;
the chain uses its own credential inputs. Loading never changes the process
environment to inject an identity into that chain. Both modes send bearer
tokens, so the account URL must be an absolute `https` Blob service URL with a
host and without user information, a query (including a SAS) or a fragment;
plain HTTP is invalid, and there is no insecure-transport option.

Apply only the existing explicit `WithTemporaryRoot` override, in order, before
final validation; the last override wins. An empty override or nil option is
invalid, as is a path containing invalid UTF-8 or NUL. A relative override
resolves against the process working directory, not the node component's
directory; the option itself preserves its input and performs no filesystem I/O.
Do not read per-setting environment overrides, silently fill budgets,
create the disposable directory, contact Azure, or start background work.
The explicitly selected SDK credential chain's inputs are not configuration
section merges or per-setting overrides.
After validation, publish one exclusively owned immutable configuration.
Configuration changes require a process restart; there is no partial reload.
Changed bootstrap membership is never authority to replace an active generation.

Declared numeric safety/resource limits are required and positive, except an
explicitly present zero disk-cache byte limit disables the optional disk tier.
That field uses protobuf presence: omission is invalid, not another spelling
of disabled. Memory caching and the other disposable-storage owners still
require their declared budgets.
Byte quantities are bytes; durations use valid `google.protobuf.Duration` and
must fit a positive `time.Duration`. Counters must fit their Go integer types.
Validate intrinsic relationships, including per-principal versus per-instance
cursor quotas, idle versus maximum cursor lifetime, and each single-operation
disk ceiling fitting within the usable temporary-storage capacity.
The temporary-storage policy explicitly names total capacity, reserved
headroom, and the Raft ceiling; cache, query-spill, and transaction-staging
ceilings remain distinct. Pass the same policy to all disposable-storage owners.
Each cache/Raft ceiling fitting the usable capacity is an intrinsic feasibility
check, not a static partition or proof of combined usage. This configuration
validation is not a substitute for charging every disk owner to one ledger
or for the combined-disk load-test gate. The ledger passed to the cache in
full-service composition does not account for Raft or engine files.

The resources component's `clock` message declares the bounds of the catalog's
server clock policy, whose maximum uncertainty is
`lifetimes.expiry_uncertainty`. Every field is required and none has a default:
`server_time_error` must be a present, nonnegative duration, and
`max_rate_error_ppm` must be explicitly present, because zero is a meaningful
bound for both; `max_sample_age` must be positive; and
`host_suspension_disabled` must be true, since false is a missing assertion
rather than a weaker policy. Load rejects an absent declaration and a policy
that `catalog.ClockPolicy.Validate` refuses. That method applies the catalog's
own construction check: a positive uncertainty whose double is representable, a
server time error within it whose double plus the one-second Date quantum stays
below twice the uncertainty, a positive sample age and a rate error below one
million parts per million. `config.CatalogClock` repeats both checks on any
configuration, including one built directly, and returns the policy that
`service.New` gives the catalog. These are trusted deployment assertions, not
measurements: no code measures a clock, and nothing establishes that the Azure
Blob endpoint's clocks, the host's monotonic clock or its suspension behavior
stay within them. A declaration outside the deployment's real behavior voids the
catalog's lease and lifetime reasoning.

Listener addresses may bind wildcard interfaces; advertised owner/cursor and
Raft addresses must name a non-wildcard host and nonzero port. Query construction
uses the local member's advertised owner endpoint, never the public listener.
Address validation is syntactic and performs no DNS lookup. Hosts are IP literals
or ASCII names with 1-63 byte labels containing letters, digits, underscores and
interior hyphens, at most 253 bytes plus an optional trailing dot. Text containing
only digits and dots must parse as an IPv4 address. Brackets enclose only IPv6
literals; an optional IPv6 zone contains only ASCII letters, digits, `.`, `_`,
`~` and `-`.
Catalog construction receives reader/writer/queue bounds, expiry uncertainty,
paired-section and lifetime/wait budgets, retained-control capacity and the
server clock policy that `config.CatalogClock` forms.
Maintenance receives the configured Iceberg age/count retention as well as
history, result, and orphan retention. No configured limit may be lost at a
constructor boundary merely because the downstream implementation is pending.

The shared Blob client's upload timeout bounds one logical `Store.Put` call,
including its SDK subrequests and any retries permitted by the write protocol.
It applies to immutable uploads and conditional pointer writes. An earlier
caller deadline wins, including a shorter publication protocol deadline;
retries do not restart this budget. Lease operations keep their separate
protocol budgets. This timeout does not authorize retries or prove that an
ambiguous durable operation aborted or that protected data may be released.

The wire source, its generated bindings and `config.Load` exist. Load reads the
manifest and exactly its three components beneath the manifest directory through
`os.Root`, verifies each component's exact-byte digest before strict decoding,
converts every declared field with checked integer/duration conversions, and
validates the node, security and resource sections, including the native
temporary-storage feasibility and credential-mode/client-ID checks, after
applying the temporary-root override. It returns one immutable configuration or
a classified error and never a partial value: invalid input is a permanent invalid
argument, cancellation and expired deadlines keep their request types, and
file-system failures keep their causes as not-found, unauthorized, temporarily
unavailable or internal storage errors. Relative paths are joined to their
origin directory as written, never cleaned; Load reads no TLS or trust-root file
and does not inspect the temporary root. Loading checks member and principal form
and distinctness, not codec support, runtime admission, membership freshness or
authority, or shared disk reservation. Every represented native policy reaches its constructor
arguments: lifetime, retention, upload-timeout, advertised-endpoint, credential
mode/client ID, and temporary-storage values. The same unchanged temporary total
and headroom reach the cache, DuckDB engine, transaction, and cluster
constructors; they are not per-owner partitions. The Raft ceiling also reaches
the cluster constructor. The Blob adapter constructs the configured Azure credential
without fetching a token at construction, bounds uploads by their timeout and
enforces the lifetime lease-acquisition-ID capacity. The remaining stubbed backends
do not enforce their policies. The in-memory
[disk reservation ledger](#disk-reservation-ledger), the
[staging file owner](#staging-file-owner) and its
[staging scope](#staging-scope-ownership) exist, but no production code
constructs or shares any of them; a staging file cleans only itself and a scope
only its registered files and its own directory, and instance-wide cleanup and
disk enforcement remain pending.
Real-Azure compatibility is still unverified.
Broader required settings, including Raft timing, Iceberg ref retention, query deadlines/table-count bounds,
and replay-cache memory, are not all represented in this draft yet.

`config.LoadTLS` exists and reads the TLS files, and `config.LoadSignatures`,
described below, reads the recovery trust-root files. LoadTLS takes the
certificate, private-key and optional client CA paths of an immutable
configuration and checks them as Load does, including in a configuration built
directly rather than by Load. It opens each path as given: Load has already
resolved relative references against the security component's directory, and a
relative path in a directly built configuration resolves against the working
directory. Absolute paths and symbolic links are allowed, and no directory
confinement or file permission policy applies. Each
file is opened read-only without waiting for a FIFO writer and read by Load's
bounded reader, which requires a regular file, bounds both its reported size
and the bytes actually read by a fixed 4 MiB per-file parser bound that is not a
deployment option, and closes it, keeping close failures. Parsing uses the
standard library's native PEM rules. `tls.X509KeyPair` skips blocks that are not
certificates, keeps every certificate block as the chain but parses only the
first, takes the first private-key block and requires it to match that
certificate; it checks no host name, validity period, revocation or chain.
Without a client CA the configuration is server-authenticated TLS. With one,
`x509.CertPool.AppendCertsFromPEM` fills a fresh pool, skipping blocks of other
types, blocks with headers and certificates that do not parse, and must accept
at least one certificate; acceptance does not show that every block or byte was
valid. Clients must then present certificates that verify against that pool
alone, with no system-root fallback, in addition to bearer authentication. The
minimum version is TLS 1.2; the maximum version, cipher suites, curves and ALPN
are left to `crypto/tls` and gRPC's credentials, which clone the configuration,
add `h2` and default to TLS 1.2 as well. Each call returns a fresh, caller-owned
configuration, certificate, private key and pool; nothing caches, watches or
reloads them, and the caller must not change them after handing them to the
transport. The three files are read one after another, not as an atomic
snapshot. Cancellation is checked before each open and read and before success,
but does not interrupt a system call or parse in progress. Invalid paths, files
that open but are then refused as irregular or oversized, and malformed,
mismatched or unusable material are permanent invalid arguments; cancellation
and every failure to open, stat, read or close a file, including an irregular
file that fails to open, are classified as Load classifies them. File errors
name the file's role and keep file-system and close causes.
No error includes file contents: key-pair and client CA parse failures omit the
standard library's error, whose text can repeat PEM block types from the files.
Every failure returns no configuration. No deployment
host-name, certificate-lifetime, revocation, key-protection or rotation policy
exists, and full database startup does not reach the loader while `service.New` refuses to
compose ([service initialization](#service-initialization)).

`config.LoadSignatures` returns the Ed25519 public keys of an immutable
configuration's trust roots, in configuration order, for the catalog's
[signature verifier](#genesis-and-recovery-records). It checks every
trust-root path as Load does before it opens any file, then opens and reads
each path exactly as LoadTLS reads its files: as given, read-only, without
waiting for a FIFO writer, as a regular file within the same 4 MiB parser
bound, closed before the next one opens and classified as LoadTLS classifies
its failures. Each file must hold exactly one PEM block of type `PUBLIC KEY`
without headers, with nothing but ASCII space, tab, carriage return and line
feed outside it, and that block must be the canonical DER SubjectPublicKeyInfo
of an Ed25519 key. Certificates, private keys, other key types, further blocks,
including a malformed or unterminated block before a well-formed one, and any
other content are permanent invalid arguments rather than skipped.
`signature.New` copies the keys and rejects a repeated one. An empty trust-root
list yields no keys, and its verifier refuses every signature. Errors name the
trust root's position, keep file-system causes and include neither file
contents, PEM block types nor the standard library's parse error. Each call
reads the files again, one after another rather than as an atomic snapshot;
nothing caches, watches or reloads them. Loading a key grants no recovery
authority, and no deployment key-provisioning, rotation or revocation policy
exists. `service.New` calls it, but full database startup still stops at the catalog's
missing providers.

Store byte budgets in bytes, with `sizes.KiB`/`MiB`/`GiB` for binary defaults.
`sizes.Byte` counts eight bits, not one byte. Keep rows, worker counts, and
element capacities distinct from byte limits; retain documented decimal Azure
limits and distinguish bit/s from byte/s when admitting bandwidth.

Go declaration signatures stay on one line. A signature over 140 characters
uses shorter names or a required-arguments struct whose `validate()` is called
by the callee. Context stays first and functional options last, outside that
struct. Call sites may wrap; Go comments target 120 columns, not an 80-column
code limit.

## Concurrency Design

Iceflow uses the service context and `base/concurrency` methodology:

- No standard-library `sync` imports.
- No raw goroutines.
- No `golang.org/x/sync` primitives.
- Import `base/concurrency/sync` as `sync`; use pool-backed `sync.Group`, not
  `WaitGroup`, and typed `sync.Pool[T]`, not an untyped object pool.
- Query execution uses a named Limited pool.
- Parallel uploads use a separate Limited pool.
- Immutable fetch/verification producers use a separate bounded I/O pool;
  they must not wait for worker slots occupied by their own singleflight waiters.
  Renewal/control work has reserved capacity independent of data work.
- Concurrent immutable metadata/manifest/index loads use `sync.Flight` with
  independent waiter cancellation and protected producer I/O lifetimes.
- Shared immutable cache maps use `sync.WProtect` and immutable values; separate
  bounded reservations cover fills, active handles, and instance-wide bytes.
- Recurring orphan cleanup and retention use retrying background tasks.
- One-shot request work uses the normal worker pool.

`context.Tasks(ctx).Run` is for work that must restart under backoff, not simply
work performed out of band. A Limited slot must not be occupied indefinitely by
a connection reader, feeder, or watchdog; submit such work through the underlying
`Default()` pool, retaining separate admission/lifetime limits. Cursor handles
do not hold a Limited execution slot while idle between fetches.

Choose the smallest parallel shape that fits. Fixed independent steps use a
pool `Group`; bulk transfers with no results fit `fanout.Limited`, while
independent collection reads needing results fit `foreach`. The latter patterns
live in the separate `github.com/gostdlib/concurrency` module and must be pinned
when adopted, under the same instance-wide concurrency budgets. Do not turn the
transaction protocol into a generic retrying feeder or channel pipeline.
Cheap transforms remain ordinary loops.

Read-mostly snapshot publication uses `WProtect`; write-contended registries
may use `ShardedMap`, and single shared values use `AtomicValue`/`MutexValue`
where appropriate. Result-bearing streams use `promises.Response[T]` from
`base/values/generics/promises`; request/response handoffs use `Promise`, and
a shared eventual value uses `base/values/generics/result.Value` rather than
bespoke one-shot result channels. These primitives do not replace durable
transaction results or their lookup protocol.

Any latest-view hint is an optimization only. Admissions and commits perform
fresh control operations and never trust a cached ETag or policy decision.
Mutable control reads are not shared through cross-admission singleflight.

### Channel ownership and cancellation

This contract requires a pinned `base/values/chans` API with result-aware
`Get` semantics. The current conformance module's base dependency instead
exposes `Get(ctx, ch) (T, bool)`; it cannot distinguish the cases below.
Select and verify a compatible service dependency before implementing these
paths. Do not assume the local skill's API is already supplied by a module's
pin or reinterpret the old boolean as a result discriminator.

The blueprint pins the root module to
`base v0.0.0-20261013035405-b9bd7fb99d6a`, which itself requires Go 1.26.9;
that release's source provides the required `Result`/`ResultOKCanceled` API.
The root module requires Go 1.27.5 for the standard library `uuid` package that
types Blob lease IDs and the corrected `database/sql` row-close lock. The separate conformance
module keeps its original pin. This resolves the API-selection mismatch, not the
still-unimplemented service cancellation/ownership protocols.

Use `base/values/chans` for ordinary cancelable receive/send, polling, and
bounded collection, while keeping genuine multi-case protocol `select` logic.
For cursor pages, upload completions, and cancellation/shutdown paths:

- A `Get` result with `OK()` owns a received value even on `ResultOKCanceled`.
  Account for it before stopping: process only while authorization/lifetime
  rules permit, otherwise release/dispose of its resources. It cannot become
  a successful expired-cursor reply or new work under an expired registration.
- Choose stop-on-cancel, drain-after-producer-stop, or a bounded shutdown drain
  explicitly. Do not drain indefinitely while a producer can still send.
  Timer/ticker signals start work only for `ResultOK`, not `ResultOKCanceled`.
- Check `TryGet`'s closed result and recover/release `Fill`'s undelivered value.
  `Collect` requires validated positive item limits, a bounded lifetime, and the
  separate byte budget; distinguish a hit limit from cancellation.
- Use `Iter` only when early termination with queued values and a final
  `ctx.Err()` check match the contract. It is not proof of a completed drain.
- Specify the sole channel closer. Nil channels, competing closes, and
  abandoned consumers are not repaired by a helper. `Merge`/`Tee` require
  guaranteed input closure and draining consumers; they cannot provide cursor
  cancellation or broadcast isolation on their own.

## Error Taxonomy

The generated service `service/errors/` package defines categories and types before
implementation begins.

Proposed categories:

- Request
- Authentication
- Storage
- Catalog
- Table
- Query
- Conflict
- Resource
- Internal

Proposed error types include:

- InvalidArgument
- NotFound
- AlreadyExists
- Unauthorized
- PreconditionFailed
- ConcurrentCommit
- CorruptMetadata
- UnsupportedOperation
- ResourceExhausted
- DeadlineExceeded
- IndeterminateCommit
- TemporaryUnavailable
- WriteRedirect
- NoRaftQuorum
- StaleOwner
- UnsupportedWriteSet
- IdempotencyMismatch
- ResultExpired
- SnapshotExpired
- ObjectUnavailable
- CursorExpired
- CursorLost
- InvalidConstraint
- ConstraintViolation
- ConstraintDependency
- CascadeConflict
- IndexUnavailable
- UnsupportedSchema
- AmbiguousAcquisition
- Canceled
- Internal
- Unauthenticated

Every returned error is wrapped with the service `errors.E()`. Cross-package
errors use the central taxonomy. Permanent request, authentication,
corrupt-metadata, and unsupported-operation failures wrap
`errors.ErrPermanent`. Retry decisions use error category/type and never error
messages.

Generate the `Category`/`Type` enums and their string methods with unknown zero
values; import the service package as plain `errors`, including its re-exported
`Is`, `As`, `Join`, and permanent marker. Define canonical cross-package `Err*`
constructors there. A local equivalent must preserve the same category/type
identity; any custom `IsFunc` lives in the constructor, is pure, and retains
that canonical match.

`E()` preserves an already-wrapped error, so classify at the point of creation
rather than assuming another wrapper will retag it. Mark a real classified
error permanent, never return the permanent marker alone. Server handlers and
client methods map through `ToStatus` and `FromStatus` so bare gRPC, context,
or SDK errors do not reach callers. Tests also avoid message matching.
If a third-party error genuinely has no type/sentinel/code, isolate any necessary
text recognition in one documented adapter helper and convert it immediately;
Azure's typed status/lease errors do not need that exception.

### RPC status conversion

A failed RPC status carries exactly one `ErrorDetail`. Its `category`
(`ErrorCategory`, field 5) and `kind` (`ErrorKind`) use the `Category` and
`Type` numbers, where zero means unset; `permanent` mirrors `ErrPermanent`, and
`constraint_id` and `redirect` name a violated constraint and a write redirect.
The status message is only `iceflow: <Category>/<Type>`. Base `E()` does not
sanitize `Error()`, so the conversion never copies cause text: paths, tokens,
and SQL stay out of statuses and client error text. The full cause stays in the
server process, where `E()` records it on the active trace span.

The status code depends on the type alone, so generic gRPC clients and retry
policies act safely without reading the detail:

| gRPC code | Types |
|---|---|
| `InvalidArgument` | InvalidArgument, InvalidConstraint |
| `NotFound` | NotFound |
| `AlreadyExists` | AlreadyExists |
| `PermissionDenied` | Unauthorized |
| `Unauthenticated` | Unauthenticated |
| `FailedPrecondition` | PreconditionFailed, IdempotencyMismatch, ConstraintViolation, ConstraintDependency, CascadeConflict, WriteRedirect, StaleOwner, UnsupportedWriteSet, ResultExpired, SnapshotExpired, CursorExpired, CursorLost |
| `Aborted` | ConcurrentCommit |
| `Unknown` | IndeterminateCommit, AmbiguousAcquisition |
| `DataLoss` | CorruptMetadata, ObjectUnavailable |
| `Unimplemented` | UnsupportedOperation, UnsupportedSchema |
| `ResourceExhausted` | ResourceExhausted |
| `Unavailable` | TemporaryUnavailable, NoRaftQuorum, IndexUnavailable |
| `DeadlineExceeded` | DeadlineExceeded |
| `Canceled` | Canceled |
| `Internal` | Internal |

An outcome that may have taken effect is never `Aborted`, which tells generic
clients that nothing happened. A generic retry of `Unknown` resends the same
request and idempotency key; resolution otherwise follows the outcome lookup
protocol and never repeats the work under another key. Redirects and stale
ownership use `FailedPrecondition` because they need explicit caller routing,
which generic retry policies never attempt. Expired results, snapshots, and
cursors existed, so they are not `NotFound`.

`ToStatus` and `Details` classify an error tree in pre-order: an outer error
before the errors it wraps, and joined errors in order. The first `Error` with a
transport category and type, error restored by `FromStatus`, gRPC status, or
context error wins; any other leaf error is `Internal`/`Internal`. An
`IndeterminateCommit` or `AmbiguousAcquisition` anywhere in the tree wins
instead, so a cleanup, cancellation, or conflict error cannot hide an outcome
that may have taken effect. The result is permanent only when the chosen error
wraps `ErrPermanent` or a permanent received status with the same
classification, or an error wrapping it also wraps `ErrPermanent` directly; the
permanence of a joined cleanup error or a differently classified status does
not transfer, even if the status was restored with `FromStatus` before it was wrapped.
The constraint ID and redirect come only from a received or
constructed detail with the same classification inside the chosen error.
`ClassifiedDetails` also reports whether the selected classification was
explicit or the fallback for an unclassified error. A truncated metadata
body is a storage availability failure, not an internal error merely because
its reader also returned a classified cleanup failure. An explicit internal
reader error remains internal.

`FromStatus` always returns an `Error` and never wraps the received error. A
single valid detail restores its category, type, permanence, constraint ID, and
redirect. An undecodable, duplicate, unset, unknown, or code-inconsistent
Iceflow detail, or one on an OK status, is a permanent `Internal`/`Internal`
protocol failure rather than a guess. Unknown protobuf fields on the Iceflow detail or any nested redirect,
table or owner message invalidate that detail; unrelated gRPC detail types are ignored. A status
without an Iceflow detail is classified by its code alone, so a bare `Aborted`,
`NotFound`, or `FailedPrecondition` never fabricates a conflict, a missing
table, or a redirect:

| gRPC code | Category/Type | Permanent |
|---|---|---|
| `Canceled` | Request/Canceled | no |
| `DeadlineExceeded` | Request/DeadlineExceeded | no |
| `InvalidArgument` | Request/InvalidArgument | yes |
| `Unimplemented` | Request/UnsupportedOperation | yes |
| `Unauthenticated` | Authentication/Unauthenticated | yes |
| `PermissionDenied` | Authentication/Unauthorized | yes |
| `ResourceExhausted` | Resource/ResourceExhausted | no |
| `Unavailable` | Resource/TemporaryUnavailable | no |
| Any other code | Internal/Internal | no |

`errors.Is` matches `ErrPermanent`, `context.Canceled`, and
`context.DeadlineExceeded` on a restored error when its classification implies
them. `errors.Details` returns an independent copy of the detail for redirect
routing and constraint branches.

`ErrConstraintViolation(ctx, constraintID, cause)` and
`ErrWriteRedirect(ctx, redirect, cause)` attach that metadata to a local error.
Both are permanent `Table` errors, so a caller branches on the constraint or
re-sends the write to the redirect's owner endpoint rather than retrying it
blindly. Each keeps its own copy of the metadata and wraps `cause`. A constraint
ID must be non-empty. A redirect needs a table namespace and name and an owner
node ID, process incarnation, non-zero replica ID, endpoint, and generation,
because a node ID or endpoint alone does not identify the owning process. Every
string must be valid UTF-8. Metadata that fails these checks yields a permanent
`Internal`/`Internal` error that still wraps `cause`, so an indeterminate cause
keeps its precedence. Neither constructor checks formats such as UUIDs or
endpoint URLs. The owner epoch is kept exactly, including zero; the cluster and
catalog ownership checks, not the constructor, decide whether it is current.

## Security

### Azure credentials

Production prefers workload identity or managed identity. Exactly one credential
strategy is configured: managed identity without fallback, or explicit opt-in to
the standard Azure SDK default chain. There is no implicit chain selection.
An explicit managed-identity client ID is valid only with the managed-identity
strategy; the default chain uses its own credential inputs.
Managed identity uses the system-assigned identity unless a user-assigned client
ID is configured. `service/blob` builds the selected credential at startup
without requesting a token; tokens are requested per storage request.
A token failure never sends its request. Cancellation and deadlines keep their
class. An identity endpoint's timeout, throttling, or transient server answer
(408, 429, 500, 502, 503, 504), an SDK authentication failure with no answer,
which cannot be distinguished from an unreachable endpoint, and an injected
source's nonpermanent `TemporaryUnavailable` error are nonpermanent
`TemporaryUnavailable`; other refusals, malformed or expired tokens, and other
failures are permanent `Unauthenticated`. The SDK's `NonRetriable` marker only
forbids resending that token request, not later logical operations.
Credentials are never serialized into catalog or transaction objects.

### Authorization

The Azure identity receives only the required container permissions. A separate
maintenance identity with delete permission is preferred when deployment
permits it; both identities still use Azure Blob as the only durable system.
Namespace CREATE and table RESTORE grants authorize service operations only;
REFERENCES is likewise service-scoped. These grants never issue Azure
credentials or change storage-account permissions.

### SQL

Version 1 accepts only typed query and mutation plans. The compiler resolves and
authorizes all table and column references, allowlists operators and functions,
quotes every identifier segment, and binds every value. Unknown enum values,
empty `IN` lists, unbound references, and unsupported plan nodes fail before
execution.

The DuckDB adapter accepts only `safe.Query` and rejects any query whose
`IsSafe` result is false. Production code cannot use `safe.NewUnsafe`.
Filesystem paths, Iceberg metadata locations, credentials, and extension names
are server-controlled and are never copied from caller expression text.

DuckDB runs with extension auto-installation disabled after startup
initialization. The deployment restricts filesystem and network access, and the
service enforces plan depth, node, table, runtime, and output limits.

## Maintenance

### Retention and orphan eligibility

Data-retention roots include:

- The current snapshot.
- All snapshots inside the time-travel window.
- All valid reader/writer registrations, including registered restore sources.
- Every potentially publishing attempt's input/output namespace until fencing
  and terminal outcome evidence permit its release.

Catalog snapshots and their hash-linked ancestry, identities, proposal
descriptors, validation receipts, compact outcomes, and sealed sweep tombstones
are permanent in v1.
Historical table-data retention is separate: an expired catalog entry remains
evidence but no longer
roots its entire Iceberg/data closure. Result payloads have their own retention
and protected lookup lifetime; expired payloads return `ResultExpired`.
Index manifests/runs belong to their table's retained data closure, not the
permanent lightweight evidence set. A hot-cache entry is never a retention root.

Object inventories assist orphan discovery, but neither age, absence of a
transaction from history, nor a final pointer check authorizes deletion.
The grace period only filters candidates outside protected closures. The
following mark/seal/sweep protocol is the sole destructive cleanup path.

When a full transaction-ID listing is too large, a caller that knows the
attempt number can use `Manager.CollectAttempt` for one table or
`Manager.CollectAttemptResult` for its result. The latter lists by the full
canonical payload name; suffix lookalikes count against the bound and are
never nominated. Neither operation guesses attempt numbers or bypasses the fence.

`Store.DiscoverOutputs` lists one known table-attempt directory, including
managed data, metadata and index files. Its caller bounds the number of
listed names, including unrecognized names, to at most one sweep's capacity.
It returns no partial list on failure. Listing does not look up a transaction,
acquire a worker lease, or decide which objects are garbage. Callers must
submit nominations to `FenceDeletion` for an independent decision.
`Store.DiscoverTableOutputs` uses the same bound across a table's entire
attempts directory, so callers need not know which attempts left files.
Neither operation scans other tables, result payloads or control objects.
`Store.DiscoverManagedOutputs` instead lists the fixed `tables/` prefix
without a catalog table inventory, so an absent table's managed files
can also be nominated. The same bound counts every listed name across
all tables; an overfull prefix returns no partial list or continuation.
`Store.DiscoverNamespaceOutputs` narrows that listing to `tables/<namespace>/`
when the caller knows a namespace but not its tables. `Manager.CollectNamespace`
submits a complete listing to the same deletion fence. It neither enumerates
namespaces nor bypasses the fence when the listing includes an absent table.
It does not scan transaction results or start a maintenance worker.
When only the start of a namespace name is known, `Store.DiscoverNamespacePrefix`
lists `tables/<literal-namespace-prefix>` with no trailing slash.
`Manager.CollectNamespacePrefix` submits the bounded nominations to the same
fence. The prefix `stage` includes both `stage` and `stage-west`; use exact
namespace collection to exclude the latter. Neither operation selects a prefix automatically.
For a crowded namespace `Store.DiscoverTablePrefix` lists
`tables/<namespace>/<literal-table-prefix>` without a trailing slash.
`Manager.CollectTablePrefix` can therefore nominate several similarly named
tables without knowing their full names. Ignored names still consume the listing
bound; overflow never submits a partial inventory to the fence.
`Store.DiscoverResultPayloads` separately lists `transactions/` under the
same bound. Only canonical attempt `result.pb` names qualify; identity,
status and intent records consume capacity but are never nominated. The
listing neither consults status nor decides expiry. Both live and expired
payloads can appear; only the fence checks terminal evidence, retention
and lifetime roots.

`Store.DiscoverResultPartition` narrows that listing by 1 through 64 lowercase
hex digits of the transaction ID. Even a full ID is a literal Blob prefix:
longer malformed names consume capacity but cannot be nominated. A caller may
split a crowded partial prefix by its next digit. A crowded full ID still
fails; separate listings are not a snapshot or proof of inventory completeness.
`Store.DiscoverTablePartition` applies the same literal transaction-ID prefix
under one table's attempts, including a table absent from the current catalog.
`maintenance.Manager.CollectTablePartition` and `CollectResultPartition` each
submit one such bounded listing to the ordinary fence and complete only its
confirmed plan. An empty listing creates no fence. A refusal is returned,
not treated as idle. Neither method resumes prior seals or selects a sibling;
the existing `Sweep` recovery path can finish a seal left by interruption.

`StepTable` and `StepResults` each visit one prefix and return the next
prefix for a caller-driven traversal. Start at `0`. A direct visitor overflow
descends to child `0`, without fencing; a completed prefix moves to its next
hexadecimal sibling, carrying past trailing `f` digits. An empty successor
with no error ends the traversal. An overfull 64-digit ID, a compound list
failure or a failed fence or completion does not advance. Only the fence's
direct no-collectible refusal with no returned seal evidence counts as an idle completed prefix. A step
does not persist progress, discover table names or recover old seals;
separate listings do not establish completeness at any one instant.
For newly nominated work, maintenance checks that every object in the returned
seal occurred in this listing with the same location, digest and byte length.
An empty, repeated or unrelated result stops the pass before completion; even
a genuine seal for a different partition is not this pass's work. This check
does not replace the catalog's durable seal and conditional-delete checks.
`ResumeSealed` runs the recovery portion of `Sweep` on its own. It completes
only the catalog's observed sealed plans, never lists candidates or starts a
new fence, and stops on the first failure. Before completing any plan it
refuses an inventory with more than 64 plans or a repeated plan ID, even
if both entries have the same digest. A partition walker can therefore
recover after interruption without depending on either whole-namespace listing.
`RunResultPartitions` uses the same exclusive periodic runner as `RunPeriodic`.
Each pass first resumes existing seals, then visits one result prefix. It
starts at `0`, repeats after the last prefix, and stops on a failure; a new
invocation starts from `0` rather than guessing where the previous pass
stopped. It does not nominate table files or run automatically at startup.

`RunCatalogPartitions` shares that runner slot. Once per cycle it reads
`Current` and copies only table names, refusing an oversized name set rather
than truncating it. It walks results first, then each captured table in
namespace/name order, one prefix per pass. Every pass resumes sealed work
first. The next cycle takes a new inventory, even if the previous one had no
tables. These names select directories, not objects eligible for deletion:
the ordinary fence still checks current protections. This is not a Blob
directory inventory; files of tables already absent from the catalog can
remain undiscovered. Service startup does not launch this loop.

`RunHistoryPartitions` can also schedule recently dropped tables. Its
name inventory starts at one verified head and follows exact parent
records, taking at most 64 snapshots including the head and stopping
at genesis. It refuses an overflow of the distinct-name bound or a
failed parent read, without returning partial hints. `RunCatalogPartitions`
uses the one-snapshot window. Before retaining names or listing the first
result prefix, the walker checks the returned count and requires the names
to increase strictly by namespace and table. It rejects duplicates and
disorder rather than repairing the inventory. Neither discovers directories of tables
outside the window or files of a table that never reached the catalog.

`maintenance.Manager.Sweep` runs one caller-driven pass. It completes prior
seals in registry order before discovery, then lists both prefixes (at most
4096 names each). Both must finish, and their combined nominations must fit
one 4096-object fence. It returns without fencing an empty inventory;
otherwise it propagates a refusal, including a nonempty inventory with no
proven collectible object. It completes only the confirmed seal. An error
does not undo earlier completions or authorize a retry of an ambiguous send.
`Run` invokes exactly one such pass. It does not schedule another pass,
choose tables or run compaction or expiration automatically. The constructed
manager and its copies share a gate for Run, Sweep, Compact and Expire.
`Close` permanently closes admission, cancels and joins admitted calls and
leaves the caller's dependencies open. An expired close context ends only
that wait; another caller can wait again. Cancellation is not proof of
abandonment or authorization to undo a confirmed seal.

`RunPeriodic` is an explicit, synchronous GC loop. It starts immediately,
then waits the configured interval **after** each completed pass. Manager
copies admit at most one such loop between them. An empty inventory or
the direct `catalog.NoCollectible` refusal from fencing alone is idle. If that refusal comes
with a plan ID, a nonzero digest or any candidates, the pass stops with `CorruptMetadata`;
an unrelated precondition, a compound failure or even an idle error from
another step stops the loop. Cancellation interrupts the wait and Close
joins the loop. No startup path starts it, including either read-only mode.

### Iceberg snapshot expiration

Expiring catalog data roots alone does not expire snapshots still listed by
the current Iceberg metadata. A scheduled per-table expiration job is a normal
owner-executed catalog transaction with its own identity, lane reservation,
registered base, and outcome resolution. It computes eligible non-current
snapshots from the configured age/minimum-count policy and Iceberg ref rules.
Never remove the current snapshot or a snapshot protected by a retained
branch/tag. The worker is an internal service operation, not a public capability
conferred by table WRITE or RESTORE.

Build fresh Iceberg metadata from the current version, removing only eligible
snapshot/ref entries and updating the snapshot log as the Iceberg specification
requires. Keep the table UUID, current data/schema, identifier registries, and
all allocation high-water marks; v1 does not prune schema/spec/sort registries.
For a selected v2 metadata file, schema reads, flat scans and closure discovery
check that `last-column-id` is in the user range and covers every retained
schema's field IDs, including nested children. Each retained schema ID must
fit a nonnegative signed int32. A snapshot may omit its schema ID, but an
explicit snapshot schema ID must resolve in the same file before manifest I/O;
each retained field ID must be positive even when its schema is no longer
current. Every source column named by a retained partition spec or sort order
must also fall within the allocated range, even if it is no longer in the
current schema. Equality of the column watermark with the maximum is
not required. This single-file consistency check cannot detect rollback to a
different internally consistent version or authorize future allocations.
These readers also compare the file's `last-partition-id` with the parsed
watermark and every retained spec's field IDs. This rejects a historical
field above the watermark and the pinned reader's synthesis of an omitted
v2 partition field ID. Neither check reserves or allocates an ID.
The schema and partition allocation grammar refuses duplicate or
case-variant structural properties rather than trusting the decoder's
case folding; free-form table properties are not schema declarations.
The same spelling check covers v2 root members and snapshot record members
so a later alias cannot replace a table UUID, current snapshot or manifest
list location. It does not validate every nested structure in the format.
Preserve current constraint definitions. Rebind index manifests to changed
metadata only under the key-schema/row-set invariance rules; otherwise rebuild
or publish explicit scan mode.
Publish that metadata through the common catalog CAS. A conflicted job must
recompute eligibility on a fresh attempt; an indeterminate one uses lookup.

Expiration is metadata-only. Disable iceberg-go deletion/cleanup callbacks,
automatic metadata deletion (`write.metadata.delete-after-commit.enabled` must
remain false), and destructive cleanup on failed library commits. The table I/O
adapter must reject/report an attempted delete rather than perform it or silently
ignore it. Only the sealed-sweep executor receives destructive access. A pinned
library version without a metadata-only expiration path fails the acceptance
gate; using a library's ordinary file-deleting expiration is not a fallback.

The offline `make test-iceberg-expiration` probe supplies the pinned
metadata builder with one preselected non-current snapshot ID and
`postCommit=false`, no FileIO and no catalog transaction. PyIceberg reopens
the new metadata, both snapshots through the unchanged parent version, and
the exact historical metadata path. The probe checks the trimmed log, current
rows, identifier registries and watermarks, and every original warehouse
file's path and SHA-256. A separate staged-planner probe uses fully loaded
synthetic history to check minimum count, age, a tag and a secondary branch
with its own minimum count. It rejects any FileIO request, inspects only the
staged table and never commits. The library uses its own process clock; this
is not an authoritative deployment clock, production eligibility, job
authorization, a commit or deletion safety.

`tableio.Manager.ReadExpirationCandidates` observes one exact catalog record
through a fresh reader registration. It returns IDs in main-parent order,
newest first; it never lists detached history or crosses an absent parent.
It preserves the current snapshot, a caller-supplied minimum count, snapshots
at or inside the age boundary, all tag heads, and the available ancestry of
every secondary branch. An explicit retain set must consist of distinct,
positive IDs present in that metadata. Expiration commands refuse more than
4096 retained IDs before copying or sorting, even when constructed directly
without a coordinator. Those IDs survive without retaining
their entire ancestry. Main ref settings and the table properties `history.expire.min-snapshots-to-keep`
and `history.expire.max-snapshot-age-ms` can only extend retention. Explicit `gc.enabled` is accepted only as
the exact string `true`: it neither overrides retention nor grants physical deletion authority. Other explicit
table-wide retention properties are unsupported. Snapshot and ref
inventories are independently bounded. The observation uses caller-supplied
time, grants no maintenance authority and neither builds nor publishes new
metadata. A later maintenance transaction cannot trust previously returned IDs.

`PreviewExpiration` independently opens that same protected read path and
selects again; it takes no IDs from an earlier observation. It returns no
child on a no-op. Otherwise it returns local v2 metadata bytes, retaining
the original records of surviving snapshots and the native builder's log
suffixes, linking the exact parent and using the supplied time. It refuses
statistics and enabled automatic metadata deletion when building a child.
Neither method establishes the base is still current, stages an object,
authorizes maintenance or calls FileIO cleanup.
`RecheckExpiration` verifies a nonempty candidate byte-for-byte under fresh
READ, then observes the current catalog before releasing the cursor. Even
the same table head in a different catalog record fails this check. It
does not freeze the head, supply a trusted policy clock or authorize a write.
The registered `Expire` writer takes the explicit retain set only from the
frozen command. It produces no output when every candidate is retained.
Otherwise it names just one metadata file in its own attempt and replays
the original time, policy and retained IDs before confirming the payload
and preparing a receipt-bound head change. No manifest or data file is
rewritten, nominated for deletion or removed.

Removing a snapshot from new metadata does not rewrite older immutable metadata
or release registrations. Retained catalog roots, live cursors, registered
restore sources, and unresolved attempts continue to protect their old closures.
Files become GC candidates only after *all* such roots release them and the
normal grace/sealing rules pass.

For a data-retention root, traverse the table metadata's listed snapshots,
their manifests/data, and other objects required to read them. Iceberg
`metadata-log` and snapshot-parent history edges are audit links, not recursive
data-retention roots: following them must not keep every historical data file
alive forever. A historical metadata version gets full data protection only
through an explicit retained catalog/export root or registration. Never ignore
a still-listed snapshot's files merely because its timestamp is old; expire
its metadata reference first. Permanent Iceflow catalog ancestry remains
separate from both forms of Iceberg retention.

### Worker coordination and compaction

An Azure lease on `maintenance/gc-lease` elects one destructive worker. It is
not the lifetime correctness fence: the worker must also participate in the
shared lifetime gate and ordered pointer-lease protocol.

Compaction is a normal Iceflow write transaction:

1. Reserve the publication lane and register a catalog snapshot.
2. Rewrite small files through DuckDB.
3. Build replacement Iceberg metadata.
4. Publish through the common lease/ETag and four-outcome protocol.

A proven conflict causes full abort/retry later; an indeterminate result
requires lookup, not another compaction attempt.

`tableio.Manager.CaptureCompaction` implements only the input observation.
Under a fresh protected READ it captures a bounded exact flat selection
with an empty or supported single-identity default spec, unsorted default order
zero and no statistics files. Retired specs and sort orders survive unchanged.
Every live file, even one containing no rows, must name the default spec ID
and the same tuple. NULL and zero are different partitions. The output claims
no sorted order. A whole-table merge is considered only when at least two live data
files exist and each confirmed file meets the inclusive byte ceiling.
Neither the rows nor the returned bytes establish a live writer.
`maintenance.PreviewCompaction` uses this capture to project every field
by ID through bounded DuckDB compute, compare the complete typed row bag,
and stage one sealed local Parquet file if eligible and nonempty. The caller
owns file cleanup. This produces no manifest, catalog change or deletion.
`tableio.BuildCompactionMetadata` can separately declare a `replace` snapshot
on the selected parent. A declaration does not establish that the manifest
exists or that any replacement preserved the rows or their delete semantics.
`BuildFlatCompaction` takes the exact parent graph and a borrowed staged file,
builds the manifest, list and metadata, then calls `ReadFlatCompaction` before
returning the child bytes. Each old live file gets its original v2 descriptor
in a tombstone; the one addition carries the starting snapshot's data sequence
and the new file sequence. Staged column metrics and row-group offsets are
bound to the staged file's seal. The addition uses the replacement writer's
column metrics policy; the verifier checks its counts, sizes, inclusive
bounds and offsets against the new Parquet file without pruning. It
decodes both graphs and compares complete typed row bags. No writer has been
admitted, no catalog pointer updated and no old file deleted.
`RecheckCompaction` admits a fresh reader, recaptures every input, checks
the size cutoff and proposed graph, then requires the exact catalog record
and table head still to be current before releasing that cursor. This
observation grants no maintenance permission and cannot fence publication.
`integrity.PlanMaintenance` binds a frozen Compact or Expire command to its
target UUID and one observed catalog base. Its current profile refuses
indexes, constraints and incident foreign keys. `AdmitWriter` registers the
target as the sole reader and writer on precisely that base through ordinary
catalog admission. The admitted compaction writer rechecks each proposed
output name against its own attempt before replaying the graph under fresh
READ. `BindCompaction` preserves private copies of those files and ignores
all proposed catalog changes except the metadata head. The writer has a
single local pass for declaring payloads. `Validate` repeats protected
replay, derives the candidate from the registered base, checks the durable
command and plan, and reads the declared payloads before encoding a
data-mode receipt. `PrepareStored` authenticates the principal, compares
stored controls with its private originals, renews the writer and prepares
that candidate. None of these operations maintains continuous protection,
elects an owner or schedules a worker.

### Lifetime protection and deletion-fenced GC

All readers, publishers, restores, retention jobs, result lookups, and GC
workers participate in the shared gate, pointer fence, and durable deletion
tombstones. Bypass readers have no lifetime guarantee: provide a registered
read/export lifetime or a separately retained no-GC export.

**Lease and clock rules.** Azure Blob leases are finite (15–60 seconds); never
use infinite leases. Reader-only gates and lane/worker leases may renew within
their hard budgets. Gate-plus-pointer sections always use the nonrenewed
15-second gate followed by the 60-second pointer lease specified in
Paired-lease expiry ordering, not this general renewal rule.
The lifetime gate is a lease on
`control/lifetimes.pb`; mutations of that record carry both its ETag and
lease ID. Any code needing multiple locks takes publication lane (if needed),
lifetime gate, then current-pointer lease; it never waits for the publication
lane while holding the gate. Lifetimes have a configured hard maximum and
bounded renewable expiry. Use Azure server time with a tested conservative
clock/round-trip uncertainty bound: GC expires a registration only after the
latest possible expiry, while clients stop I/O and delivery before the earliest
possible expiry. If the bound cannot be established, fail closed. Local timers
alone are not server deletion fences.

**Admission.** Under the lifetime gate, read and validate the current or
requested historical snapshot; check its full required object closure against
durable sweep tombstones and retention eligibility. Persist the root
registration with owner incarnation, kind, and bounded expiry before releasing
the gate or starting DuckDB/Blob table reads. A cached snapshot is not admitted.
Historical ACLs do not authorize present access: use current ACLs. For a
transaction, register its base/read roots and unique attempt namespace before
the first upload; inventory each intended immutable object before upload.
Protect the complete registered prefix set too, including partial uploads and
objects not yet in the final `objects.pb`. Use the transaction-and-attempt
paths and exact prefix-boundary rules in Blob Layout, never `attempt_id` alone.
Objects may be shared only through already-protected roots; no reuse of
unregistered orphan names is allowed.

Renewal acquires the gate and succeeds only for an unexpired registration, the
same incarnation, no conflicting tombstone, and its original hard deadline.
Expired IDs cannot be revived. Lease/registration loss cancels work; readers
must stop remote I/O, discard buffered output, and check validity before every
delivery. Re-admission uses a new ID and revalidates the entire closure before
I/O resumes. A process that cannot stop its engine is isolated/terminated; an
expired engine cannot continue as a successful protected read. Release occurs
only after engine/I/O shutdown. A publishing attempt's protection is released
only after terminal resolution, not merely RPC disconnect.

**Mark, seal, sweep.**

1. Acquire the GC worker lease, lifetime gate, then current-pointer lease.
   Use the paired-lease expiry order and its nonrenewed gate budget.
   The pointer lease fences every old in-flight conditional publication.
   Read current state after acquisition, resolve expired potentially publishing
   attempts, and retain any unresolved attempt conservatively. No successful
   publication may bypass this pointer lease.
2. Freeze a root set: current snapshot; retained time-travel/restore roots;
   all registrations live at the freeze (protect them for the whole pass even
   if they subsequently expire); nonterminal attempts' input/output namespaces;
   and transaction outcome evidence plus unexpired/registered result payloads.
   Traverse catalog-to-Iceberg metadata, each root's listed Iceberg snapshots,
   manifests, data files, and referenced auxiliary index manifests/runs using
   the defined closure rules.
   Metadata-log and snapshot-parent audit edges do not create new data roots.
   Preserve the complete immutable catalog parent/evidence chain in v1;
   old catalog entries alone cease to be data-retention roots after policy
   expiry. Distinguish lightweight ancestry retention from table-data retention.
3. List only managed immutable data/metadata/index objects and expired result-payload
   candidates older than the grace threshold, outside that closure and
   protected namespaces. Never collect
   control/identity/evidence records as orphans. Listing order is irrelevant;
   incomplete listing may leak objects, never justify deleting a root.
   On corrupt/missing roots or unknown formats, abort destructive work.
4. Upload an immutable bounded sweep plan of candidate name, ETag, digest,
   freeze sequence, and reason. While still holding both gates, CAS its
   reference into the lifetime registry. This *seals permanent no-reuse
   tombstones* before the first delete. New admissions and publications must
   reject any closure intersecting a sealed plan, including unfinished plans.
   The registry update must be confirmed (or reread after fencing an ambiguous
   update) before any deletion; lease loss before sealing aborts the pass.
5. Delete only confirmed sealed candidates with their recorded `If-Match`
   ETags. Gates may be released after sealing is confirmed and outstanding
   registry writes are fenced; dispatch remains bounded by the worker lease.
   After a crash, successors inspect sealed plans under the same gates and
   finish them idempotently. Before listing a recoverable plan or deleting
   anything, check that its roots manifest contains the plan's exact frozen
   snapshot reference, that every root snapshot ID names its own location
   in this catalog, that the inventory fits the same 1,024-snapshot bound as
   the original freeze, and that no candidate is an explicit root object or
   lies under a recorded protected output prefix. Both freezing and recovery
   refuse protected prefixes outside the configured scope or without room
   for an addressable child Blob. These are consistency
   checks on the sealed records, not another traversal of historical data.
   The observed registry must have advanced past the recorded freeze
   revision. Before writing a new plan, require enough revisions for its seal,
   all pending sweep completions, registration releases and reservation clearance.
   The Store applies this cleanup budget to every lifetime registry replacement.
   A transition that reduces outstanding cleanup can still use a remaining
   revision in an underfunded historical registry; reading that state is not
   itself corruption. A worker that observes an already exhausted
   registry refuses an unfinished plan before dispatching a delete; an
   already completed plan needs no increment. This is a rule for catalog
   writers, not protection against out-of-band storage modification.
   Only a direct missing-object rejection counts as
   already deleted. A direct `412 ConditionNotMet` rejects the only version
   condition sent and stops the sweep as corruption. A missing container, a
   lease conflict, or a compound refusal proves neither deletion nor a version
   mismatch: leave the plan sealed, preserving any earlier successful deletes.
   Resuming from the first candidate therefore relies on receiving the
   missing-object answer for an already deleted name despite its `If-Match`.
   The strict fixture exercises that behavior; it has not been verified here
   against a live Azure container.
   An already dispatched delete may finish after lease expiry, but its
   permanent tombstone prevents any successor from readmitting/publishing that
   object. Do not erase tombstones in v1 or recreate names. Record completion.

GC may release gates between sealed bounded batches. Admission always checks
all sealed plans; deletion after a gate release is safe only for their named
objects. New uploads after a pass belong either to a still-protected attempt
or a fenced orphan and are considered in a later pass. Long mark phases can
block renewal/admission: cap catalog/workload sizes and pass duration, fail
without deletion on overruns, and provision renewal margin. Availability may
degrade, but never shorten a root lifetime to make GC progress.

**Invariants.** A valid reader's full transitive root closure cannot be sealed
for deletion. A transaction that can still publish has protected inputs and
outputs. No tombstoned object can become a new root. All negative publication
decisions follow a server-side lease fence and complete evidence check.
Every delete is justified by a durable sealed plan, not age alone. Process
restart loses only execution state: registrations expire, ambiguous attempts
are fenced/resolved, and sealed sweeps resume from Blob. These properties do
not depend on Dragonboat availability or any non-Blob durable store.

#### Expiry, sealing, and physical reader limits

An active protected reader means one whose registration is still valid, not
any process retaining a pointer in memory. For every instant in that lifetime,
no file in its pinned closure is eligible for sealing or deletion. Admission
linearizes at the confirmed registry CAS; deletion eligibility linearizes at
the sealed-plan CAS under both leases. These orderings are mutually exclusive
for intersecting roots. The GC worker revalidates the paired gate/pointer
acquisition and registry revision before sealing; uncertain lease validity
stops the pass.

A read that outlives its bounded registration must fail/cancel, including an
in-flight Azure read that finishes after expiry. A paused process resuming
after expiry cannot promise its old files still exist and must not report the
old query as successful. Unbounded pause tolerance with indefinite file pins
is incompatible with bounded registrations and reclaiming storage; deployments
requiring it must retain/export those objects independently of request expiry.
Likewise, an expired writer's namespace stays protected until its old pointer
capability is fenced and resolved, even when doing so takes unbounded time.
Late orphan uploads may leak space, but can never enter a published closure.

#### Read roots and borrows

`service/catalog`'s `Store.Protect` admits a cursor through exactly
`Store.Pin`'s cursor path: its authentication, current or exact historical
snapshot selection, source tables, closure resolution and `closureNames`
checks, sweep-tombstone check and lifetime gate. It returns a `ReadRoot` that
solely owns the resulting durable cursor registration, which is persisted and
renewed in the lifetime registry like any cursor's. A durable read and a writer
are permanent `UnsupportedOperation` errors before any I/O: a durable read's
attempt ends only through `Store.CompleteRead`, which needs the `Pinned` view a
root never exposes and itself ends the registration, so a root could neither
complete it nor wait for its borrows first. Transactional durable-read and
writer read roots are therefore unsupported, and no raw `Pinned` escape exists.
`ProtectArgs` requires positive `Objects` and `Borrows` bounds. The admission
whose registration succeeds also captures its exact closure membership, every
object of every protected root's resolved closure keyed by location and
digest, never a caller-declared list. A closure of more than `Objects`
distinct objects is a permanent `ResourceExhausted` error, and one object
listed with two lengths or two roles a permanent `CorruptMetadata` error, both before any
registration is written. Nothing fallible follows the durable registration, so
a failed `Protect` leaves none behind. `Pin` and the private exact pin capture
nothing and are otherwise unchanged. The root keeps private copies of the
principal and sources, never the credential. The lifetime context shared by its
leases does not inherit request values, including incoming RPC metadata. A
delivered cache handle likewise retains no context from its acquiring call:
later local reads check the held lease, not the original RPC metadata. The
root is an opaque capability, not a reusable authorization, and a copied
`model.Registration` grants nothing.

Native edges that contain only locations use `ReadRoot.BorrowLocation`.
It authenticates and checks grants **before** resolving the exact location
in its expected captured role. A missing, ambiguous or differently typed
edge returns no reference and does not renew. A grant otherwise uses the
same fixed-expiry borrow and join as `Borrow`. `Cache.GetLocation` rejects
an unknown or excessive captured length before starting a fill and then
uses the ordinary complete location-and-digest key, including on hits.

Each `ReadRoot.Borrow` of a captured key counts one of at most `Borrows`
references; a full root is a retryable `ResourceExhausted` error. It then
authenticates a fresh credential as the root's principal, reads the
authenticated current catalog, checks the current READ grants on the root's
sources and durably renews the registration with `Store.Renew`. The borrow
protects its object only until the fixed instant, on the Store's
process-local clock, that its own renewal returned, and only while neither it
nor its root is closed. A later borrow never extends it, an expired
registration is a permanent `CursorExpired` error and is never revived, and no
background renewer runs. The root is checked again after the fallible steps,
and every refusal returns the counted reference. A borrow's `Context` ends at
its root's `Close`, at its own `Close` or at the wall-clock deadline converted
once from its stop, so it is no proof of protection: `Live` and `Check` read
the Store's clock at each decision, and a lapsed borrow fails with a retryable
`TemporaryUnavailable` error after which a new borrow may succeed.

`ReadRoot.Close(ctx)` refuses later borrows, cancels every borrow's context,
waits until every reference has been closed and only then releases the cursor
registration with `Store.Release`. A wait that its context ends or a failed
release leaves the root closing and its registration held for a later `Close`;
concurrent Closes share one release and its error, so a registration is never
released twice, and no lock spans the wait or the release. The root's holder
must close every borrow and must not release the registration any other way.
`make test-cache-runtime` runs the `TestProtect` and `TestReadRoot...` tests,
including the refusals of a durable read and a writer before any access call or
Blob request, with an actual `Store` over the catalog package's fake Blob,
policy and control fixtures and its injected clock; they make no live Azure or
production provider claim.

### Forward-only restore

V1 restore recovers both historical data and the historical table schema.
It never points `catalog/current.pb` or a table's metadata location backward.
Require current table RESTORE plus WRITE, or cluster-administrator authority,
at admission and commit, with normal common-owner checks. Returned rows
additionally require READ. Register both the current base and retained source
closures before reading or reusing any historical objects. Validate source
digests and the same stable table UUID; expired/missing/tombstoned data or name
reuse fails the entire restore. Dropped-table resurrection and dropping
current-only tables are not restore operations.

For each selected table:

1. Start from the current private-overlay metadata, preserving earlier
   allocations in the transaction, not from a copy of the old metadata JSON.
2. Select the historical metadata's current schema and current data snapshot
   (or its empty table state). Require a proven lossless engine read/write
   mapping for the restored schema. Restore field IDs, names, types, defaults, and
   requiredness, while retaining current integrity constraints. Retain current
   schema/spec/sort registries and import required historical entries unchanged
   under their original IDs; a conflicting definition for an existing registry
   ID is corruption, not a renumbering opportunity.
   Derive advisory `identifier-field-ids` from compatible current keys rather
   than restoring obsolete key semantics. Reuse the historical schema ID only
   if its complete definition is unchanged. If the derived identifier mapping
   differs, allocate a fresh schema ID above the retained high-water mark,
   keeping the restored field IDs and historical schema entry unchanged.
3. Build a new full-table replacement snapshot containing the historical live
   data files, with a fresh snapshot ID and a new sequence number above the
   current `last-sequence-number` where the format defines it. Parent it to the
   current head; create fresh manifests/manifest lists as required by Iceberg.
   Existing protected Parquet files may be reused without rewriting their rows.
   Never republish an old table metadata file or decrease a sequence counter.
4. Set the selected or newly allocated historical-field schema as current in
   new metadata. Preserve
   `last-column-id`, `last-partition-id`, all registry ID high-water marks, and
   format-specific allocators such as `next-row-id`; advance them only when
   allocation requires it. Later schema/snapshot changes cannot reuse IDs from
   the pre-restore future. Keep the table UUID, location, format version,
   operational properties, default write partition/sort settings, and unrelated
   refs. If those retained settings are incompatible with the historical schema,
   reject the restore rather than silently changing them. Metadata timestamps
   and logs describe this new change, not the historical commit time.
5. Publish the new metadata locations in one forward catalog snapshot whose
   parent is current and sequence is current plus one. Preserve current data
   ACLs, restore/reference grants, namespace grants, constraint definitions,
   generation, owners, and epochs. Validate local and cross-table integrity as
   described under Integrity constraints, with no implicit restore cascades.

This is an explicit data-and-schema replacement, not permission for arbitrary
type narrowing over the current data. It obeys Prepare's metadata-descent rule;
there is no historical-metadata exception. A source snapshot absent from current
Iceberg metadata may still be restored if its separate historical root is
eligible and intact. Record source catalog/metadata digests, source schema and
data-snapshot IDs, selected table UUIDs, new snapshot IDs, request/proposal
digests, and transaction identity in the catalog audit record and outcome
evidence. Normal CAS conflict, idempotency, and ambiguity rules apply.

`tableio.CheckRestoreRegistries` checks only two caller-selected v2 metadata
files against trusted table references. It accepts a current registry with
additional entries, but refuses different digests at one immutable metadata
location, a smaller sequence, column or partition allocation watermark, a missing
historical definition (no import is implemented), or a conflicting decoded
definition at the same schema, spec or sort ID. When retained snapshots
overlap, the decoded snapshot at each shared ID must agree, including its
manifest list, parent, creation time and sequence. A positive sequence cannot
change IDs. Historical snapshots need not still be present. Its current default spec and
order must use known single-input transforms over top-level primitive fields
present with identical IDs and types in both selected schemas; renames need
not break a binding. Inactive layouts need not bind to the historical schema.
This does not prove a writer implements the layout, authenticate the selections
or prove ancestry, a lossless row mapping or restore eligibility.

`integrity.PlanRestore` is metadata-only. It accepts a frozen request with
exactly one restore per declared writer and no other work. After authenticating
the request principal it binds each source UUID to its current table name,
discovers current local and incident FK rules and binds their participants'
definition digests and the graph digest to the observed base record. Only
explicit targets enter the write set. Distinct non-base source snapshot IDs
are proposed restore roots, not evidence that they exist. A plan neither
checks RESTORE grants nor protects or reads historical rows.

`RestorePlan.PinWriter` takes a reservation and a fresh credential, not a
replacement request, base or set of source roots. The catalog registers the
writer only at the planned base, checking current grants before looking up
historical sources. The caller must release the registration and reservation.
Registration alone does not capture rows, establish ownership or permit commit.

`RestorePlan.AdmitWriter` retains that registration with its plan. With the
caller maintaining the registration and reservation, `RestoreWriter.CheckRows`
selects each explicit target from its requested source and each unchanged FK
peer from the planning base. Each flat-table cursor must admit the exact
registered catalog record and table head, and requires fresh READ permission
in addition to admission's RESTORE and WRITE. The checker accepts no supplied
row images and returns none. It checks final rule satisfaction, not schema
registry compatibility or publication eligibility. Its total row bound is
checked after each individually bounded table read; it is not a memory quota.

`tableio.BuildRestoreMetadata` can select an already-retained historical
schema for a new forward overwrite snapshot on the current parent in a
flat table with unsorted output. Either selection may declare valid table-level snapshot count and age settings
and an exact `true` or `false` for `gc.enabled`, a positive signed-32-bit metadata-log limit and explicitly disabled
automatic metadata deletion. Either may also declare a default column metrics mode (`none`, `counts`, `full`
or `truncate(n)` for a positive width). New files use the current head's default on the restored schema.
Column metrics overrides are also accepted when the exact name denotes the same stable field ID in both
schemas. Only the current override is applied; an old name that has moved to another field is refused.
Only the current head's settings survive. Restoring a historical
schema cannot re-enable disabled GC. Other table properties remain unsupported. It does not import historical
registries, rewind allocation watermarks, or open a manifest. This is format
construction on caller-selected inputs, not an evolved-schema data restore.
`BuildEvolvedRestore` uses that metadata only for an unpartitioned current
layout and a distinct retained source schema. It tombstones current files,
stages the historical rows under the original field IDs and writes a new
manifest, list and metadata. `ReadEvolvedRestore` independently reopens
both selections and the local child, checking a complete direct overwrite
and the source schema and row multiset. The ordinary same-schema overwrite
checker still refuses that child. The registered writer selects this
builder only when protected captures have different schemas and the entire
request satisfies the receipt's unconstrained, unindexed, FK-free target
restrictions. Replay selects the verifier again from fresh captures; it
does not trust a mode bit from the original build or retry a failed ordinary
overwrite as a schema change. In either profile, an object name shared by the
two selections must have the same digest, size and role. Decoding the images
independently would not detect two valid encodings at the same immutable name.

Separately, `tableio.BuildFlatRestore` accepts two complete caller-supplied
images. It selects no catalog versions itself. It decodes the source row
bag, checks native registry compatibility and requires the same selected
schema ID and an unsorted current write layout. It builds on the current
image, verifies the direct overwrite and checks the restored row bag before
returning any local output. `ReadFlatRestore` also rejects a child name used
by the source, even if it is absent from the current input. The registered
writer repeats this check against fresh captures. `RestoreWriter.Build` supplies both images from
protected captures, checks the captured source rows and unchanged peers
before staging, then uses only its registered attempt namespace. Its input
and output limits bound retained bytes, not peak memory or physical disk.
A failure returns no build. `RestoreBuild.Inventory` encodes the original
files in location order and checks their payloads, even if the caller has
replaced the exported children. These are local `objects.pb` bytes, not a
durable inventory, a commit-time receipt or publication authority.
`RestoreBuild.CheckDeclarations` reauthenticates the original principal and
compares that inventory with the original writer's recorded upload intents.
It makes no declarations, reads no payloads and cannot exclude extra intents.
`RestoreBuild.DeclareOutputs` can record those intents under the catalog's
ordinary writer checks. Only one declaration pass may start across builds
made from the same admitted writer, including copies. Bad credentials or
local preflight failures do not spend it. A pass stops at its first error;
an unanswered intent can still land, so inspect it rather than resending.
This local guard neither fences other processes nor settles outstanding sends.
`RestoreBuild.ConfirmInventory` uses only the admitting store's configured
client. After fresh authentication it checks the original files and their
declarations before reading payloads. Success returns local inventory bytes
for sequentially observed payloads, not an uploaded inventory or permission
to prepare. A missing payload after a lost reply must not trigger a replay.
`RestoreBuild.ReadbackCandidate` returns a prospective state only after that
confirmation. Each explicit target must have exactly one new metadata head;
all grants, owners, generation data and non-target tables come from the
planning base, never the source snapshot. It refuses to copy constraint or
index state onto changed rows. A successful candidate supplies no validation
receipt and does not change `catalog/current.pb`.
`RecheckCandidate` also reopens protected source and current-parent captures
under fresh READ grants, using the original input-byte ceiling. It checks
the original output against the current parent as a direct overwrite and
compares its schema and row bag with the requested historical source before
confirming payloads. A cache hit or earlier grant cannot authorize replay.
The confirmed candidate includes before and after table projections in
admitted write-UUID order. `CatalogState.ProjectHeads` checks the whole
metadata substitution at once: every target's before digest covers the same
base and every after digest covers the same complete candidate. The hashes
do not describe intermediate single-table edits or constitute a receipt.
`Store.CheckWriterPlan` recomputes the protected command's identity binding
and checks the expected base reference and plan against the recorded intent,
base snapshot and roots manifest using the publication path's plan check.
Candidates carry that observed request digest and base; they attest to
neither live writer authority nor successful publication.
`RestoreBuild.Validate` performs fresh protected replay and encodes a local
data-mode `validation.pb` for the exact explicit targets. Ordinary restore
requires unindexed targets. `PlanScanRestore` accepts one indexed same-schema
target, checks its row obligations against the recaptured source and any
unchanged peers, and removes all its descriptors in the same edit. For
unchanged schemas it can retain current local rules and incident FKs: it
checks the joint restored rows against any required unchanged peers at the
registered base, verifies each direct native overwrite against its recaptured
parent and source, then confirms all stored files. The receipt names every
FK participant in its read set, but only explicit targets in its writes and
validated edits. An unchanged peer requires a fresh protected READ, not
RESTORE or WRITE, and contributes no output.
The flat codec supports no native identifiers, so replay refuses a current
PK or UNIQUE composed entirely of physically required fields rather than
omitting a potentially eligible identifier mapping. Evolved schemas still
require an unconstrained set. The receipt binds every target's
two images and the complete before/after state digests. The same positive byte
limit applies separately to inventory and receipt. Its timestamp is local wall
time, not Blob server time; returning the bytes does not store them or prepare a transaction.
`ValidatedRestore.ConfirmStored` compares the original control bytes to storage.
`PrepareStored` reauthenticates, checks both bodies, renews the original
registration and calls catalog Prepare with the privately retained candidate,
command, plan and admission ticket. Neither method trusts the mutable public
result. The caller still owes independent continuous protection; Prepare is not Commit.

Historical ACL/capability restoration is never implicit in data restore.
It requires separate, explicit grant-administration transactions under current
cluster-administrator authority. Unknown library/schema combinations fail the
interoperability gate rather than falling back to old metadata pointers.

#### Expired restore sources

Return typed `SnapshotExpired` when historical data retention has expired,
and `ObjectUnavailable` for unexpectedly missing/corrupt retained objects.
Neither condition falls back to latest metadata, silently omits a table, nor
publishes a partial restore. Permanent catalog ancestry proves historical
outcomes but does not promise that historical data remains restorable.

## Observability

`iceflow.catalog.publication.queue_refusals` counts `Reserve` calls that find the local waiter limit full.
Those calls send no lane acquisition and do not enter `iceflow.catalog.publication.lane_wait`, which measures
elapsed seconds inside the lease acquisition loop, including unsuccessful waits. Both instruments are unlabelled.
Lane acquisition is not ticket issuance: neither instrument measures time spent in the subsequent handoff,
reservation or publication, and neither supplies lease or clock evidence.
`iceflow.catalog.lifetime.gate_wait` measures elapsed seconds from the first lifetime-gate probe
through acquisition or failure, once per wait even when a lost reply requires another probe.
It has no labels and excludes pointer acquisition and work under the gate.

`iceflow.catalog.commit.outcomes` counts returned commit observations, not
pointer writes. Its only label is `outcome`: committed, conflicted, uncommitted
or indeterminate. Each observation also logs the transaction and attempt IDs,
never the credential, command, object reference or error text. A rejected
call returning no outcome adds nothing; replaying the same outcome counts
again. On a recording caller span, `iceflow.catalog.commit.outcome` carries
only that same outcome. None of these observations is durable commit evidence.

Both TLS endpoints record gRPC server call starts, duration, and total compressed
message bytes sent and received per call through the constructor's meter provider.
Unregistered methods share the `other` label for starts. A route rejected as
unregistered never enters the handler and contributes no duration. Duration includes refusals before
the application runs; it is not query execution time. Transport installs no exporter.

`iceflow.blob.http.duration` measures seconds from the Azure transport's send
timestamp until its RoundTripper returns. Its count excludes refusals before
RoundTrip, including credential and lease-gate failures. Labels are the bounded
HTTP method and response class (`1xx` through `5xx`, or `error` for an unusable
response or transport error), never a URL or error text. A recording caller
span receives `iceflow.blob.http.returned` with those same two attributes.
This neither times
response body consumption nor establishes that a request reached storage.

`iceflow.gc.discovery_names` samples the number of Blob names visited per completed output or result
listing, including ignored names and zero for an empty listing. Failed or partial listings do not sample it.
`iceflow.gc.discovery_overflows` counts only direct visit-limit refusals, not provider failures. Both are
unlabeled: neither identifies a prefix, measures unique objects across listings, nor indicates deletion eligibility.

`iceflow.gc.sealed_sweeps` counts successful returns of new deletion fences,
once per plan regardless of its size. Listing or completing an existing seal
does not increment it. An ambiguous seal can exist without having been
counted; the metric is neither a pending-work gauge nor a recovery inventory.
`iceflow.gc.sealed_candidates` counts the objects in those same fences, not
all nominated objects. It adds nothing for a protected nomination, a recovered
seal or a deletion reply. Both seal counters have no labels.
`iceflow.gc.pending_seals` is an unlabeled histogram of verified recovery inventory sizes. A successful empty
inventory records zero. A failed inventory records nothing, even if it already verified some plans.
No background polling is required, and samples do not imply the backlog stayed unchanged between reads.
The caller's span receives `iceflow.gc.recovery_inventory` at that same point with `plans` and `candidates`.
The latter counts stored candidate entries, not remaining deletes: a pending seal may already have removed some objects.

`iceflow.gc.deleted_bytes` counts the logical size of sealed candidates for
which storage acknowledged a conditional delete. An already absent candidate
adds nothing, including after a lost reply. The counter has no labels and
does not measure physical storage reclaimed or certify completion of a sweep.
`iceflow.gc.deleted_objects` counts those same acknowledgements, including a
successful delete of a zero-byte candidate, with no labels.
`iceflow.gc.absent_replies` counts direct missing-object replies to those
conditional deletes. It counts observations, not distinct objects: resuming
an unfinished sweep can observe the same absence again. A lost reply adds
nothing to any of these instruments. None labels object names.

`iceflow.cache.lookups` counts the first successful index lookup of each read
after its borrow checks, with only `result=hit` or `result=miss`. A miss can
join another caller's fill or end in failure; it is not a Blob request count.
Refused borrows and lookup errors do not count, nor does looking again after
an abandoned fill. No key, location, credential or principal is a label.
The cache uses its constructor context's meter provider and installs no exporter.
`iceflow.cache.installs` counts each verified entry made resident, with
`source=read` or `source=publish`. A resident hit, a refused load and a verified
candidate discarded in favor of a concurrent installation do not count.
`iceflow.cache.installed_bytes` sums the logical payload sizes of those same
installations, with only `tier=memory` or `tier=disk`. It counts new installs
after eviction again, not scratch, physical I/O, allocation or current usage.
`iceflow.cache.evictions` counts resident entries detached under entry or byte
pressure (`reason=capacity`) or by key (`reason=explicit`), even if pinned.
It counts neither an absent key nor shutdown, cleanup retries or freed bytes.
The unlabelled `iceflow.cache.fill.readers` histogram records one observation
per finished generation, including failed fills. Its value includes all reads
that joined that generation, even those canceled before delivery. A caller
waiting for an abandoned generation to finish does not join that generation.
`iceflow.cache.fill.cover_changes` counts a departing reader's handoff to
another live lease (`change=handoff`) or the first loss of a fill's last live
cover (`change=abandon`). It does not identify a lease, distinguish why a
reader left, or count departures after the fill's I/O joined.

`iceflow.cursor.replay_bytes` counts the encoded `FetchCursorResponse` length each time an admitted fetch
selects the retained page, including EOF. It reuses the size checked at production. Fresh pages and rejected
requests contribute nothing. This unlabeled counter is neither resident memory nor bytes sent on the wire.
`iceflow.cursor.fetch.duration` records elapsed seconds for each call to an initialized protected page reader.
It includes overlapping, unauthorized and canceled calls, and any borrow cleanup before return; it excludes
transport delivery, handle lookup and refusals before the reader is called. It has no labels.

Metrics:

- Query count, duration, scanned bytes, result rows, and spill bytes.
- Open/idle cursors, fetch latency, replay-page bytes, expiry, and lost cursors.
- Constraint validation/violation/deferred-check counts, expanded dependency
  sizes, and cascade work, conflicts, and rewrite amplification.
- Index lookups, rebuilds, run count/bytes, schema invalidations, and reported
  scan fallbacks; compare indexed work with full-scan costs.
- Cache hits/misses/evictions, resident/pinned/fill bytes, write-through fills,
  singleflight coalescing/waiters/cancellation, and uncached native DuckDB I/O.
- Active and queued query/upload workers.
- Blob operation count, duration, retries, and response class.
- Commit attempts, conflicts, ambiguous commits, and resolutions.
- Active/expired registrations, renewal failures, unresolved protected
  namespaces, sealed sweeps, and permanent control-history bytes.
- Registry bytes/live count, gate admission/renewal/release latency, queue age,
  renewal headroom, and cluster-wide registration-capacity rejection.
- Publication queue age, reservation duration, overload rejection, and lane
  service rate versus admitted load.
- Combined disk reservations, headroom, and cancellation/cleanup latency.
- Catalog sequence and retained snapshot count.
- Orphan candidates and reclaimed bytes.
- Compaction input/output file counts.

Logs and traces include transaction ID, request ID, catalog snapshot ID, table
identifier, and operation. They exclude SQL parameter values, credentials, SAS
tokens, opaque cursor handles, indexed key values, and raw Azure authorization
errors.

Emit application logs through `context.Log(ctx)` and use the context's tracing
and meter accessors; normal service code does not import `log/slog` or install
competing global providers.

Commit logs distinguish `prepared`, `commit attempted`, `commit confirmed`,
`commit conflicted`, and `commit indeterminate`.

## Testing Strategy

### Go conformance framework and upstream corpus

The executable starting point is the standalone Go module in
[`service/testing/conformance/`](service/testing/conformance/). It is test tooling, not the Iceflow service:
PostgreSQL is a test oracle only and adds no production persistence dependency.
The root service is a separate API blueprint, with generated facades under
`service/` and wire APIs under `proto/`. The runner keeps using `base/context`
and wrapping command-boundary errors with `base/errors` directly; it does not
depend on the root service layout or initialization. There is no Python harness.
Each regression group names at least one relation to observe after every action.
The manifest requires distinct, nonempty UTF-8 catalog names of at most 63 bytes
without NUL. Case and punctuation are literal; an unrepresentable name is not
evidence that a relation was absent.

Use PostgreSQL's public regression, isolation, and recovery suites as the
primary semantic corpus. Pin PostgreSQL **18.0**, source revision
`3d6a828938a5fa0444275d3d2f67b64ec3199eb7`, and the release archive SHA-256 in
`service/testing/conformance/upstream.lock.json` and the fetcher. Retain
[`POSTGRESQL-LICENSE`](service/testing/conformance/POSTGRESQL-LICENSE). The
[regression sources](https://github.com/postgres/postgres/tree/REL_18_0/src/test/regress),
[isolation harness](https://github.com/postgres/postgres/blob/REL_18_0/src/test/isolation/README),
and [recovery suite](https://github.com/postgres/postgres/blob/REL_18_0/src/test/recovery/README)
are different sources of evidence, not interchangeable ACID certificates.
SQLite's [public testing description](https://sqlite.org/testing.html) also
informs fail-at-every-I/O and compound-failure schedules; its proprietary TH3
suite is not an assumed dependency or an available imported test corpus.

The source-derived constraint regression groups cover CHECK,
scalar/composite PK and UNIQUE, NULL-bearing keys, MATCH SIMPLE/NO ACTION,
composite cascades, deferred uniqueness/FKs, immediate-mode transitions, two
successive self-cascades in one transaction, and NO ACTION versus RESTRICT
on advancing parent keys. The latter preserves PostgreSQL's separate
`foreign_key_violation` (23503) and `restrict_violation` (23001); the
runner must not infer the distinction from diagnostic text. A future target
adapter must substantiate the branch rather than copying the case expectation.
Two MERGE groups preserve `merge.sql`'s function-scan updates and inserts
over 100 rows and its non-strict join deleting a NULL-key target. The latter
checks the complete RETURNING result, including three NULLs and repeated
column labels, then checks the typed empty SELECT. A third complete group
preserves bug 18634's updatable view and its EXISTS qualifier. It checks
the updated and deleted rows in one RETURNING result and observes the
base table, source and view across the cascading drop. These cases do
not implement Iceflow views, RETURNING, or NULL-key matching.
One multi-column ALTER group keeps two `USING` expressions and a DROP in
one command. Its typed before and after rows distinguish reading the original
fields from using a value already converted by the same ALTER.
Original fixtures, operations, expected failures, and result rows are preserved
within the recorded source spans. The Go reference command also runs the complete
upstream `simple-write-skew.spec` and `referential-integrity.spec` through the
pinned build's `isolationtester`, comparing all six and 35 implicit permutations,
respectively, against the complete expected files. The latter interleaves a
referencing insert with a parent delete under serializable isolation. It declares
no foreign key and implements no application decision based on the reads.
The four complete `read-write-unique` specs compare eight SERIALIZABLE
permutations over full scans, exact-key probes, conditional inserts inside
a SQL function, and composite invoice keys. Whether both writers read
before inserting affects the PostgreSQL error. Keep those distinct outcomes
in the reference transcript; they do not prove an Iceflow index path or
prescribe a particular serialization victim.
The unchanged `index-only-scan` and `partial-index` specs preserve all
serializable read/delete and predicate-changing update interleavings. The
`index-only-bitmapscan` spec also asserts the PostgreSQL plan and checks
one surviving row followed by an empty fetch across a VACUUM. These
are reference controls, not evidence that Iceflow uses a particular
index or that its index and full-scan paths are equivalent.
`fk-contention.spec` adds all three default-isolation schedules of a referencing
insert and a non-key parent update. Its expected output records completion,
not the final table contents. `merge-insert-update.spec` adds all eight
READ COMMITTED permutations, including competing inserts, abort and readback
after MERGE. The comparison uses the whole upstream expected output, not
selected final rows. Three more READ COMMITTED specs cover concurrent deletes
(`merge-delete`, 19 permutations), changes to matched conditions
(`merge-match-recheck`, 21) and updates affecting join keys or predicates
(`merge-update`, 13). The runner retains partition and trigger variants and
compares the notices too. None establishes corresponding Iceflow execution.
The separate `merge-join` spec prints plans naming `public.src` and
`public.tgt`. Its four permutations matched unchanged in a fresh disposable
database, outside the runner; they are not counted as manifest coverage.
The three `read-only-anomaly` specs compare the same account workload under
snapshot isolation, serializable isolation and a deferrable serializable
reader. The standalone `check-balances` command checks supplied observations
of three committed calls against the workload's possible serial orders; it
neither runs the calls nor substitutes synthetic observations for a backend trace.
`reference-balances` separately records two three-session PostgreSQL 18.0
controls. Both writers commit under REPEATABLE READ; moving the reader
across the second writer's commit changes whether its reads fit any
serial order. These histories exercise the checker, not an Iceflow adapter.
`reference-referential` similarly records two REPEATABLE READ writers on
separate PostgreSQL connections. Both serial orders and the overlapping schedule insert the same child and
delete the same parent; only the overlapping schedule misses both writes.
None declares a foreign key or asserts FK enforcement.
`alter-table-1` and `alter-table-2` add all 137 and 48 PostgreSQL schedules
respectively of foreign-key DDL concurrent with reads and writes. Their
complete expected transcripts include PostgreSQL waits, not a requirement
that Iceflow use the same locks.
This validates the reference setup and adaptation expectations, **not Iceflow**.
The native isolation executable is an upstream oracle dependency, not a second
implementation of the Go runner or a production requirement.

The current implementation provides verified fetching, a file inventory of
regression SQL, isolation specs, recovery scripts, expected outputs, and schedules,
span-level provenance, atomic
request grouping, reference execution, typed error/row/state comparisons, a
target-adapter process protocol, and a fail-closed coverage gate. It does **not**
yet implement an Iceflow RPC adapter, Iceflow isolation scheduling/history
checking, or process/Blob crash execution. The separate test adapter module
can translate a single direct-table SELECT projection from the harness parser's
generated AST to stable Iceflow field IDs using a caller-supplied table description.
Translation alone does not establish a grant or snapshot binding. The bounded
read-request decoder requires a matching case ID, protocol and parser version,
serializable isolation and one committed projection. `ReadRequest` accepts no
table-state observations; `ObservedRead` requires exactly one for the bound
table and plans a separate unfiltered scan in schema order.
An isolated TLS fixture executes that read through `iceflowctl` and converts
the typed reply to protocol observations for signed integers, booleans and text
only if its snapshot matches the one used for schema binding. Its state check
executes the separate scan with a different idempotency key and checks that
receipt too. It does not derive committed state from the action's rows.
`make test-adapter-reference` runs a separate local-read-case executable through
the harness's normal protocol and compares single-read cases and sequences,
including ordinary and null-safe comparisons on nullable integers, Boolean input
fields under negation and disjunction, ordered pages over nullable Boolean and
integer keys, whole-tuple distinctness and grouped and global COUNT,
signed-integer MIN/MAX and INT32 SUM, including empty input. Named DATE
and TIME literal targets retain their types, whether repeated per input row
or returned alongside COUNT on an empty input; a typed NULL stays NULL. The
independent seeds distinguish SQL NULL from false and empty text.
It compares their query results and independently scanned
committed table states against a separately seeded PostgreSQL 18.0 database.
The comparator does not forward the configured oracle DSN variable, its default
name or `PG*` settings to the child; this is not process isolation. Each target
invocation prevalidates one to eight separate one-read commit actions, executes
each action and its required state scans in order under distinct receipt keys, joins
its fresh loopback server and removes its empty working
directory before it emits a cleanup acknowledgment. The default `local-read`
fixture observes `sales.items`. The driver's explicit `local-join` profile
binds both `sales.items` and `sales.orders` at the same snapshot, executes a
joined read, then independently scans each complete table and checks all three
receipts. The request cannot choose the seed, bindings or profile. Neither
fixture adapts a complete pinned upstream regression group.
The fixture server also starts its own one-minute shutdown timer, so losing the
adapter process does not remove its only shutdown trigger. This is cooperative
shutdown, not a bound on a stuck handler or proof of cleanup after a crash.
The inventory includes original locale
SQL templates, expected variants, locale drivers and their sort and ctype inputs,
and shared regression data, including the dictionary, affix, synonym and
thesaurus samples referenced by `tsdicts.sql`. The regression driver's entry point and build recipes,
its test library source and its platform-specific expected-output map are hashed
as support inputs. The harness does not run the driver or use that map to select
an expected answer. Transitive fixture coverage is not yet complete.
No locale template is executed or exempted from source accounting.
For each regression case, every selected SQL file needs a span from its
primary or numbered expected-output file, and every expected span must match
exactly one selected SQL filename. Matching hashes for unrelated transcripts
are insufficient. This file-level check does not prove that the selected
lines assert the intended behavior. In the case manifest each query or failure
assertion must name its action ordinal, and each expected query result must
name its operation ordinal and explicitly supply each column's label and type.
An operation ordinal cannot be negative. A label may be empty; a type name
may not. Stamping and execution reject omitted or null members rather than filling in
operation zero, action zero or an empty column label.
An adapter observation must explicitly report table presence and every
result's operation ordinal, including zero. Omitting these members or
sending JSON null is not evidence that a table was absent or that a result
belonged to the first operation. Within an action the adapter must report query
results in strictly increasing operation order; non-row-returning operations
can leave gaps. An absent table must report empty column
and row arrays; a present zero-column table can have rows. SQL NULL cells remain valid.
The small lease regression models
are protocol counterexamples, not tests of a nonexistent Azure adapter.
`gate` deliberately exits nonzero until the coverage and missing production-path
evidence below are implemented; no flag converts unknown or unported cases into
an ACID pass.

#### Complete applicable-case accounting

`upstream.lock.json` inventories SQL/scripts/specs, expected outputs, and schedules
by path, exact digest, and line count. Extend it to all templates and supporting
fixtures before the full-corpus release gate can pass. `cases.json`
maps every adapted case to upstream revision, source/expected spans and digests,
supported capabilities, precise assertions, and a written adaptation rationale.
The fetch command checks the release archive before extracting managed files;
normal fetch/verify must fail on drift. Updating a pin, classification, or
expectation requires a reviewed change, not automatic baseline regeneration.

For **every feature Iceflow enables**, port every applicable upstream assertion
and isolation permutation, not a hand-picked smoke subset. Initial seed cases
do not satisfy this requirement. Inventory review includes shared setup,
expected-output variants, data fixtures, negative/error cases, and tests
outside files whose names happen to mention that feature. Adding a feature or
updating PostgreSQL reopens the relevant classifications.

Each case/region must be either:

- Adapted and executed, with preserved inputs, transaction boundaries, assertions,
  and error timing, except for an explicitly reviewed semantic difference.
- Excluded because it requires a specifically named unsupported capability,
  with source-level rationale; retain a typed-API rejection test where applicable.
- Unreviewed, unported, or blocked, each of which blocks the relevant feature's
  release. Missing dependencies, disabled backends, timeouts, unknown AST nodes,
  and unavailable fault infrastructure are not passing tests or silent skips.

Do not exclude an entire mixed-feature file because one section needs triggers,
inheritance, partitioning, savepoints, NOT VALID, MATCH FULL, SET NULL/DEFAULT,
or PostgreSQL internals. Keep supported subcases. `NULLS NOT DISTINCT` is not
rewritten as supported `NULLS DISTINCT`. Default NO ACTION is not relabeled
RESTRICT. Nullable-key ON CONFLICT cases are not automatically equivalent to
Iceflow's non-null merge key. Every intentional semantic difference needs both
a preserved upstream reference result and Iceflow-specific assertions explaining
the difference; do not weaken a constraint or replace all failures with success.

Source-line accounting is an omission/drift guard, not proof that assertions
inside a covered range have been faithfully ported. The release review additionally
checks case IDs, all expected assertions, effective dependencies, permutations,
and feature-to-case coverage. The runner reports unclassified inventory regions
and features without an adapted group separately from executed results.

#### Typed adaptation and comparison contract

Original SQL is executable only inside the isolated PostgreSQL test oracle.
`pg_query_go` supplies a generated, typed PostgreSQL parse tree; the current
pinned parser is PostgreSQL-17-based and accepts the initial shared subset.
PostgreSQL-18-only syntax that it cannot represent remains blocked, never
preprocessed away. This AST is a **test-only intermediate representation**,
not Iceflow's public API, a SQL frontend, or a promise to support every parsed
PostgreSQL node.

The Go runner sends the `-target` executable one versioned JSON request on stdin:
case ID, AST version, serializable isolation, ordered atomic actions containing
protobuf-JSON AST nodes, and tables to observe. It sends neither raw SQL nor
expected answers. Each autocommit statement is one action; each BEGIN/end block
is one ordered atomic action. A ROLLBACK in the initial corpus only delimits an
already-failing request; a successful voluntary rollback needs an explicit
cancellation adaptation and is otherwise rejected.

The future Iceflow adapter must exhaustively translate supported AST nodes and
attributes to generated typed protobuf operations, bind logical names to stable
table/constraint/field IDs, provision explicit test grants and same-owner
placement, and invoke the **real** admission/compiler/engine/validator/Blob
publication path. Unsupported nodes fail the case. Direct DuckDB execution,
in-memory mutations, bypassing the publication lane, or public interactive
transaction handles are not alternative adapters. Multi-table fixture drops
order explicitly named children before parents in one atomic request, not
implicit DROP CASCADE.

The response contains `version: 2`, `backend: "iceflow"`, `cleanup: "complete"`,
and a case result with one observation per action. A `committed` or explicitly
`rolled_back` action may report query results and must omit `error` and `at`.
An `aborted` action must report its normalized error and
`operation:<zero-based-index>` or `commit` location, with no provisional results.
Table observations describe committed state after the action, including after
a rollback or failure. All result arrays are present, including
empty arrays. Missing/wrong-version responses, duplicate/unknown fields, extra JSON,
wrong case/backend identity, incomplete cleanup, output overflow, or timeout
fail explicitly.

Compare error categories, failure boundaries, column labels and types, exact
NULL/value representations, row multiplicities, committed rows, and table
presence. Sort only results without ORDER BY; do not erase duplicates, round
numbers, fold identifier case, or equate NULL with an empty string. The initial
scalar comparator supports bool, int32, int64, and string; other representations
need exact adapters and tests before use. Reference expectations are transcribed
from pinned upstream expected files, not learned from Iceflow. After every
failed reference action, independently read committed rows and prove they equal
the prior state; target comparison includes post-action state even where the
upstream script contains no SELECT. Expand these observations to schema,
constraints, catalogs, and object reachability in the production adapter.

#### Isolation, crash safety, and release evidence

PostgreSQL's native isolation harness uses libpq sessions and `pg_locks`.
Iceflow's atomic RPC and one-writer lane cannot simply emulate those session
handles or lock-wait strings. Port each applicable workload as complete atomic
requests plus deterministic **test-only** hooks around admission, base pinning,
operations, validation, pointer send/response, and outcome resolution. Hooks
must never bypass or widen normal locking, ownership, authorization, or
publication rules. A second writer queued before base selection must remain
queued; do not deadlock a test by requiring it to execute inside the first
writer's lane reservation.

Record invocation/completion, actual admission/snapshot/operation boundaries,
read results, commit/outcome evidence, and final state. Check successful histories
against serial executions and required real-time ordering, including reads,
predicates/ranges, cursors, and all written tables. Successful final rows alone
do not establish serializability. PostgreSQL SSI may abort a schedule that
Iceflow legitimately serializes at admission; allow that documented scheduling
difference only when the observed Iceflow history has a valid serial explanation.
Still require the original workload and assertions, and enumerate/adapt every
applicable upstream permutation rather than sampling a favorable ordering.

Retain all eight Iceflow model/fault suites below. Adapt PostgreSQL recovery
and SQLite public crash/I/O test principles to **Blob** boundaries, not fake
PostgreSQL WAL or SQLite filesystem guarantees. Inject one-shot and persistent
errors, lost responses, delays/reordering, lease expiry/replay attempts, process
death, total local-state loss, and failures during recovery at every durable
transition. Model Azure's actual atomic Blob operations; do not invent torn
successful Blob writes as a supported failure mode. After restart, acknowledged
commits must be present, definitive aborts absent, multi-table changes all-or-none,
and ambiguous sends resolved by the four-outcome protocol without duplicate work.
Validate constraints and reachability using independent reads with cold caches.

Run supported cases through create/append/update/delete/merge/cascade/evolution/
restore routes and scan/index, cold/warm-cache, restart, and GC variants wherever
applicable. Keep original upstream cases as their own provenance entries; these
cross-product and protocol scenarios are additional Iceflow tests, not falsely
attributed upstream cases. Test both repeated attempt counters across transactions
and `1`/`10` prefix boundaries, and delayed duplicate acquisitions after negative
resolution and GC.

CI has distinct evidence scopes: offline Go runner/model tests; exact PostgreSQL
reference checks; real Iceflow differential/integrity tests; isolation histories;
and crash/recovery plus real-Azure account-mode suites. A missing backend or
failed supported case fails its required job. Reports bind the source pin,
fixture digest, implementation/dependency versions, case/permutation IDs,
environment, and any reproducible fault seed/schedule. A release needs all
required scopes and no supported coverage gaps; PostgreSQL's own green tests,
an emulator, or the runner's `acid_validated: false` report is not certification.

#### Running the initial Go runner

Use the Go version in `service/testing/conformance/go.mod` and a C compiler for the pinned parser's
cgo dependency. These commands do not scaffold or start Iceflow:

```sh
cd service/testing/conformance
CGO_ENABLED=1 go test ./...
CGO_ENABLED=1 go run . fetch
CGO_ENABLED=1 go run . verify
CGO_ENABLED=1 go run . gate
```

`gate` is expected to fail at the current implementation boundary. `fetch` also
accepts `-archive /path/to/postgresql-18.0.tar.bz2`. Its explicit `-write-lock`
option regenerates the inventory from that same pinned archive; `stamp` fills
new span digests but refuses to overwrite changed existing digests. Neither
command generates expected answers.

For reference execution, build PostgreSQL 18.0 and its
`src/test/isolation/isolationtester`; run a disposable instance and put its DSN
in `ICEFLOW_TEST_PG_DSN`. Regression, comparison and history controls apply
the same connection check as native isolation: one local Unix socket, no
configured password, TLS connection or fallback host. Additional sessions
reuse the checked settings. This does not prove that the local database is
disposable; selecting it remains the operator's responsibility. By default the runner
creates and drops uniquely named test schemas. A native case marked `fresh_database`
requires `CREATEDB` on the disposable instance: it uses the public schema of a new,
randomly named `template0` database when schema names matter to the upstream transcript.
It drops that database without `FORCE` after the tester exits, including on failure;
a failed drop invalidates the run. The tester receives an explicit empty conninfo
argument so its built-in `dbname=postgres` default cannot override the selected database.
The runner rejects any other PostgreSQL server version. Before creating
a schema it checks the connected session's `client_encoding=UTF8` and
`standard_conforming_strings=on`, as required by pgx's simple query protocol.

```sh
CGO_ENABLED=1 go run . reference \
  -isolation-tester /path/to/postgresql-18.0/src/test/isolation/isolationtester \
  -report .cache/reference.json
CGO_ENABLED=1 go run . compare \
  -target /path/to/iceflow-conformance-adapter \
  -report .cache/comparison.json
```

`compare` is wired for differential regression only; the Iceflow adapter is not
provided yet and cannot fall back to PostgreSQL. Native reference isolation and
future Iceflow isolation/fault results remain separate evidence. All reports
from the initial runner explicitly leave `acid_validated` false.

### Go test methodology

Use one table per unit and assertion shape when cases differ only in inputs and
expectations. Keep different fixtures, protocols, and dedicated fault-regression
intents separate. Consolidation never removes upstream case IDs, permutations,
or independent reference assertions.

Name tests for the function/method under test, without type prefixes or
underscores. Rows have sentence names starting `Success: ` or `Error: `, a
`wantErr` when appropriate, and use `for _, test := range tests`. Every
error-bearing unit table includes a valid success case; each validation-error
row changes one input. Compound crash/fault schedules remain intentional
multi-fault scenarios, not malformed validation rows.

Use `t.Context()`. Start ordinary tests with `t.Parallel()` unless environment/
working-directory changes, global state, fixed shared resources, ordering, or
timing/allocation assertions require a documented sequential test. Do not add
`t.Run` to the current direct-loop style; when working in a suite that already
uses parallel subtests, use `t.Cleanup` for resources those subtests need.
Use fakes and ordinary Go assertions, not testify/assert/mock frameworks;
failure messages identify the test function and case.

Check `wantErr` rather than error text. A new typed-error assertion must name
the upstream branch that depends on that classification. A constructor test may
instead assert the permanent InvalidArgument classification its constructor's
GoDoc documents, saying that it protects that contract. This does not remove
the conformance protocol's required comparisons of normalized error codes and
operation/commit failure boundaries.

### Unit tests

- Raw protobuf object hashing versus CPB1 semantic encoding, documented SHA-256
  fixtures, exact 64-bit/decimal/float-bit representations, meaningful presence,
  Unicode, invalid-state and recursive unknown-field rejection.
- Set-order equivalence, operation-order sensitivity, request/identity domain
  separation, and acyclic proposal/result/validation/index/lease digest verification.
- Pointer/snapshot validation.
- Identifier and path validation.
- Case-distinct table/alias/column binding, output-label preservation, and
  rejection of an unproven native scan or Parquet reverse mapping.
- Distinct transactions with attempt `1`, attempts `1` versus `10`, prefix
  freezing and out-of-prefix upload rejection, and unlisted
  data/metadata/index namespace coverage.
- Typed-plan validation, table and column resolution, and authorization.
- Safe query compilation for every allowed plan node.
- Values containing quotes, semicolons, comments, and DDL text remaining bound
  data rather than executable structure.
- Malicious identifiers becoming one inert quoted identifier or being rejected.
- Unknown operators, functions, keywords, tables, and columns being rejected.
- Empty `IN` lists being rejected.
- Unsafe queries being rejected by the DuckDB adapter.
- Fuzzing plan compilation and identifier quoting without panics or unsafe
  output.
- Error classification.
- Transaction state transitions.
- Conflict and ambiguous-commit resolution.
- Reachability and retention decisions.
- Namespace-create and table-restore delegation, explicit initial ACLs, and
  rejection of grants inherited through table-name reuse.
- REFERENCES delegation/revocation, retained FK enforcement after revocation,
  and WRITE checks over the entire cascade closure.
- CHECK TRUE/FALSE/UNKNOWN, composite NULLS DISTINCT/MATCH SIMPLE, PK nulls,
  eligible referenced keys, deferrability, and deferred-to-immediate switching.
- Constraint graph validity, field-ID binding, drop dependencies, and merge
  selection of a persisted non-deferrable key.
- Width-exact key encodings, schema/null-policy fingerprints, tombstone-inclusive
  filters, absolute count updates, and full-baseline index compaction.
- Functional-option defaults and validation.
- Deep snapshot/cache ownership, tuple identity and wire conversion, unset
  union rejection, and presence-sensitive scalar round trips.
- Context attachment, ordered shutdown, and channel cancellation without lost
  resource ownership, expired successful replies, or parked Limited workers.
- Cursor ownership, page sequencing/replay, concurrent-fetch rejection, limits,
  and idempotent close.

### Model and fault-injection tests

An in-memory Blob model implements ETags, immutable creates, conditional
replacement, finite lease IDs/expiry, conservative clocks, delayed sends and
SDK retries, listing omissions, crashes, and ambiguous responses.

Eight protocol suites inject failure after every durable step:

1. Lifetime/GC: admission versus sealing, bounded reader expiry, cursor
   fetch/close/expiry races, paired-lease ordering, delayed registry
   CAS/deletes/uploads, metadata-only snapshot expiration, and sweep recovery.
2. Outcomes/idempotency: success-then-412, timeout-before-late-success, duplicate
   keys/digests, immutable proposals, lease fences, missing evidence, and
   permanent identity versus result expiry. Inject a delayed first `Acquire(P)`,
   attempted hidden acquisition retry, delayed `PUT(P)`, resolver `Acquire(Q)`,
   release, GC, and late delivery of the first acquisition. Assert exactly one
   acquisition dispatch per ID and no publication after terminal noncommit.
   Also cover abandoned never-confirmed acquisitions, late responses after
   cancellation, and attempted gate reacquisition after its 15-second expiry.
3. Restore: forward catalog/table ancestry, historical data/schema, monotonic
   allocators, current grant/owner preservation, revoked capabilities, reused
   table names/UUIDs, expired data, tombstone rejection, and current-constraint
   validation without implicit restore cascades.
4. Generation recovery: replica replacement, majority/total state loss,
   competing exact authorizations, stale quorum revival, and post-CAS crashes.
5. Atomic API: declared sets, ordered read-your-writes, common-owner rejection,
   bounded results, owner loss, cancellation, and unchanged deadlines.
6. Admission/liveness: lane handoff, hard reservation expiry, stale tickets,
   bounded queues, registry growth, renewal starvation/overload, GC contention,
   and disk/load capacity limits.
7. ACID/integrity: compare successful histories with serial executions, including
   conditional/range reads, write skew, append duplicates, child-insert/parent-
   delete races, deferred repair, constraint DDL, and cross-owner dependencies.
   Exercise immediate cascade visibility, key swaps, self/cyclic relationships,
   conflicting assignments, and exact work/depth limits.
8. Index/cache: compare every supported indexed mutation/check with the pinned
   full-scan oracle. Inject stale manifests, metadata-only type/nullability
   changes, partial builds, missing/corrupt runs, and tombstone/filter errors.
   Exercise upload-before-CAS crashes, discarded private overlays, cache
   eviction/restart, versioned negative hits, concurrent canceled waiters,
   loss/handoff of root coverage, and attempted mutable-control coalescing.

Assert:

- Readers observe either the old or new catalog snapshot, never a mixture.
- At most one writer commits from a shared base ETag.
- A confirmed commit remains discoverable after local state loss.
- Retry with one idempotency key never publishes duplicate logical work.
- Cleanup never deletes reachable objects.
- Snapshot expiration performs no direct deletes; old files remain protected
  until the last retained root/registration is gone, then become collectible.
- No expired reader resumes an old pin; no tombstoned name becomes reachable.
- Every terminal negative outcome follows a fence and complete evidence check.
- Restore and generation activation never rewind ancestry or revive old owners.
- Append/schema changes after restore never reuse prior field or snapshot
  allocation identifiers. A changed advisory identifier mapping gets a fresh
  schema ID; no existing schema ID acquires a different definition.
- Every committed state satisfies all active constraints; an unknown/partial
  validation result or mismatched receipt cannot publish.
- Every successful current-state history has a serial explanation; cursor pages
  belong to one pinned read transaction, not a mixture of commits.
- Cascade effects never escape the authorized same-owner effective write set.
- Scan and index enforcement agree, including NULLs, promotions, and tombstones.
- No cache/flight changes authority, lifetime eligibility, logical visibility,
  commit acknowledgement, or exact outcome resolution.

### Integration tests

Azurite covers basic SDK behavior. Real Azure tests cover:

- ETag replacement races.
- Ambiguous responses and resolution.
- Managed/workload identity.
- Flat-namespace and HNS-enabled accounts.
- Finite lane/gate/pointer leases, expiry ordering, delayed conditional writes
  and deletes, single-dispatch acquisition through the actual SDK pipeline
  with `MaxRetries: -1`, and unsupported early lease breaking.
- Recovery-admin permission separation or verified signed authorizations.

DuckDB integration tests cover:

- Reading an exact Iceberg metadata location.
- Joins between two pinned snapshots.
- Bound values and bound `iceberg_scan` metadata locations.
- `x` and `X` containing different values, case-distinct table/self-join aliases,
  renamed/reordered field IDs, output labels, and reverse-mapped Parquet writes,
  checked with an independent Iceberg reader rather than SQL quoting alone.
- Injection payloads across literals, identifiers, aliases, ordering, and
  allowlisted function positions.
- Spill beyond the configured memory limit.
- Cancellation and temporary-directory cleanup.
- Bounded cursor fetches and same-page retry after a lost response.
- A stalled cursor client while concurrent writers publish, proving no catalog,
  Blob, Raft, or shared cursor-state lock spans execution or delivery.
- Idle/hard cursor expiry, engine shutdown before cleanup, and typed cursor
  loss after restart without silent query replay.
- Full-table append, overwrite, delete, update, and merge.
- Data-and-schema restore followed by append/add-column and, where supported,
  partition-ID allocation, preserving high-water marks and rejecting
  incompatible operational settings. Changed current keys must yield the
  correct advisory identifier mapping without mutating historical schema IDs.
- Metadata-only Iceberg snapshot expiration, retention of current/tagged
  snapshots, and eventual sealed collection after older reader/history expiry.
- Every constraint across create, append, update, delete, merge, cascades,
  schema evolution, and restore, with immediate and explicit deferred modes.
- Indexed versus scan validation under independent-reader-verified rows,
  metadata-only promotions, cold/warm caches, and complete local state loss.

Authentication, authorization, and cluster tests cover:

- Valid, expired, wrong-audience, wrong-tenant, and incorrectly signed Entra
  tokens.
- Provider ambiguity and rejection without fallback downgrade.
- Dynamic ACL grants and revocations without process restart.
- Dynamic namespace CREATE and table RESTORE grants/revocations, RESTORE without
  WRITE rejection, explicit initial ACLs, and no implicit grant administration.
- REFERENCES-required definitions, internal-only integrity reads without row
  disclosure, and denial/revocation of any cascaded target's WRITE.
- Cursor fetch/replay after ACL revocation or table drop/recreation, including
  principal binding and stable table-UUID checks.
- Write revocation between preparation and commit.
- Dragonboat quorum loss causing writes to fail closed while reads continue.
- Join, promotion, drain, removal, and deterministic ownership redistribution.
- Replica restart with no reusable Raft files.
- Majority-state loss and whole-cluster restart with explicit authorized
  successor CAS, losing generations read-only, and no unauthorized bootstrap.
- Stale revival, activation failure, expired authorization, and unavailable
  recovery authority leaving writes closed.
- Owner transition failure before and after catalog publication.
- Former-owner fencing by generation, epoch, and ETag.
- Cross-owner multi-table writes rejected before execution.

Generated Iceberg tables are validated by iceberg-go and at least one
independent reader during CI interoperability tests.

## Recovery Scenarios

| Failure | Result |
|---|---|
| Crash before output upload | Durable identity/registration may remain; reconcile and close without assuming the key is fresh |
| Crash during data upload | Old snapshot remains current; registered namespace protects partial/unlisted objects until fenced closure |
| Crash after Iceberg metadata upload | Private table version remains protected until terminal resolution, then eligible for sealed GC |
| Crash after catalog snapshot upload, before send | Candidate is not commit evidence; fence possible sends before a negative result |
| Pointer CAS returns 412, including SDK retry | Fence and inspect verified ancestry; may be committed, conflicted, definitively uncommitted, or still indeterminate |
| Pointer CAS times out or caller cancels | Preserve roots; fence delayed sends and resolve through verified current ancestry |
| Crash after successful CAS | New snapshot is committed and recovered by transaction ID |
| Local disk lost | Recreate all execution state from Blob |
| Hot cache lost or a fill fails | Refetch verified immutable objects; never lose/acknowledge a write through cache state |
| Index unavailable, partial, or bound to another schema | Report degradation and run a bounded verified scan, or fail; never infer absence |
| Constraint/cascade validation fails | Abort the whole request before publication; no partial cascade or skipped deferred check |
| Maintenance crashes | Resume confirmed sealed plans; unconfirmed seals require fenced registry lookup before deletion |
| Reader lifetime expires or process pauses | Stop I/O/delivery; new admission must revalidate roots, never revive old pins |
| Cursor issuer restarts or the handle reaches another process | Return `CursorLost`; no cursor failover or automatic query replay |
| Live cursor idles or reaches its hard deadline | Return `CursorExpired`; stop I/O and release resources before cleanup |
| Writer lane/registration expires | Stop execution; preserve roots until publication capability is fenced and resolved |
| One Dragonboat replica restarts | Rejoin as a new replica after the surviving quorum removes the old incarnation |
| Dragonboat loses quorum | Reject writes; continue reads from Blob snapshots |
| Majority state lost or whole cluster restarts | Writes stay closed until an exact authorized successor wins predecessor CAS and passes activation checks |
| Stale replicas revive or bootstraps compete | Current Blob generation/incarnations fence losers; no automatic takeover or UUID adoption |
| Generation CAS succeeds, activation crashes | Join the exact surviving authorized quorum or require a newly authorized successor |
| Ownership changes during a write | Old owner's commit fails its final generation/epoch/ETag checks |
| ACL changes during a write | Stale write fails authorization or ETag CAS |
| Restore source expired, missing, or tombstoned | Fail without partial restore; never rewind current control state |

### Blob backup and disaster recovery

The recovery source is Blob, not a local seed, cache, DuckDB spill directory
or Raft disk. **There is no production backup creator, restore installer or
writable disaster-recovery bootstrap in this release.** Use the following
checklist to judge a proposed recovery point and to conduct a read-only drill.

1. **Establish the recovery point.** Record the account, container and exact
   scope, the intended UTC recovery point, and the independently expected
   catalog head and parent IDs. Obtain storage-side evidence of a consistent
   cut, or independently establish quiescence of *all* mutators, including GC
   and delayed control and publication sends, throughout capture. A recursive
   listing, even with identical `current.pb` reads before and after it, does
   not establish this: registrations, transaction records and deletion seals
   can change without moving the head. Without a consistent cut, label the
   copy forensic only.
2. **Preserve the complete scope.** Retain exact object names and bytes,
   including the pointer and its snapshot lineage, Iceberg metadata, manifests,
   data and index objects, transaction identities, statuses and results,
   lifetime and GC records, generation authorizations, and dispatcher accounting.
   Record source versions where available and independent byte lengths and
   digests. A list of current tables is not a backup inventory. Keep the
   original read-only; never replace the live pointer or remove a seal to
   make the copy readable. Preserve verification keys and deployment identity
   mappings through their trusted configuration channel, not from an untrusted
   backup as its own proof.
3. **Inspect in isolation.** Before starting any service, ensure the inspection
   identity cannot write to either scope and cannot fall back to a live source
   for missing objects. Do not rewrite signed references to make a copy work.
   If the exact references cannot resolve in isolation, report that limitation.
   Follow [Running the catalog-only service](#running-the-catalog-only-service)
   to check the expected signed head and parent and compare `ListTables` for a
   granted and an ungranted principal. Use `iceflowctl [flags] check-head HEAD-ID PARENT-ID`
   with independently recorded IDs: both `check-head` and `check-lineage`
   refuse repeated expected IDs before reading a credential. `check-head` compares both against one current
   response and emits no snapshot on mismatch. The CLI also refuses malformed
   links: sequence zero must have no parent, and every later snapshot must
   name a different canonical snapshot ID. This checks only the reply, not
   that the parent is present in the copy. Use `snapshot PARENT-ID`
   separately to check that the named historical snapshot is readable;
   finding it in history does not show that it was the observed head's parent.
   Alternatively, `check-lineage HEAD-ID PARENT-ID [OLDER-ID ...]` reads
   current and follows up to 64 exact links under one timeout. It checks each
   expected ID and sequence decrement and prints the oldest requested snapshot
   only after reading it. These observations neither pin the head nor prove a
   consistent recovery point. Record expected and observed IDs and
   access results. For a namespace, `tables-all NAMESPACE [PAGE-SIZE]` follows bounded opaque continuations
   and checks name order and UUID uniqueness across pages. It prints no partial inventory on a failed page;
   `check-tables NAMESPACE [TABLE UUID ...]` additionally compares the complete visible set against up to 32
   independently recorded bindings and prints nothing on mismatch. No bindings means expect none visible;
   it does not pin the head or grants between calls. A matching head is metadata evidence only: it does not
   verify all native files, historical roots, transaction outcomes, or grants
   that changed *after* the recovery point.
   Record native-file verification separately from lineage. Even when the catalog IDs match,
   an absent manifest list, an absent or truncated Parquet file, or a byte change in otherwise valid
   Iceberg metadata makes the affected table an incomplete recovery. Do not substitute live files.
   Compare resolved data files to the independently captured inventory, not just to their Iceberg
   manifest lengths. A copied Blob can report a digest consistent with its own replacement bytes
   while disagreeing with the source file at the same name and length.
4. **Decide what can reopen.** Missing or corrupt objects, an unaccounted send,
   or an unresolved transaction remain explicit findings. Do not interpret a
   missing receipt as an abort, replay a request, resume an old deletion seal
   on copied objects, or treat a copied ETag or lease as a fence. Keep protected
   reads, GC, and writes closed until their respective live authorization,
   lifetime, recovery, and generation/dispatcher gates are independently met.
   A successful metadata drill is not cutover approval or a measured RPO/RTO.

## Performance Characteristics

### Global publication admission and liveness

V1 aborts/retries; no mutation, including append, is rebased.
Horizontal owners distribute compute placement but still contend on one global
ETag. Admission therefore has a mandatory exclusive publication lane, backed
by a finite lease on `control/publication`. Every catalog-changing path
(data, ACL, ownership, restore, maintenance, recovery) acquires this lane.
Queue length, waiting time, renewal duration, and total reservation lifetime
are bounded. Queue state may be disposable; lease fairness is not promised.

A progress-sensitive long rewrite takes the lane **before** pinning its base
and retains it through execution and outcome resolution, renewing within its
hard time limit. Small writes also enter the lane before pinning in v1.
Readers do not take the lane. Publishers take the lifetime gate and actual
current-pointer lease only during admission/final publication, not during
computation. The lane lease is a scheduling mechanism, not a substitute for
the actual pointer lease/ETag fence: after lane loss, a stale holder must pass
all final checks; a successor fences outstanding pointer requests before
choosing its base. It is safe for stale work to lose a CAS, never to rebase.

This deliberately serializes catalog-changing transaction execution in v1 to
give bounded rewrites an uncontended turn. It delays ACL and ownership updates;
cap the reservation to the deployment's revocation/failover latency budget.
Recovery may wait for expiry but cannot ignore the actual pointer fence.
If a rewrite cannot finish within that budget, reject it before starting,
require a maintenance window/explicitly enlarged operational budget, or defer
the workload; do not claim guaranteed progress. Bounded retries use backoff
and jitter, retaining the same identity with new attempts only after proven
negative outcomes. Continuous failures, contention, GC stalls, unavailable
storage, or owner churn can exhaust the budget and starve work. Measure queue
age, reservation time, abort rate, and rewrite cost; gate supported table size,
mutation frequency, and concurrent admission before production rollout.

#### Reservation handoff and capacity gate

The lifetime registry stores the active reservation's `ticket_id`,
`holder_incarnation`, `lane_lease_id`, `expires_at`, and `hard_deadline`.
Install/renew it only under the lifetime gate while holding the lane lease;
renewal cannot extend the hard deadline. A successor acquires the lane and
then the gate/pointer leases, fences and resolves the old publishing attempt,
and replaces the ticket before pinning its base. Final publication validates
this ticket under the pointer lease. An expired lane holder may not publish
merely because its original base ETag remains current.

Reads execute in parallel; admitted catalog-changing executions serialize from
base selection through resolution or fenced handoff after reservation expiry.
Admission rejects overload with a bounded retry hint instead of an unbounded
queue. Capacity tests must measure the one-lane service rate, worst-case
rewrite/GC duration, storage throttling, and retained control-history growth.
Offered sustained write load must stay below measured lane capacity with
operational headroom; adding table owners cannot increase pointer parallelism.
No fixed throughput or starvation-free guarantee exists without these bounds.

- Reads benefit from Iceberg metadata pruning and DuckDB Parquet pushdown.
- Joins may spill to local disk and are bounded by configured local capacity.
- Full-table copy-on-write mutations have high write amplification.
- Cascades can rewrite multiple full tables; include the entire closure's scan,
  staging, index, and validation costs in admission and lane-duration bounds.
- The global pointer is a single conflict domain; upload, admission, lease,
  and resolution costs determine commit latency, not just the pointer CAS.
- Caching immutable metadata is safe, but the current pointer must be refreshed
  at every transaction begin and commit decision.

### Read-registration and cache capacity

Active-active reads means parallel execution on multiple instances, not
unbounded linear scaling of admission. V1 has one inline lifetime registry
and exclusive gate. Every reader admission, renewal, and release performs a
serialized registry transition; the registry-size quota also caps total live
registrations/cursors cluster-wide. Adding instances does not remove either
limit. Writes, GC, and unresolved lifetimes consume the same capacity. Every
[`ReadRoot.Borrow`](#read-roots-and-borrows), including the one that each
public cache hit makes, durably renews its registration and is one such
transition, so a cache hit saves object I/O but no gate transition.

Measure sustainable gate-transition capacity at the supported registry sizes,
Blob latency/throttling, and GC/publisher load. Admission configuration must
reserve renewal/shutdown headroom, for example:

```text
admissions/sec + releases/sec + live_registrations/renewal_interval
  + control_transitions/sec < measured_gate_capacity * safe_utilization
```

This is a measured operating envelope, not a lease-fairness proof. Bound cluster
registration count and registry bytes, reserve local workers for renewals,
reject overload before consuming the renewal margin, and account for worst-case
paired sections. An otherwise healthy reader may still expire during sustained
gate contention; report `CursorExpired` on its live issuer, never silently
resume or weaken GC protection.

Measure cold/warm cache hit rates, singleflight coalescing, native DuckDB Blob
traffic, index/scan fallback, and constraint/cascade amplification separately.
Caches reduce immutable data I/O, not mandatory control transitions. Registry
sharding is a future protocol change requiring a proven cross-shard GC/admission
fence; it is not an implicit scalability promise in v1.

## Compatibility

Each table remains a valid Iceberg table. A third-party reader can read a table
when given the metadata location from an Iceflow catalog snapshot, provided a
registered lifetime or independent no-GC export protects its object closure.

Catalog discovery, multi-table atomicity, enforced constraints/cascades,
auxiliary indexes, transaction idempotency, and global history are
Iceflow-specific. External readers do not enforce these constraints; third-party
writes can violate them and remain unsupported. Iceflow does not write `version-hint.text` as an
authoritative pointer and does not support third-party writers.

The custom catalog format is versioned independently of the Iceberg table
format. Unknown catalog versions fail closed with a permanent unsupported-format
error.

## Implementation Sequence

### Blocking preimplementation acceptance gates

These spikes precede dependent implementation despite the sequence below.
Record pinned versions and executable conformance results; an unsupported
combination blocks the feature rather than silently weakening the contract.

1. Pin DuckDB core, matching Azure/Iceberg extensions and their artifact
   digests, the Go binding, iceberg-go, and emitted Iceberg format version.
   Test exact metadata-path reads across optional-column addition, field-ID
   rename/drop/reordering, legal type widening, defaults/nulls, nested fields
   and partition evolution where supported, and full copy-on-write output.
   Compare old/new snapshots with an independent pinned Iceberg reader.
   Include data-and-schema restore followed by new writes/evolution, monotonic
   allocators, fresh schema IDs for changed advisory identifier mappings, and
   metadata-only snapshot expiration with library deletion disabled. The chosen
   APIs must preserve identifier registries and permit safe file reuse;
   unsupported combinations block these operations.
   Gate unsupported evolution/types and case-colliding field mappings rather
   than assuming name-based Parquet mapping preserves Iceberg field IDs.
2. Through the real Go binding (not only DuckDB CLI), test prepared/bound
   parameters for `iceberg_scan(?)` exact metadata paths and every allowed
   expression/type, streaming/backpressure across cursor fetches, cancellation,
   per-cursor database isolation, extension initialization, and cleanup.
   Verify hostile path/value strings stay data. If table-function
   binding is unsupported, block that binding/version; no interpolated SQL or
   `safe.NewUnsafe` fallback is permitted.
3. On real flat-namespace and HNS accounts using primary endpoints, verify
   strong GET/list visibility, raw UTF-8 file-name order across listing pages
   (including nested names, punctuation and supplementary characters), conditional immutable creates, ETag CAS,
   finite leases and delayed requests after lease expiry, one-shot acquisition
   under retry/authentication/transport failures, SDK retry ambiguity,
   and conditional deletion. Disable secondary/stale-cache reads for control
   decisions. Test managed identity and least-privilege read/write/delete/lease
   permissions, HNS ACL interaction, soft delete/versioning, immutability/legal
   holds, and lifecycle policies. External lifecycle deletion of protected
   prefixes is prohibited; retained versions are not implicit transaction
   evidence. Denied cleanup may leak storage but must not weaken safety.
   Recovery across asynchronous replication/account failover is outside this
   strong-consistency contract and requires stopped writes and explicit
   operator reconciliation before reopening.
4. Reserve one instance-wide disk budget covering DuckDB spill, Parquet/SSTable
   staging, cascade worklists/private deltas, shared caches, buffered results,
   upload retries, and Dragonboat WAL/snapshots plus safety headroom. Require
   `sum(active reservations) + fixed overhead + headroom <= usable quota`.
   Per-engine `max_temp_directory_size` covers spill only. Estimate/bound
   rewrite output, enforce measured hard caps, and include query/upload
   concurrency in admission. Test simultaneous spill plus staging, full disk,
   cancellation, crash cleanup, and Raft progress under pressure; a request
   exceeding its reservation fails safely before publication. Only the
   in-memory [accounting core](#disk-reservation-ledger), the
   logical-byte [staging file owner](#staging-file-owner), its
   [staging scope](#staging-scope-ownership) and an unwired, read-only
   [filesystem space observation](#filesystem-space-observation) exist; this
   gate remains open.
5. Model-test all eight suites in Testing Strategy: admission versus GC sealing,
   expired readers, late uploads/deletes, commit before/after lease expiry,
   SDK success-then-412, duplicate keys, missing evidence, revoked restore ACLs,
   competing authorized
   generations, stale quorum revival, and long rewrite admission. Assert all
   lifetime, single-publication, monotonic-ancestry, serializability, constraint,
   index/scan equivalence, cache-isolation, and fencing invariants.
6. Freeze the v1 protobuf schemas, normalization, and hash projections before
   persistence/API implementation. Verify CPB1 and raw-object hash conformance
   against the documented fixtures and independent encoders, including full
   64-bit values, literal bits, Unicode, field presence, and set/operation order.
7. Prove typed constraint equality/null semantics against the pinned engine and
   full-scan oracle, including width-exact indexes, promotions, cycles/cascades,
   deferral, and restore. Pin the SSTable format/comparator and complete-build
   protocol before enabling indexes. Verify singleflight cancellation/lifetime
   handoff, immutable handles, cache accounting, and cold-cache recovery.
   Separately gate any integration of DuckDB-native Parquet I/O with the shared
   cache; metadata/index cache results do not prove that integration works.
8. Measure the single lifetime gate and inline registry at the intended global
   reader/cursor counts, including admission/renewal/release, GC pauses, and
   concurrent publisher load. Set cluster quotas and renewal headroom from those
   results; adding nodes must not be mistaken for increased gate capacity.
9. Complete the Go framework's supported-feature inventory and typed Iceflow
   adapter before enabling corresponding APIs. Pass every applicable pinned
   PostgreSQL case/permutation plus Iceflow-specific isolation and Blob-failure
   scenarios. Unknown/unported cases and missing production-path evidence block
   release; reference-only runner results do not satisfy this gate.
10. Pin the service Go/base toolchain, value generators, and any selected
    concurrency-pattern module. Verify their actual APIs and generated output
    against the design rather than assuming a local skill matches an existing
    module pin. In particular, prove result-aware channel cancellation/closure
    semantics, deep immutable ownership, and explicit generated-type wire
    conversion. The conformance module's older boolean `chans.Get` API is not
    sufficient for the service channel contract.

### Implementation milestones

Dependent work begins only after its gates pass. Publication and reader
lifetime safety precede data-serving features; destructive maintenance comes
later but cannot be bolted onto an unregistered read/write protocol.
Milestones are implementation steps, not independently releasable mutation
APIs. Keep writes disabled until the applicable enforcement, effective-set,
receipt, ownership, and publication paths pass their end-to-end gates.

1. Apply the Go methodology decisions in PLAN.md and scaffold the service with
   generated context/errors packages and registered initialization/shutdown.
2. Define the one-proto-per-directory APIs and generate them with `bufme`.
3. Define typed identifiers, catalog values, protobuf/CPB1 hash projections,
   ACLs, capability grants, constraints/index descriptors, ownership values,
   and error taxonomy. Generate immutable values, compound identities, closed
   variants, and enum methods with explicit wire conversion and ownership checks.
4. Implement provider routing, Entra authentication, deployment admin policy,
   and catalog-backed data/capability authorization.
5. Implement and test Blob conditional operations, finite leases, trusted time
   bounds, and retry instrumentation.
6. Implement catalog/control encoding, current-pointer reads, lifetime
   registration, tombstone checks, and bounded publication-lane admission.
7. Implement durable identity/intents/receipts/proposals, paired-lease CAS,
   permanent ancestry, four-outcome resolution, and exact result lookup.
8. Integrate Dragonboat membership, assignments, authorized generation
   recovery, incarnation fencing, and post-CAS activation.
9. Integrate iceberg-go create/load/append operations.
10. Integrate the gate-approved DuckDB binding and exact-metadata reads.
11. Implement read-only queries and joins, live open/fetch/close cursors, and
    the server-streaming convenience API.
12. Implement append from controlled query output.
13. Implement full-table update, delete, and merge using persisted key definitions.
14. Implement scan-based integrity enforcement, typed constraint DDL/deferral,
    effective dependency expansion, and authorized same-owner cascades before
    exposing writes; implicit Iceberg-required fields are enforced too.
15. Integrate immutable indexes, singleflight, and versioned write-through
    cache under the same publication/lifetime protocol; retain scan enforcement.
16. Implement ordered same-owner multi-table overlays, common transaction
    publication, and data-and-schema restore preserving current constraints,
    grants, and allocation high-water marks with fresh metadata.
17. Implement metadata-only snapshot expiration, data/index/result retention,
    sealed cleanup and recovery, and compaction; retain permanent evidence.
18. Run `base-review`, interoperability tests, fault injection, and real Azure
    concurrency tests, with complete upstream conformance and production-path
    ACID evidence, before the first release.

## Deferred Decisions

- Exact Go DuckDB binding.
- Nested Iceberg namespaces.
- Safe untrusted-SQL support.
- Automatic conflict rebase for append-only transactions.
- Candidate-file copy-on-write optimization.
- Equality and positional deletes.
- Deletion vectors.
- Standard Iceberg REST catalog compatibility.
- Entra group-based table grants.
- Cross-owner distributed transactions.
- Ownership-affinity groups.
