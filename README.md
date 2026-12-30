# Iceflow

Iceflow is a Go service under development for SQL analytics and transactional
Iceberg tables backed by Azure Blob Storage. You can run read-only queries
locally today. There is no production writable database or automatic catalog
initializer.

**Project status (2026-12-30):** all eight [delivery phases](PLAN.md#delivery-status) have offline
test evidence, but none is complete. The local query demo, the [offline write and recovery drill](#exercise-a-one-table-write-and-recovery-offline),
and the [catalog-only daemon](#run-the-catalog-only-daemon) serve different purposes; none enables
production writes. See the [working-tree checkpoint](CHECKPOINT.md#where-work-stopped) to resume development.

## Run a query locally

From the repository root, with Go 1.27.5 or newer and a C compiler:

```sh
make demo-projection
```

This starts a disposable DuckDB and prints a typed batch containing the integer
`42`. It requires neither Azure credentials nor a catalog.

To exercise the service rather than just the engine, run:

```sh
make demo-flat-query
```

The demo creates a disposable `sales.items` Iceberg table, starts a loopback
TLS endpoint, and runs `iceflowctl` against it. The result is `surviving_id=2`:
the file containing `1` was removed in a later snapshot. The response includes
the transaction ID, attempt number, read-complete snapshot and typed row.
The endpoint and fixture storage are discarded when the command exits.

`demo-flat-query` uses the Go seed generator; no Python is needed. The
similarly named `smoke-flat-query` is a separate interoperability test: it
runs an independent PyIceberg/PyArrow writer. Skip that target for Go-only
local runs.

Provide your own protobuf-text `QueryPlan`, or try a global count:

```sh
ICEFLOW_DEMO_PLAN=examples/count-items.textproto make demo-flat-query
```

The example returns `live_rows=1` and `different_ids=1`. Plans use field ID
`1` or its current name `item_id`; they are not raw SQL. This demo uses actual
DuckDB, Iceberg/Parquet files, catalog registrations and grant checks, but
fixture storage and credentials. It does not require DuckDB extensions.

`examples/range-items.textproto` filters for positive IDs, then returns
`smallest_id=2` and `largest_id=2`. Integer comparisons require matching
widths. `MIN` and `MAX` preserve that width and return NULL, not zero, when
there is no non-NULL input.
`examples/max-item-or-zero.textproto` explicitly requests zero instead:
`COALESCE(MAX(item_id), 0)` returns `2` on the demo seed and `0` on an empty table.
`examples/double-items.textproto` multiplies each `item_id` by an `INT64` two;
the seed returns `double_id=4`. Integer arithmetic does not widen or wrap on overflow.
To return a marker only when the table contains rows, use
`ICEFLOW_DEMO_PLAN=examples/nonempty-items.textproto make demo-flat-query`.
Its only aggregate is in `HAVING`: the demo returns one `has_items=true` row;
an empty table returns the same Boolean column with no rows, not a `false` row.

The table demo scans one table before applying the query. A filter or `COUNT(*)`
does not let a larger table through: the scan admits at most 64 object reads,
4 MiB of source bytes and 4,096 rows, and DuckDB accepts at most 4,096 input
cells. The scanner handles flat Boolean, integer, date, string and binary fields in unpartitioned
tables or tables with one non-NULL long identity partition. Removing an entire
data file, as this fixture does, is supported; row-level delete files are not.

## Keep a local query server running

From the repository root, prepare the example once, separately from starting
the server. Seed preparation, serving, and querying need no Python:

```sh
make local-tools
seed="$PWD/.cache/iceflow-local/seed"
.cache/iceflow-local/bin/iceflow-local-seed "$seed"
.cache/iceflow-local/bin/iceflow-local "$seed" "$PWD/.cache/iceflow-local/session"
```

`iceflow-local-seed` uses Iceberg Go and Arrow Go and refuses to overwrite an
existing directory. Use trusted, stable parent directories; the new session
must be outside the seed, including through any symlink. Once built, none
of the three commands needs Go, a test binary or the source checkout. To
relocate a prepared fixture on the same machine, take the **whole seed
directory**, `iceflow-local` and `iceflowctl`. The original CSV and schema
are not needed for serving. Start a new session at the
destination; do not copy an old session's token or endpoint. The server reads the
signed fixture into memory, binds loopback TLS and prints the location of its
private client files. In a **second terminal**, from the repository root:

```sh
session="$PWD/.cache/iceflow-local/session"
ctl() { .cache/iceflow-local/bin/iceflowctl -local-session "$session" "$@"; }
ctl describe sales items
ctl tables sales 10
ctl access sales items
ctl owner sales items
deadline=$(.cache/iceflow-local/bin/iceflowctl deadline 50s)
ctl query my-first-read "$deadline" examples/flat-read.textproto
ctl outcome my-first-read
ctl stream "$( .cache/iceflow-local/bin/iceflowctl deadline 50s )" examples/flat-read.textproto
```

`describe` checks the returned table name, UUID and schema before printing.
It also rejects malformed owner hints, incomplete constraint definitions,
repeated constraint IDs or names, constraints naming missing local fields,
and tables with more than one primary key.
A displayed foreign key is not proof that its parent
exists or that any rows satisfy it.
It rejects missing schemas and repeated field IDs; it does not independently
verify that the reported fields match the stored metadata.
To compare against a saved schema, run `ctl check-schema NAMESPACE TABLE TABLE-UUID SNAPSHOT-ID SCHEMA.textproto`.
To save the comparison input, run `ctl -output SCHEMA.textproto schema NAMESPACE TABLE TABLE-UUID SNAPSHOT-ID`
in a trusted destination directory. This creates a new private file without replacing an existing one.
Omit `-output` to print the schema to stdout. Keep the table UUID and snapshot ID alongside it: the schema alone
contains neither identity.
The file is a protobuf-text `Schema` (not a `DescribeTableResponse`), limited to 64 KiB. The command
prints the description only if the UUID and full ordered schema match, including nested fields, IDs,
types, requiredness and documentation. It does not compare row data or establish backup completeness.
`tables` lists names and UUIDs only. If any entry includes a schema, constraints
or an owner, the CLI withholds the whole page.
Use `ctl tables-all sales 10` to follow continuations and print one combined response only after the final
page. The command accepts at most 64 pages, 4,096 entries and 4 MiB of encoded replies under one timeout.
Each page sees the catalog and grants at its own read; the combined list is not a snapshot or backup inventory.
If a table's read grant is revoked after its page was read, the combined list can still include it.
Its presence does not establish current access. Conversely, if an unread table is renamed to sort before the
last name already returned, the listing can miss it even if its UUID and your read grant never changed.
If that last name is rebound to another table, restarting can return the same names but different UUIDs.
For a recovery drill, `ctl check-tables sales items "$ITEMS_UUID"` prints the listing only if the collected
pages contain just that name and UUID. Even after matching `items`, it follows any continuation: an empty
final page confirms the match, while an additional table rules it out. Supply up to 32 name/UUID pairs in any order; `ctl check-tables sales`
expects no visible tables, not that the namespace is physically empty.
For `query`, text output checks the transaction receipt before display. A reply
with rows must contain one valid batch from a completed read. A row-free
pending or expired read receipt is not an empty result table. An unexpired
completed read missing its batch, or a publication outcome returned to this
read-only command, is rejected rather than printed.
`access sales` reports your namespace access; `access sales items` reports
your grants on that table. The CLI withholds replies with an invalid principal,
an unknown permission, or table grants on a namespace response. A displayed
report is an observation, not permission to perform a later operation.
`owner` prints the catalog's routing hint only if it includes a node, replica,
endpoint, canonical process incarnation and generation. For a recovery drill, use
`ctl check-owner sales items GENERATION INCARNATION EPOCH [EXPECTED-ENDPOINT]` with independently recorded values.
Supply the optional endpoint to compare the exact published routing string; the command never dials it.
It prints the unmodified hint only if all three match in one catalog response. Neither command
contacts the reported node or establishes that a write would be admitted.
`ctl ancestor SNAPSHOT-ID 2` returns that snapshot's grandparent. It follows
1 through 64 parent links under one timeout and prints nothing if a link is
unavailable, lacks a valid commit timestamp, or the request goes past genesis.
It checks the timestamp's encoding, not clock accuracy, and does not pin history.
For a recovery drill, `ctl check-lineage HEAD-ID PARENT-ID [OLDER-ID ...]`
compares independently recorded IDs starting at the current head. It prints
the oldest requested snapshot only after every link matches and is readable.
If the reported sequence is too small to reach the requested depth, the CLI
stops without fetching another parent. A canceled inspection returns no link.

For demand-driven `stream` projections, start `iceflow-local` with
`-windowed-stream` before the seed and session paths. Each page projects
at most 64 input rows after the previous send returns. The scanner plans
the manifests first and fetches each complete Parquet file through the
verified cache. It decodes one physical row group at a time; a group boundary
can shorten a page. The 64 KiB stream budget counts encoded page replies
including their repeated schemas. This mode accepts row-local projections
(columns, literals and supported scalar expressions):
use `query`, or omit the flag, for aggregate or ordered projections.

`-local-session` reads the server's private files and dials only `127.0.0.1`
directly, without DNS or a proxy. Do not combine it with endpoint or TLS flags.
`deadline 50s` only formats a timestamp using the client's clock; the server
still enforces its own lifetime limit. Save that timestamp if referring to
the same request again. Use a fresh key and deadline for each new query. `outcome` returns the receipt,
not the rows. To compare it with a receipt you saved, use `ctl outcome KEY TRANSACTION-ID ATTEMPT`;
the CLI prints nothing if either ID differs. This checks the current reply, not an earlier attempt's history.
For a saved write receipt, `ctl check-commit KEY TRANSACTION-ID ATTEMPT SNAPSHOT-ID SEQUENCE`
prints the receipt only if that exact publication committed. A completed read does not qualify.
For a saved read receipt, `ctl check-read KEY TRANSACTION-ID ATTEMPT SNAPSHOT-ID` checks the completed
read at that snapshot, even if its rows have expired. Neither command requests rows or reruns the query.
For a saved definitive noncommit, `ctl check-noncommit KEY TRANSACTION-ID ATTEMPT ERROR_KIND_NAME`
also matches the reason (for example, `ERROR_KIND_CANCELED`). An indeterminate outcome, a lookup
failure, or a different reason prints no receipt. The command never retries the write.
For a saved conflict, use `ctl check-conflict KEY TRANSACTION-ID ATTEMPT CONFLICT-SNAPSHOT-ID`.
Give it the head recorded when the attempt was fenced, not today's catalog head.
A competing head alone does not confirm a conflict while the attempt is still prepared.
`stream` takes no idempotency key and creates no receipt. It
writes one `ExecuteQueryResponse` text protobuf per line by default, up to 64 rows per
page in the local server. For CSV with one header across all pages, run
`ctl -format csv stream "$deadline" examples/flat-read.textproto`. A successful
empty stream writes just its header. To read a particular retained snapshot, append
its ID after the plan path: `ctl stream "$deadline" examples/flat-read.textproto "$snapshot_id"`.
To request at most one row and 4096 encoded bytes per fetch reply, use
`ctl -page-limit 1:4096 stream "$deadline" examples/flat-read.textproto`. The server may use smaller pages.
These limits do not include transport framing or cap the total export size.
The server still checks current grants, and the CLI refuses a page naming another snapshot.
Check the exit status: earlier pages can be printed
before a later error. Ctrl-C in the first terminal shuts down both listeners and removes
the client files. The input seed is unchanged; every run starts with a fresh
credential and **loses all registrations and receipts when the process exits**.
Two servers may read the same seed using different new session directories.
They do not form a cluster or share credentials or receipts. Use `outcome`
against the same running session that accepted the query.
The process generates a TLS certificate valid for 24 hours and does not
rotate it. To resume new connections after expiry, restart from the seed
and use the new session; this does not restore earlier receipts.
This standalone developer tool does not use Azure, accept deployment credentials,
or make any writes outside its private session directory during serving.

### Query your own CSV

To replace the sample rows, prepare a **new** seed with a local CSV and its
explicit `Schema` protobuf text. For example, from the repository root:

```sh
.cache/iceflow-local/bin/iceflow-local-seed "$PWD/.cache/iceflow-local/import" \
  "$PWD/examples/items.csv" "$PWD/examples/items.schema.textproto"
.cache/iceflow-local/bin/iceflow-local "$PWD/.cache/iceflow-local/import" "$PWD/.cache/iceflow-local/session"
```

Use the same `ctl` function and a fresh deadline in the other terminal:
`ctl query my-import "$deadline" examples/imported-items.textproto`. This
example returns five rows, including two with ID `42`, an empty string, a NULL,
and `9007199254740993` as an exact 64-bit integer.
Quoted CSV fields preserve embedded LF and CRLF, including when both occur
in the same field. Records may end in LF or CRLF, and the final record needs
no terminator. A lone CR at end of file is refused rather than silently
discarded; quote a final text field if its value ends in CR.

On this seed, `ctl -format csv query compare-counts "$deadline" examples/count-comparisons.textproto`
returns `5,5,4`: all five rows contribute when comparing two `IS NULL` results, whether the
comparison is true or false. Comparing one of those results to `active` skips the row where
`active` is NULL. A header-only import returns `0,0,0`.

To try a bounded two-table join, prepare both CSVs in one fresh seed. The first
pair defines `sales.items`, the second `sales.orders`. Start the local server with
`-joined-reads`; joins are disabled by default.

```sh
.cache/iceflow-local/bin/iceflow-local-seed "$PWD/.cache/iceflow-local/pair" \
  "$PWD/examples/items.csv" "$PWD/examples/items.schema.textproto" \
  "$PWD/examples/orders.csv" "$PWD/examples/orders.schema.textproto"
.cache/iceflow-local/bin/iceflow-local -joined-reads \
  "$PWD/.cache/iceflow-local/pair" "$PWD/.cache/iceflow-local/session"
```

In the other terminal, `ctl -format csv query orders-with-labels "$deadline"
examples/join-items-orders.textproto` returns two matches for order `42` and
one NULL-extended row for unmatched order `99`. Both tables are read from the
same catalog snapshot; the query does not change the seed.

`examples/distinct-labels.textproto` projects distinct labels from the same
table. With a fresh key and deadline it returns four rows in order: NULL,
empty text, literal `\N` and `blue`. Ordering a DISTINCT result is supported
only for fields projected directly, by name or stable field ID.
`examples/group-labels.textproto` adds a count, minimum ID and maximum ID
for each label. The `blue` group contains two rows, from `42` through
`9007199254740993`; a header-only import returns no groups.

For just the rows, use `ctl -format csv query export-1 "$deadline" examples/group-labels.textproto`.
CSV includes a header even for zero rows and preserves duplicate labels,
64-bit integers and the NULL/backslash convention below. Decimal results use
their declared scale without rounding (for example, `-0.001` or `12.3400`).
The offline seed importer accepts the same decimal spelling: for `decimal(5,2)`,
use `12.30`, not `12.3`, `12.300`, or `1.23e1`. It never rounds. Seed with
`examples/decimals.csv` and `examples/decimals.schema.textproto`, then use
`ctl describe sales items` to inspect the precision and scale. Stream
`examples/imported-decimals.textproto` to read the values at their original
scale. For a whole-table query, a direct field projection can also return
distinct decimal tuples and sort by decimal columns with explicit direction
and NULL placement. With DISTINCT, sort keys must be projected. LIMIT and OFFSET
apply after that whole-table sort, not per cursor window. Decimal arithmetic
and filters remain unsupported. Finite float32 and
float64 results use decimal text that round-trips at their original width,
including `-0`; nonfinite values are refused. To import the float example,
substitute `examples/floats.csv` and `examples/floats.schema.textproto`
in the seed command above, then stream `examples/imported-floats.textproto`.
It projects the two field IDs in reverse order, preserving subnormals, negative
zeros and NULLs. Run `ctl -format csv stream "$deadline" examples/float-presence.textproto`
to see which fields are missing: `single_missing` and `wide_present` test each
field independently, and `both_present` is true only when neither field is NULL. Whole-table queries may filter on a direct field's nullness
and count finite floats; streams cannot filter. Run `ctl -format csv query mixed "$deadline" examples/float-mixed-null-count.textproto`
to count the two rows with exactly one missing float. Floats are not sort or grouping keys.
To see the width and sign preserved for two literals
projected over the sample table, run
`ctl -format csv stream "$deadline" examples/float-items.textproto`; its data row is `0.1,-0`.
CSV renders UUID results as lowercase hyphenated text and fixed-width binary as
`\x` followed by two lowercase hex digits per byte. To import fixed binary
alongside a UUID, use `examples/fixed.csv` and `examples/fixed.schema.textproto`
with the seed command, then stream `examples/imported-fixed.textproto`.
The fixed field requires exactly 16 hex pairs in this example; `\N` remains NULL.
`ctl -format csv query fixed-page "$deadline" examples/fixed-page.textproto`
sorts the distinct byte strings and skips the first (NULL) row. Both non-NULL
values retain their 16-byte width, including leading zero bytes.
Use `ctl -format csv query fixed-extrema "$deadline" examples/fixed-extrema.textproto`
to return both bounds in one row. MIN and MAX ignore NULL and compare the bytes,
not their UUID interpretation.
`ctl -format csv stream "$deadline" examples/uuid-items.textproto` projects a
native UUID literal and a UUID-typed NULL over the sample table.
For timestamp results, CSV preserves six fractional digits: the microsecond before
the epoch is `1969-12-31T23:59:59.999999` for TIMESTAMP and
`1969-12-31T23:59:59.999999Z` for TIMESTAMPTZ. Years outside 0001–9999
are refused. `ctl -format csv query ts-1 "$deadline" examples/timestamp-items.textproto`
projects both literals and a typed NULL.
CSV omits the receipt;
`ctl outcome export-1` retrieves that separately. The default format prints the complete protobuf text response.

To save a single completed query result as Parquet, use a fresh query key:

```sh
ctl -format parquet -output groups.parquet query parquet-1 "$deadline" examples/group-labels.textproto
```

For a cursor read without a durable query key, use `ctl -format parquet stream "$deadline" PLAN`.
The client combines the pages into one file only after the stream ends successfully.
Every page must name the same snapshot and retain the same ordered columns and
types. The row and byte limits apply across accepted pages, counting repeated schemas.

Use `-output PATH` with either CSV or Parquet to publish a **new** file in a
directory you trust. The CLI closes its private temporary file before linking it
at `PATH`; an existing file is never replaced, even if it appears mid-query.
The filesystem must support hard links. Check the exit status: a cleanup error
after publication can leave the completed file, and a process crash can leave a
temporary file. This is not a crash-durable export. Without `-output`, the CLI
writes to stdout; shell redirection can create or truncate a file before the CLI runs.
Parquet export accepts Boolean, int32, int64, float32, float64, string, binary,
date, time, timestamp, timestamptz, UUID, fixed binary and decimal columns.
UUID keeps its Parquet logical type. Fixed binary is limited to 4 KiB per
field and 4 MiB across fixed binary cells, counting NULL slots. Decimal precision and
scale are preserved up to 38 digits. Dates use Unix epoch days; times and
timestamps use microseconds. Only timestamptz is UTC-adjusted. Export works
with distinct nonempty labels. Use query aliases for repeated names. It accepts
up to 64 columns, 4096 rows and 4 MiB of encoded batch data, and emits at most
8 MiB. `examples/binary-result.textproto` projects the surviving ID alongside
raw bytes, empty binary and NULL. This is a local result file, not an Iceberg
table or server-side export.
With `-local-session`, a dash in place of the plan path reads protobuf text
from stdin, for example:

```sh
deadline=$(.cache/iceflow-local/bin/iceflowctl deadline 50s)
ctl -format csv query piped-read "$deadline" - < examples/group-labels.textproto
```

File and piped plans share a 64 KiB limit. A plan path (including a symbolic
link) must open a regular file; on Unix a named FIFO is refused without
waiting for a writer. Endpoint mode reserves stdin for the bearer token and
requires a plan file. For either kind of stdin input, cancellation stops
the next read and discards bytes returned after cancellation. It does not
interrupt a read already blocked waiting for the producer.
If a query exceeds the local server's 64 KiB result limit, the CSV command
fails without printing a header or partial rows. Look up its key with
`ctl outcome` to inspect the recorded failure; use a fresh key for a smaller query.
`examples/repeated-labels.textproto` uses `HAVING COUNT(*) > 1`; the sample
produces only `blue,2`.
`examples/top-labels.textproto` orders groups by decreasing count, breaks
ties by label with NULL first, and returns two groups.
`examples/totals-by-label.textproto` sums the `INT32` units as an exact `INT64`:
the `blue` group totals `4294967294`, while the all-NULL group has a NULL total.
`examples/display-totals.textproto` groups by the original label and ranks
groups by `COALESCE(SUM(units), 0)` in descending order. The NULL label
prints as `(unlabeled)` with total `0`, after the empty label's `100` and
before the negative total `-20`.
`examples/positive-total.textproto` counts the whole table only when
`SUM(units) > 0`. It returns `5` for the sample and no row for a header-only
import: an empty sum is NULL, so the `HAVING` predicate is not true.
`examples/default-labels.textproto` uses `COALESCE` to replace just the SQL
NULL label with `(unlabeled)`. The empty string stays empty.

Use absolute paths to nonempty regular files in trusted directories; the seed
reader does not follow a final symlink. The CSV limit is 256 KiB and the schema
limit is 32 KiB. The UTF-8 CSV header must
match the declared column names and order. Use schema ID zero (or omit it),
field IDs `1` through `N`, and fields without documentation. Supported types are
Boolean, int32, int64, float32, float64, decimal, date, time, timestamp,
timestamptz, UUID, string, variable binary and fixed binary.
Booleans use exactly `true` or `false`. DATE input and CSV output use
`YYYY-MM-DD` in years 0001 through 9999, the same range supported for native query projections.
For a date example, seed with `examples/dates.csv` and `examples/dates.schema.textproto`.
Timestamp inputs require the exact CSV export spelling above. On this seed,
`examples/timestamp-range.textproto` filters at the UTC epoch and returns a
wall-time minimum, UTC maximum and count.
The same seed includes UUIDs. Use `examples/uuid-range.textproto` to compare them and return
their minimum and maximum. UUID input requires lowercase hyphenated text; a zero UUID is a value, not NULL.
`ctl -format csv query dates "$deadline" examples/date-range.textproto` selects dates through
2000-02-29 inclusive and returns `1969-12-31,2000-02-29,3` under `first,last,count`.
`ctl -format csv stream "$deadline" examples/date-page.textproto` returns the first four dates
in ascending order with NULL first: `\N`, `1969-12-31`, `1970-01-01`, and `2000-02-29`.
TIME uses `HH:MM:SS.ffffff` without a zone. On the same seed,
`ctl -format csv query clocks "$deadline" examples/time-range.textproto` returns
`01:02:03.000005,23:59:59.999999,2`.
`\N` is NULL and is refused for a required field. For `BINARY`, use `\x`
followed by hexadecimal pairs (`\xff00` is two bytes; `\x` is empty). Double an
initial backslash in string data: `\\N` means the literal two characters
`\N`. Empty text stays empty. Quoted commas and newlines are supported;
blank physical lines between records are ignored. The limits are 256 KiB of
CSV, 32 KiB of schema, 64 columns and 4,096 data cells. Header-only CSV
creates an empty table with its declared schema. Only the seed preparer
opens the CSV; the server reads the resulting Iceberg table.

To export all four sample fields and import the rows into a **different**
local fixture, use the original schema and a new destination:

```sh
deadline=$(.cache/iceflow-local/bin/iceflowctl deadline 50s)
ctl -format csv -output "$PWD/.cache/iceflow-local/export.csv" query export-all \
  "$deadline" examples/export-items.textproto &&
  .cache/iceflow-local/bin/iceflow-local-seed "$PWD/.cache/iceflow-local/reimport" \
    "$PWD/.cache/iceflow-local/export.csv" "$PWD/examples/items.schema.textproto"
```

The `&&` prevents importing an empty file after a failed query. This transfers
values, not table identity, Iceberg history, permissions or transaction receipts.

## Exercise a one-table write and recovery offline

Run `make smoke-write-recovery` from the repository root with the Go toolchain
and a C compiler. It runs a native DELETE against a disposable two-row Iceberg
table and injects faults at publication using an in-memory Blob fixture. No
Azure credentials, account, or running daemon are needed.

| What happens to the pointer write | What the drill requires |
| --- | --- |
| Installed, reply lost | A fresh store proves the commit and reads only the surviving row. |
| Dropped, reply lost | The missing reply is not proof of an abort. A cold resolver must fence the attempt before reporting it uncommitted. |
| Held, then delivered under the original unexpired lease | The original conditional write can still commit after the caller received an indeterminate outcome. |
| Held until after fencing and publication of a different snapshot at the proposed sequence | The original write receives a precondition failure without changing the successor's ETag or bytes. Separate read-only processes report the same uncommitted outcome before and after delivery, and both original rows remain. |

A separate case delivers a previously dispatched receipt after fencing. The receipt can be read,
but its arrival does not revive the writer or publish the DELETE.

These are real native files and separate verification processes, but the
storage responses, clock, credentials and write authority are fixtures.
Passing does not enable writes in the daemon or demonstrate Azure failover.

## Run the catalog-only daemon

`go run ./cmd/iceflowd -catalog-only -config /path/to/manifest.pb` serves an
**existing signed catalog** using its deployment configuration, TLS material
and Azure credentials. It does not seed a catalog or execute table queries.
By default, publication outcome lookup requires a terminal record. Add
`-observe-head-commit` to let the owner of an idempotency key confirm a
still-committing publication when its exact proposal is the authenticated
current pointer. A refusal is not an abort or permission to replay the write.
See the [daemon and CLI runbook](DESIGN.md#running-the-catalog-only-service)
for the prerequisites and commands, and [PLAN.md](PLAN.md) for the remaining
deployment, write and conformance gates.
For recovery drills, use the [Blob backup and disaster-recovery checklist](DESIGN.md#blob-backup-and-disaster-recovery);
starting the daemon on a copy does not establish that the copy is complete or safe to promote.
