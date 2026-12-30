.PHONY: blueprint build contracts api api-strict test-tools test-errors test-config test-tls test-signatures test-blob test-disk test-staging test-model test-persisted test-catalog test-auth test-transport test-service generate-persisted-fixtures test-wiring test-clients test-conformance test-cluster test-cluster-model test-cluster-runtime test-cache-model test-cache-entry test-cache-flight test-cache-fetch test-cache-budget test-cache-index test-cache-runtime test-cache vet fmt-check generate

blueprint: build vet fmt-check contracts test-tools test-errors test-config test-tls test-signatures test-blob test-disk test-staging test-model test-persisted test-catalog test-auth test-service test-wiring test-query-compile test-clients test-conformance test-cluster test-cluster-model test-cache-model test-cache-entry test-cache-flight test-cache-fetch test-cache-budget test-cache-index test-cache-runtime
blueprint: test-integrity-binding test-index-model

.PHONY: test-cursor-page
.PHONY: test-cursor-projection
test-cursor-projection:
	# Keep other fixtures' CLI builds out of the live 15-second endpoint checks.
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -parallel=1 -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestNative(Cursor(Projection|Request|Window)|(Flat|Group|Window)StreamRPC)$$' github.com/element-of-surprise/iceflow/service/catalog

blueprint: test-cursor-page
test-cursor-page:
	go test -race -count=1 -run '^Test(Manager|PageWindow|BatchCursorPage|WindowDeliveryCancellation|FlatIdle|FlatLifetime)' ./service/query ./service/model
	go test -race -count=1 -run '^TestProtectedPage' ./service/catalog

.PHONY: test-index-model
test-index-model:
	go test -race -count=1 -run '^TestModelIndex' ./service/index

.PHONY: test-index-sstable
blueprint: test-index-sstable
test-index-sstable:
	go test -race -count=1 -run '^(FuzzIndexCountBuild$$|TestIndex(New|FixedKey|SSTable|MultiRunProbe))' ./service/index

.PHONY: test-index-scan
test-index-scan:
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -tags iceflow_duckdb_interop -run '^TestIndex(FixedKey|Temporal|Decimal|Binary|FixedBinary)Scan$$' github.com/element-of-surprise/iceflow/service/index

.PHONY: test-index-baseline
test-index-baseline:
	go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^TestNativeIndexBaseline$$' ./service/catalog
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^Test(Registered(IndexBaseline|RewriteIndex|IndexSet)|Indexed(MergePointer|UpdatePeer|SelfUpdate))$$' github.com/element-of-surprise/iceflow/service/catalog

.PHONY: test-integrity-binding
test-integrity-binding:
	go test -race ./service/integrity

build:
	go build ./...
	go test -c -tags iceflow_azure_probe -o /dev/null ./service/blob
	go test -c -tags iceflow_azure_probe -o /dev/null ./service/catalog
	go test -c -tags iceflow_cluster_runtime -o /dev/null ./service/cluster
	cd service/testing/conformance && CGO_ENABLED=1 go build -o /dev/null .
	cd service/testing/cluster && go test -c -o /dev/null .

contracts:
	go run ./cmd/blueprint -compile-tests

api:
	go run ./cmd/blueprint -json

api-strict:
	go run ./cmd/blueprint -strict-use

test-tools:
	go test ./cmd/blueprint ./cmd/iceflow-scope-probe

.PHONY: test-operator
blueprint: test-operator
test-operator:
	go test -race -count=1 ./internal/input ./internal/decimaltext ./internal/uuidtext ./cmd/iceflowctl ./cmd/iceflowd

test-errors:
	go test ./service/errors

test-config:
	go test ./service/config

test-tls:
	go test -race -count=1 -timeout 300s -run '^TestLoadTLS' ./service/config

test-signatures:
	go test -race -count=1 -timeout 300s -run '^TestLoadSignatures' ./service/config
	go test -race -count=1 -timeout 300s ./service/catalog/signature

test-blob:
	go test ./service/blob ./service/internal/blobname

test-disk:
	go test -race ./service/internal/disk

test-staging:
	go test -race ./service/internal/disk ./service/internal/staging

test-model:
	go test ./internal/catalogname ./service/model

test-persisted:
	go test ./service/catalog -run '^(TestPersisted|TestResultPayload)'

test-catalog:
	go test -race ./service/catalog
	go test -race -tags iceflow_azure_probe -run '^TestPoolProbe' ./service/catalog
	go test -race ./service/tableio

test-auth:
	go test -race ./service/auth/... ./service/authorize ./service/transport

test-transport:
	go test -race -count=1 -timeout 300s ./service/transport

test-service:
	go test -race -count=1 -timeout 300s ./service

generate-persisted-fixtures:
	go test ./service/catalog -run '^TestPersistedFixtures$$' -update-persisted -count=1

test-wiring:
	go test -race ./service/transaction ./service/maintenance ./service/init

test-clients:
	go test ./client/...

.PHONY: test-query-compile
test-query-compile:
	go test -race ./internal/civildate ./internal/decimalsum ./internal/querybound ./service/query/compile ./service/engine/...

.PHONY: test-duckdb-native
test-duckdb-native:
	cd service/testing/duckdb && CGO_ENABLED=1 go test -mod=readonly -count=1 ./...

.PHONY: demo-projection
demo-projection:
	@cd service/testing/duckdb && CGO_ENABLED=1 go run -mod=readonly ./cmd/project < example.textproto

.PHONY: smoke-native-read
smoke-native-read:
	cd service/testing/duckdb && CGO_ENABLED=1 go test -mod=readonly -count=1 -tags iceflow_duckdb_interop -v -run '^TestNative(DurableRead|ProjectionRPC|DeletePlanPreview|DeleteBeforePrepare|DeleteDeclaration|DeletePrepared|DeleteRenewedPrepare|DeletePublisherDenied|DeletePointerReplyLost|DeletePointerDropped|DeleteLateReceipt|DeleteLatePointer|DeleteOutcomeProcess)$$' github.com/element-of-surprise/iceflow/service/catalog

.PHONY: smoke-write-recovery
smoke-write-recovery:
	cd service/testing/duckdb && CGO_ENABLED=1 go test -mod=readonly -count=1 -tags iceflow_duckdb_interop -v -run '^TestNativeDelete(PointerReplyLost|PointerDropped|LatePointer|LateReceipt|OutcomeProcess)$$' github.com/element-of-surprise/iceflow/service/catalog

.PHONY: smoke-flat-query
# Independent PyIceberg/PyArrow fixture; use demo-flat-query for the Go-only local read.
smoke-flat-query:
	cd service/testing/duckdb && CGO_ENABLED=1 go test -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -v -run '^TestNative(Flat|Joined|Parquet|Schema)RPC$$' github.com/element-of-surprise/iceflow/service/catalog

.PHONY: test-native-local-fixtures
test-native-local-fixtures:
	ICEFLOW_LOCAL_SEED= ICEFLOW_LOCAL_CSV= ICEFLOW_LOCAL_SCHEMA= CGO_ENABLED=1 GOPROXY=off go test -race -mod=readonly -count=1 -tags 'iceflow_local_seed iceflow_iceberg_interop' -run '^TestLocalSeed$$' ./service/catalog
	cd service/testing/duckdb && ICEFLOW_DEMO_PLAN= CGO_ENABLED=1 GOPROXY=off go test -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop iceflow_local_demo' -run '^TestLocalFlatQuery$$' github.com/element-of-surprise/iceflow/service/catalog

.PHONY: test-protected-update
test-protected-update:
	go test -race -count=1 -run '^Test(UpdateWriterRefusal|CascadePairAdmission|PairUpdateAdmission)$$' ./service/catalog
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -parallel=2 -timeout=30m -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^Test(ScanPairUpdatePointer|Pair(Delete|Update|Mixed|QueryAppend|InlineAppend)Pointer|Registered(Update(Build|Cascade|Scan|ScanPeer|Pair|Sequence)|(Append|Delete|Mixed|Indexed)Sequence|QueryAppend|PairUpdates))$$' github.com/element-of-surprise/iceflow/service/catalog
	cd service/testing/duckdb && CGO_ENABLED=1 go test -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestProtected(UpdatePreview|UpdateSequence|PairUpdates(FK)?|PairMixed|PairTiming|PairBytes|SelfUpdate|ChildUpdate|ParentUpdate|CascadeStep|CheckedCascade|CompositeCascade|SiblingCascade|SelfCascade|RecursiveUpdate|FinalSelfUpdate)$$' github.com/element-of-surprise/iceflow/service/catalog

.PHONY: demo-flat-query
demo-flat-query:
	cd service/testing/duckdb && CGO_ENABLED=1 go test -mod=readonly -count=1 -tags iceflow_local_demo -v -run '^TestStandaloneDemo$$' ./cmd/iceflow-local

.PHONY: test-local-delete-observation
test-local-delete-observation:
	cd service/testing/duckdb && CGO_ENABLED=1 GOPROXY=off go test -mod=readonly -count=1 -tags iceflow_local_demo -run '^TestLocalSeedDeleteObservation$$' ./cmd/iceflow-local

.PHONY: local-tools local-seed
.PHONY: smoke-local-server
smoke-local-server:
	go test -race -mod=readonly -count=1 -tags iceflow_local_seed -run '^TestCSVSeed(Binary|Civil|Decimal|Float|Size|Timestamp)?RoundTrip$$' ./cmd/iceflowctl
	go test -race -mod=readonly -count=1 -tags iceflow_local_demo -run '^TestLocal(Objects|Funding)$$' ./service/catalog
	go test -race -mod=readonly -count=1 -timeout 60s -tags iceflow_local_demo -run '^TestLocal(Versions|VersionExhaustion|Reader|Staging|LeaseID|PutProgress|PrefixSnapshot|CanceledLock)$$' ./service/blob
	go test -race -mod=readonly -count=1 -tags iceflow_local_seed -run '^(FuzzSeedRecordEndings|Test(LocalSeedIPC|LocalSeedSchemaBounds|LocalSeedBoolean|LocalSeedBinary|LocalSeedFixed|LocalSeedDate|LocalSeedDecimal|LocalSeedTime|LocalSeedUUID|LocalSeedFloats|LocalSeedLineEndings|LocalSeedRecordEndings|Input|ReadSeedFile|SeedRefusal|SeedHistory|SeedStream|SeedParquetFloatBits|SeedPaddedInteger|SeedFloatExponent|SeedFloatMidpoint|SeedRecordWidth))$$' ./service/tableio ./service/internal/localseed ./service/testing/local-seed
	cd service/testing/duckdb && CGO_ENABLED=1 go test -mod=readonly -count=1 -tags iceflow_local_demo -run '^Test(LocalProcess|CanceledStartup)$$' ./cmd/iceflow-local

.PHONY: local-seed-tool
local-seed-tool:
	mkdir -p .cache/iceflow-local/bin
	go build -mod=readonly -tags iceflow_local_seed -o .cache/iceflow-local/bin/iceflow-local-seed ./service/testing/local-seed

local-tools: local-seed-tool
	mkdir -p .cache/iceflow-local/bin
	go build -mod=readonly -o .cache/iceflow-local/bin/iceflowctl ./cmd/iceflowctl
	cd service/testing/duckdb && CGO_ENABLED=1 go build -mod=readonly -tags iceflow_local_demo -o ../../../.cache/iceflow-local/bin/iceflow-local ./cmd/iceflow-local

local-seed: local-seed-tool
	@test -n "$$ICEFLOW_LOCAL_SEED" || { echo "set ICEFLOW_LOCAL_SEED to a new absolute directory under a trusted parent" >&2; exit 1; }
	@set -- "$$ICEFLOW_LOCAL_SEED"; if test -n "$$ICEFLOW_LOCAL_CSV$$ICEFLOW_LOCAL_SCHEMA"; then set -- "$$@" "$$ICEFLOW_LOCAL_CSV" "$$ICEFLOW_LOCAL_SCHEMA"; fi; .cache/iceflow-local/bin/iceflow-local-seed "$$@"

.PHONY: test-duckdb-iceberg
test-duckdb-iceberg:
	cd service/testing/duckdb && CGO_ENABLED=1 go test -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^Test(Exact|Evolved|Case|Export)MetadataScan$$' .

test-conformance:
	cd service/testing/conformance && CGO_ENABLED=1 go test ./... && CGO_ENABLED=1 go run . verify
	cd service/testing/adapter && CGO_ENABLED=1 go test -mod=readonly ./...

.PHONY: test-adapter-local
test-adapter-local:
	cd service/testing/adapter && CGO_ENABLED=1 go test -mod=readonly -count=1 -tags iceflow_local_demo -run '^TestLocalProjection$$' .

.PHONY: test-pg-restart-reference test-pg-role-reference test-pg-prepared-reference test-pg-notify-reference
test-pg-restart-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(ImmediateRestart|PreparedCascades)$$' .

.PHONY: test-pg-decoding-restart-reference
test-pg-decoding-restart-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceDecoding(Restart|Immediate)$$' .

test-pg-role-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(RoleIsolation|TablePrivileges|MergePrivileges|SchemaAuthorization|GrantCascade)$$' .

test-pg-prepared-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferencePrepared(Isolation|Transactions|TempObjects)$$' .

test-pg-notify-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceNotifyIsolation$$' .

.PHONY: test-pg-stats-reference
test-pg-stats-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceStatsIsolation$$' .

.PHONY: test-pg-serial-skew-reference
test-pg-serial-skew-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(Serializable(Skew|Balances|Relation)|(Skew|Balance|Relation)Controls)$$' .

.PHONY: test-pg-implicit-reference
test-pg-implicit-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceImplicitTransactions$$' .

.PHONY: test-pg-german-locale-reference
test-pg-german-locale-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceGermanLocale$$' .

.PHONY: test-pg-russian-locale-reference
test-pg-russian-locale-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceRussianLocale$$' .

.PHONY: test-pg-character-result-reference
test-pg-character-result-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -parallel=1 -tags iceflow_pg_restart -run '^TestReference(CharacterResults|UnicodeNormalization|NameTranscript|StringsTranscript)$$' .

.PHONY: test-pg-numeric-result-reference
test-pg-numeric-result-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceNumeric(Results|Scales|Upsert)$$' .

.PHONY: test-pg-geometry-reference
test-pg-geometry-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(Box|Circle|Polygon)Transcript$$' .

.PHONY: test-pg-check-enforcement-reference
test-pg-check-enforcement-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceCheckEnforcement$$' .

.PHONY: test-pg-not-null-validation-reference
test-pg-not-null-validation-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceNotNull(Validation|Attachment)$$' .

.PHONY: test-pg-unique-conflict-reference
test-pg-unique-conflict-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(UniqueConflict|PartitionedUnique)$$' .

.PHONY: test-pg-dictionaries-reference
test-pg-dictionaries-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceDictionaryFixtures$$' .

.PHONY: test-pg-typed-tables-reference
test-pg-typed-tables-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceTypedTables$$' .

.PHONY: test-pg-group-dependencies-reference
test-pg-group-dependencies-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceGroupDependencies$$' .

.PHONY: test-pg-fk-actions-reference
test-pg-fk-actions-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceForeign(Actions|Enforcement|Attachment|AttachmentRollback|CloneOwnership|PendingLeaf|SelfPartition|PartitionInheritance|CrossPartition|CascadeMovement)$$' .

.PHONY: test-pg-temp-hierarchy-reference
test-pg-temp-hierarchy-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceTempHierarchy$$' .

.PHONY: test-pg-temp-buffers-reference
test-pg-temp-buffers-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceTempBuffers$$' .

.PHONY: test-pg-nested-savepoints-reference
test-pg-nested-savepoints-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(Nested|Cursor)Savepoints$$' .

.PHONY: test-pg-held-cursor-reference
test-pg-held-cursor-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceHeldCursor$$' .

.PHONY: test-pg-returning-reference
test-pg-returning-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(Alias|ZeroColumn|Qualified|Partition)Returning$$' .

.PHONY: test-pg-partition-update-reference
test-pg-partition-update-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferencePartitionUpdate$$' .

.PHONY: test-pg-positioned-mutation-reference
test-pg-positioned-mutation-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferencePositionedMutation$$' .

.PHONY: test-pg-fk-savepoint-reference
test-pg-fk-savepoint-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceForeignSavepoint$$' .

.PHONY: test-pg-fk-zero-reference
test-pg-fk-zero-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceForeignSignedZero$$' .

.PHONY: test-pg-insert-conflict-reference
test-pg-insert-conflict-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceInsertSelfConflict$$' .

.PHONY: test-pg-copy-dml-reference
test-pg-copy-dml-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceCopyDML$$' .

.PHONY: test-pg-namespace-reference
test-pg-namespace-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceNamespaces$$' .

.PHONY: test-pg-index-visibility-reference
test-pg-index-visibility-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(IndexVisibility|CommandVisibility|VacuumIndexes)$$' .

.PHONY: test-pg-truncate-reference
test-pg-truncate-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReferenceTruncate$$' .

.PHONY: test-pg-timestamp-reference
test-pg-timestamp-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestReference(TimeZoneView|Timestamp(Zone)?Inputs)$$' .

.PHONY: test-private-corpus-reference
test-private-corpus-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -count=1 -tags iceflow_pg_restart -run '^TestPrivate(CorpusReference|CanceledAction|CanceledSetup|CanceledObservation|ReturningEnd|PartialCase|ActionSpelling|IntervalReference|RangeReference|JSONReference)$$' .

.PHONY: test-adapter-reference test-adapter-private-reference
test-adapter-private-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -timeout=20m -count=1 -tags 'iceflow_local_case iceflow_pg_restart' -run '^TestPrivateLocalReadCase$$' .

.PHONY: test-pg-action-boundary
test-pg-action-boundary:
	cd service/testing/conformance && CGO_ENABLED=1 go test -race -count=1 -tags 'iceflow_local_case iceflow_pg_restart' -run '^TestPrivateOracleActionBoundary$$' .

test-adapter-reference:
	cd service/testing/conformance && CGO_ENABLED=1 go test -timeout=20m -count=1 -tags iceflow_local_case -run '^Test(LocalReadCase|OracleSession|OracleTableState|OracleSkew|OracleIsolationCleanup|OracleActionBoundary)$$' .

test-cluster:
	go test -race ./service/cluster

test-cluster-model:
	cd service/testing/cluster && go test -race -count=1 -timeout 300s -run '^TestModel' .

.PHONY: test-cluster-snapshot
blueprint: test-cluster-snapshot
test-cluster-snapshot:
	cd service/testing/cluster && go test -race -count=1 -run '^(TestProbeSnapshot(Encoding|Progress)?|FuzzProbeSnapshot)$$' .

.PHONY: test-iceberg-metadata test-iceberg-manifests test-iceberg-expiration
.PHONY: test-parquet-staging
test-parquet-staging:
	go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^Test(StageParquet(FixedSlots)?|StageFlatParquet|StagePartition|CapturedPartitionLayout|ReadParquet.*|StagedParquetInterop|FlatColumnMetrics(Boolean|NaNs|Truncation)?|ValidateSchema|FlatUserFieldID)$$' ./service/tableio
	go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^Test(ProtectedFlat(Table|Pages|Capacity|Handles|Shutdown)|NativeRecoveryInventory)$$' ./service/catalog

.PHONY: smoke-catalog
smoke-catalog: test-operator
	go test -count=1 -tags iceflow_daemon_smoke -run '^TestCatalogDaemon$$' ./service/config
	go test -v -count=1 -tags iceflow_daemon_smoke -run '^Test(MetadataRPC|CatalogCLI|CatalogCLIHead|CatalogCLINoncommit|CatalogCLIConflict)$$' ./service/catalog

.PHONY: smoke-durable-read
smoke-durable-read:
	go test -race -v -count=1 -run '^Test(DurableReadStore|ReadStatusStore|ReadResultStore|LateReadReceipt|ReadReceiptProcess)$$' ./service/catalog

test-iceberg-metadata:
	cd service/testing/iceberg && go test -mod=readonly -count=1 .
	go test -race -count=1 -run '^Test(ReorderedBindings|Reverse(SchemaRows|FloatPromotion|DecimalPromotion))$$' ./service/integrity
	go test -race -count=1 -run '^TestSchemaWriter$$' ./service/catalog
	go test -race -count=1 -run '^Test(SchemaEditInput|NativeFieldID|AddPrimitive|AddMetadata(Time|Allocation)|RenameMetadata|RenameOverlayUnset|PromoteMetadata|DropMetadata)$$' ./service/tableio
	go test -race -count=1 -tags iceflow_iceberg_interop -run '^TestProtected(SchemaEdit|RenameOverlay|(Drop|Reorder)Metadata)$$' ./service/catalog
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestSchema(Bindings|Pointer)$$' github.com/element-of-surprise/iceflow/service/catalog

.PHONY: test-iceberg-restore
test-iceberg-restore:
	go test -race -mod=readonly -count=1 -run '^Test(PlanRestore|RestoreWriterPin)$$' ./service/catalog
	go test -race -mod=readonly -count=1 -run '^Test(DiscoverRestoreRules|BindRestoreRequest|RestoreIdentifiers|RestoreIdentifierSchema)$$' ./service/integrity
	go test -race -mod=readonly -count=1 -run '^Test(RestoreRegistries|RestoreDefinitionOrder|BuildRestoreMetadata)$$' ./service/tableio
	cd service/testing/iceberg && go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^Test(RestoreSchemaRegistry|EvolvedRestore)$$' .
	go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^TestForward(Data|Evolved)Restore$$' ./service/catalog
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestRestore(Current(Check|FK)|Writer(Rows|Build)|(Evolved)?(Candidate|Pointer)|(Constrained|Peer|ScanPeer)Pointer)$$' github.com/element-of-surprise/iceflow/service/catalog

test-iceberg-expiration:
	cd service/testing/iceberg && go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^Test(MetadataOnlyExpiration|StagedExpirationPolicy)$$' .
	go test -race -mod=readonly -count=1 -run '^TestExpirationCandidates' ./service/tableio
	go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^TestProtectedExpiration$$' ./service/catalog
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestExpiration(Writer|Pointer)$$' github.com/element-of-surprise/iceflow/service/catalog

.PHONY: test-iceberg-compaction
.PHONY: test-iceberg-merge
test-iceberg-merge:
	go test -race -mod=readonly -count=1 -run '^TestMergeWriter$$' ./service/catalog
	go test -race -mod=readonly -count=1 -run '^Test(SelectMerge|ValidatorPlanMerge|BindMergeKey(Allocations)?|MergeSourceKeys|MergeKeyTypes|MergeScanBudget|Merge(Choice|Match)Bounds|CheckMergeSource|FreezeBoundedBatch|FreezeRequest)$$' ./service/integrity ./service/query/compile ./service/engine/duckdb ./service/model
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -run '^Test(MaterializedMergeCandidate|MergeAssignmentImages|MergeExactPayload|Materialized(Unique|ExactKey)|Materialized(Binary|Typed|Composite)MergeKey)$$' .
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^Test(ProtectedMerge(Peer)?|ProtectedUpdatePreview|(Scan)?MergePointer)$$' github.com/element-of-surprise/iceflow/service/catalog

test-iceberg-compaction:
	go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^TestIdentityCompaction$$' ./service/tableio
	go test -race -mod=readonly -count=1 -run '^TestStagePartitions$$' ./service/tableio
	go test -race -mod=readonly -count=1 -run '^TestMaintenanceWriter$$' ./service/catalog
	go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^TestProtectedCompactionInputs$$' ./service/catalog
	cd service/testing/duckdb && CGO_ENABLED=1 go test -race -mod=readonly -count=1 -tags 'iceflow_duckdb_interop iceflow_iceberg_interop' -run '^TestCompaction(Preview|Pointer)$$' github.com/element-of-surprise/iceflow/service/catalog

test-iceberg-manifests:
	go test -race -mod=readonly -count=1 -tags iceflow_iceberg_interop -run '^Test(ManifestSnapshots|ManifestFileSequence|ManifestExpiredOrigins|ManifestFileBudget|ManifestColumnCounts|ManifestEqualityFields|DataTotals|RewriteManifestSchema|OverwriteFileSort|(Typed|Long|Nullable)IdentityScan|TableObjects|Closure(Body|Budget|RootSize|ManifestBudget|DataScope|OriginHistory|RetainedBytes)|FlatScanSchemaWidth|ColumnWatermark|SequenceWatermark|MetadataGrammar|WatermarkSpelling|SnapshotParents)$$' ./service/tableio

test-cache-model:
	go test -race -count=1 -timeout 120s -run '^TestModelCache' ./service/cache

test-cache-entry:
	go test -race -count=1 -timeout 120s -run '^(TestNewEntry|TestEntryAcquire|TestEntryRead|TestEntryEvict|TestEntryConcurrent)$$' ./service/cache

test-cache-flight:
	go test -race -count=1 -timeout 120s -run '^(TestFlightKey|TestFlightCancel|TestFlightCapacity|TestFlightRecovery|TestFlightShutdown)$$' ./service/cache

test-cache-fetch:
	go test -race -count=1 -timeout 120s -run '^TestFetch$$' ./service/cache

test-cache-budget:
	go test -race -count=1 -timeout 120s -run '^TestBudget' ./service/cache

test-cache-index:
	go test -race -count=1 -timeout 120s -run '^TestIndex' ./service/cache

test-cache-runtime:
	go test -race -count=1 -timeout 300s -run '^(TestProtect|TestReadRoot.*|TestCacheRuntime.*)$$' ./service/catalog
	go test -race -count=1 -timeout 300s -run '^(TestNew|TestCache.*)$$' ./service/cache

test-cache:
	go test -race -count=1 -timeout 300s ./service/cache

test-cluster-runtime:
	CGO_ENABLED=1 go test -race -count=1 -timeout 300s -tags iceflow_cluster_runtime -run '^(TestRaftOwnership|TestOwnershipRuntime)$$' ./service/cluster
	cd service/testing/cluster && CGO_ENABLED=1 go test -race -count=1 -timeout 300s .

vet:
	go vet ./...
	go vet -tags iceflow_azure_probe ./service/blob ./service/catalog
	go vet -tags iceflow_local_demo ./service/catalog
	go vet -tags iceflow_dispatch_codegen ./cmd/blueprint
	go vet -tags iceflow_cluster_runtime ./service/cluster
	cd service/testing/conformance && CGO_ENABLED=1 go vet -tags 'iceflow_local_case iceflow_pg_restart' ./...
	cd service/testing/adapter && CGO_ENABLED=1 go vet -mod=readonly -tags iceflow_local_demo ./...
	cd service/testing/cluster && go vet ./...

fmt-check:
	@unformatted="$$(find cmd client internal proto service -type d -name .cache -prune -o -type f -name '*.go' -exec gofmt -l {} +)" && test -z "$$unformatted"

.PHONY: check-dispatch-codegen
check-dispatch-codegen:
	go test -v -mod=readonly -timeout 120s -count=1 -tags iceflow_dispatch_codegen -run '^TestDispatch(Codegen|Parity)$$' ./cmd/blueprint

.PHONY: check-dispatch-writer-trial
check-dispatch-writer-trial:
	go test -v -mod=readonly -timeout 240s -count=1 -tags iceflow_dispatch_codegen -run '^TestDispatch(Codegen|Parity|WriterTrial|TrialEvidence)$$' ./cmd/blueprint

.PHONY: check-offline-writer-codec
check-offline-writer-codec:
	GOWORK=off GOPROXY=off GONOPROXY=none GOVCS='*:off' go test -v -mod=readonly -timeout 300s -count=1 -tags iceflow_dispatch_codegen -run '^(TestOfflineWriterCodec|TestDispatchParity|TestDispatchTrialEvidence)$$' ./cmd/blueprint

.PHONY: test-azure-disposable-fence
test-azure-disposable-fence:
	@go test -list '^TestAzureDisposableFence$$' -tags iceflow_azure_probe ./service/blob | grep -qx 'TestAzureDisposableFence'
	go test -v -mod=readonly -count=1 -timeout 150s -tags iceflow_azure_probe -run '^TestAzureDisposableFence$$' ./service/blob

.PHONY: test-azure-disposable-interstage-create
test-azure-disposable-interstage-create:
	@go test -mod=readonly -list '^TestAzureDisposableInterstageCreate$$' -tags iceflow_azure_probe ./service/blob | grep -qx 'TestAzureDisposableInterstageCreate'
	go test -v -mod=readonly -count=1 -timeout 150s -tags iceflow_azure_probe -run '^TestAzureDisposableInterstageCreate$$' ./service/blob

.PHONY: test-azure-disposable-staged-create
test-azure-disposable-staged-create:
	@go test -mod=readonly -list '^TestAzureDisposableStagedCreate$$' -tags iceflow_azure_probe ./service/blob | grep -qx 'TestAzureDisposableStagedCreate'
	go test -v -mod=readonly -count=1 -timeout 150s -tags iceflow_azure_probe -run '^TestAzureDisposableStagedCreate$$' ./service/blob

.PHONY: test-azure-disposable-staged-fence
test-azure-disposable-staged-fence:
	@go test -list '^TestAzureDisposableStagedFence$$' -tags iceflow_azure_probe ./service/blob | grep -qx 'TestAzureDisposableStagedFence'
	go test -v -mod=readonly -count=1 -timeout 150s -tags iceflow_azure_probe -run '^TestAzureDisposableStagedFence$$' ./service/blob

.PHONY: test-azure-disposable-pool
test-azure-disposable-pool:
	@go test -mod=readonly -list '^TestAzureDisposablePool$$' -tags iceflow_azure_probe ./service/catalog | grep -qx 'TestAzureDisposablePool'
	go test -v -mod=readonly -count=1 -timeout 150s -tags iceflow_azure_probe -run '^TestAzureDisposablePool$$' ./service/catalog

.PHONY: test-azure-disposable-pool-reply
test-azure-disposable-pool-reply:
	@go test -mod=readonly -list '^TestAzureDisposablePoolReply$$' -tags iceflow_azure_probe ./service/catalog | grep -qx 'TestAzureDisposablePoolReply'
	go test -v -mod=readonly -count=1 -timeout 270s -tags iceflow_azure_probe -run '^TestAzureDisposablePoolReply$$' ./service/catalog

.PHONY: test-azure-disposable-interstage
test-azure-disposable-interstage:
	@go test -list '^TestAzureDisposableInterstageFence$$' -tags iceflow_azure_probe ./service/blob | grep -qx 'TestAzureDisposableInterstageFence'
	go test -v -mod=readonly -count=1 -timeout 150s -tags iceflow_azure_probe -run '^TestAzureDisposableInterstageFence$$' ./service/blob

generate:
	cd proto && bufme
	cd proto/admin && bufme
	cd proto/storage && bufme
	cd proto/command && bufme
	cd proto/config && bufme
	cd proto/raft && bufme
	cd proto/dispatch && bufme
	go generate ./...
