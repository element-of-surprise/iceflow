// Package service composes the application without owning transport or bypassing transaction admission.
package service

import (
	"net/url"
	"strings"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/auth/entra"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/config"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/index"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/maintenance"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/mutation"
	"github.com/element-of-surprise/iceflow/service/query"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"github.com/gostdlib/base/values/immutable"
)

// Application is the composed service. [NewCatalogOnly] serves catalog metadata; [NewProjectionFrontend] also
// executes source-free reads against caller-owned dependencies. [New] requires all database providers.
// An Application is safe for concurrent use.
//
// Every method that takes a context first admits the call, before it touches any dependency. A nil Application, or one
// New did not return, refuses the call with a permanent InvalidArgument error; an Application that Shutdown has begun
// to shut down refuses it with a retryable CatResource/TypeTemporaryUnavailable error; and a ctx already done refuses
// it with a CatRequest TypeCanceled or TypeDeadlineExceeded error, in that precedence. An admitted call runs with a
// context that Shutdown cancels, and Shutdown closes no dependency until every admitted call has returned. Beyond
// admission, each method returns the result of the dependency it names unchanged.
type Application struct {
	catalogOnly    bool
	projection     *projectionFrontend
	metadata       catalog.MetadataReader
	auth           auth.Authenticator
	catalog        catalog.Repository
	policy         *authorize.Policy
	cluster        *cluster.Manager
	query          *query.Manager
	mutation       *mutation.Service
	maintenance    *maintenance.Manager
	cache          *cache.Cache
	engine         engine.Factory
	readSchema     func(context.Context, tableio.MetadataRead) (model.Schema, error)
	schemaLifetime time.Duration
	schemaClose    time.Duration
	// life is the admission and shutdown state, which compose opens once every dependency has been built.
	life lifecycle
}

// New composes the application. It builds the Entra authenticator of cfg's issuers and, over it, the catalog's access
// checker for cfg's administrators, neither of which performs I/O or starts work. It then checks cfg's clock
// declaration with [config.CatalogClock] and, through catalogDependencies, reads cfg's trust roots and builds the
// catalog's signature verifier over their keys, returning any of their errors unchanged. The catalog also requires
// trusted publisher authority, integrated closure resolution and durable control dispatch, so New still
// fails with a permanent UnsupportedOperation error before it builds anything that needs closing.
//
// Once those providers exist, New builds every remaining dependency and returns an Application that admits calls
// until Shutdown. When building a dependency fails, New releases what it had acquired as Shutdown would and returns
// that failure joined with any cleanup failure. New never returns an Application with an error.
func New(ctx context.Context, cfg config.ImConfig) (*Application, error) {
	authenticator, err := deploymentAuth(ctx, cfg)
	if err != nil {
		return nil, err
	}
	access, err := authorize.NewAccess(ctx, authorize.AccessArgs{
		Authenticator: authenticator, Administrators: cfg.GetAdministrators(),
	})
	if err != nil {
		return nil, err
	}
	clock, err := config.CatalogClock(ctx, cfg)
	if err != nil {
		return nil, err
	}
	deps, err := catalogDependencies(ctx, cfg, access)
	if err != nil {
		return nil, err
	}
	app := &Application{auth: authenticator}
	if err := app.compose(ctx, cfg, deps, clock); err != nil {
		return nil, err
	}
	return app, nil
}

// deploymentAuth constructs the Entra authenticator shared by both service modes.
func deploymentAuth(ctx context.Context, cfg config.ImConfig) (auth.Authenticator, error) {
	provider, err := entra.New(ctx, entra.NewArgs{Issuers: cfg.GetIssuers()})
	if err != nil {
		return nil, err
	}
	return auth.New(ctx, immutable.NewSlice([]auth.Provider{provider}))
}

// NewCatalogOnly composes authenticated catalog metadata operations without a writer, dispatcher or file reader.
// Reads require an existing signed catalog in Azure. Construction loads trust material but does not contact Azure
// or assert catalog readiness. Every operation other than catalog-only reads and lifecycle returns an error.
func NewCatalogOnly(ctx context.Context, cfg config.ImConfig) (*Application, error) {
	return newCatalogReader(ctx, cfg, false)
}

// NewCatalogHeadObserver composes the same deployment-backed GET-only frontend as [NewCatalogOnly], but opts
// into affirmative commit evidence for a still-committing proposal installed at the exact current pointer.
// It neither changes the terminal-only default nor enables starting, resolving or retrying any transaction.
func NewCatalogHeadObserver(ctx context.Context, cfg config.ImConfig) (*Application, error) {
	return newCatalogReader(ctx, cfg, true)
}

// newCatalogReader installs the deployment trust and read capabilities for the explicitly selected outcome policy.
func newCatalogReader(ctx context.Context, cfg config.ImConfig, headCommit bool) (*Application, error) {
	authenticator, err := deploymentAuth(ctx, cfg)
	if err != nil {
		return nil, err
	}
	clock, err := config.CatalogClock(ctx, cfg)
	if err != nil {
		return nil, err
	}
	keys, err := config.LoadSignatures(ctx, cfg)
	if err != nil {
		return nil, err
	}
	sigs, err := signature.New(ctx, keys)
	if err != nil {
		return nil, err
	}
	store, err := deploymentBlob(ctx, cfg)
	if err != nil {
		return nil, err
	}
	inputs := MetadataFrontendArgs{
		Metadata:      catalog.MetadataArgs{Scope: deploymentScope(cfg), Signatures: sigs, Get: store.Get, Clock: clock, ObserveHeadCommit: headCommit},
		Authenticator: authenticator, Administrators: cfg.GetAdministrators(),
	}
	app, err := NewMetadataFrontend(ctx, inputs)
	if err != nil {
		return nil, err
	}
	policy := "terminal-only"
	if inputs.Metadata.ObserveHeadCommit {
		policy = "terminal-or-exact-head"
	}
	context.Log(ctx).Info("configured catalog-only publication outcome policy", "policy", policy)
	return app, nil
}

// MetadataFrontendArgs supplies the trust inputs for a metadata-only Application.
type MetadataFrontendArgs struct {
	// Metadata verifies catalog ancestry in one scope using only Blob Get. Leave its Authenticator nil; this
	// frontend supplies the same authenticator to the transport and to credential-bearing outcome lookup.
	Metadata catalog.MetadataArgs
	// Authenticator establishes the principal on each RPC. The caller owns its lifetime.
	Authenticator auth.Authenticator
	// Administrators is the deployment's explicit principal allowlist. It may be empty.
	Administrators immutable.Slice[model.Principal]
}

// validate requires a transport authenticator. The metadata and policy constructors check their own inputs.
func (a MetadataFrontendArgs) validate(ctx context.Context) error {
	if a.Authenticator == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("catalog metadata requires an authenticator"))
	}
	if a.Metadata.Authenticator != nil {
		return errors.ErrInvalidArgument(ctx, errors.New("configure only the frontend authenticator"))
	}
	return nil
}

// NewMetadataFrontend composes the GET-only application from caller-owned trust inputs. It cannot attach a control
// dispatcher, publish, pin a data file or start Raft. [NewCatalogOnly] supplies the trusted deployment clients.
func NewMetadataFrontend(ctx context.Context, args MetadataFrontendArgs) (*Application, error) {
	if err := args.validate(ctx); err != nil {
		return nil, err
	}
	args.Metadata.Authenticator = args.Authenticator
	reader, err := catalog.NewMetadata(ctx, args.Metadata)
	if err != nil {
		return nil, err
	}
	policy, err := authorize.New(ctx, authorize.NewArgs{Catalog: reader, Administrators: args.Administrators})
	if err != nil {
		return nil, err
	}
	return &Application{auth: args.Authenticator, policy: policy, metadata: reader, catalogOnly: true, life: lifecycle{open: true}}, nil
}

// deploymentBlob constructs the deployment's scoped Azure client without issuing a storage request.
func deploymentBlob(ctx context.Context, cfg config.ImConfig) (*blob.Azure, error) {
	return blob.New(ctx, blob.NewArgs{
		AccountURL: cfg.GetAccountURL(), Container: cfg.GetContainer(), Prefix: cfg.GetPrefix(),
		CredentialMode: cfg.GetCredentialMode(), ManagedIdentityClientID: cfg.GetManagedIdentityClientID(),
		UploadTimeout: cfg.GetUploadTimeout(), LeaseAcquisitions: cfg.GetLifetimes().LeaseAcquisitions,
	})
}

// deploymentScope names the storage namespace that a signed catalog authorization must bind.
func deploymentScope(cfg config.ImConfig) catalog.Scope {
	return catalog.Scope{Account: accountName(cfg.GetAccountURL()), Container: cfg.GetContainer(), Prefix: cfg.GetPrefix()}
}

// catalogDependencies returns the catalog's trusted providers, with access as its access checker. It reads cfg's trust
// roots with [config.LoadSignatures] and builds the catalog's Ed25519 signature verifier over their keys with
// [signature.New], returning either's error unchanged. The publisher and control dispatcher are missing, and the
// supported-format closure resolver is not wired into startup. Without permissive substitutes, this function fails
// with a permanent CatRequest/TypeUnsupportedOperation error and returns zero Dependencies: neither the verifier nor
// access is returned without the providers the catalog requires beside them.
func catalogDependencies(ctx context.Context, cfg config.ImConfig, access catalog.AccessChecker) (catalog.Dependencies, error) {
	keys, err := config.LoadSignatures(ctx, cfg)
	if err != nil {
		return catalog.Dependencies{}, err
	}
	if _, err := signature.New(ctx, keys); err != nil {
		return catalog.Dependencies{}, err
	}
	return catalog.Dependencies{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(
		errors.New("catalog startup requires publisher authority, integrated closure resolution and durable control dispatch"),
		errors.ErrPermanent))
}

// compose builds every dependency of a, which holds only its authenticator, around a catalog that uses deps, which
// must be real trusted providers whose access checker authenticates through that authenticator, and clock, which must
// be the server clock policy the deployment established, and then opens a's admission. a owns each dependency, and
// the step that tears it down, only once its constructor has succeeded. When a constructor fails, compose returns its
// error joined with that of closePartial, which releases what a acquired, and a never admits a call.
func (a *Application) compose(ctx context.Context, cfg config.ImConfig, deps catalog.Dependencies, clock catalog.ClockPolicy) (err error) {
	defer func() {
		if err != nil {
			err = a.closePartial(ctx, err)
		}
	}()
	lifetime := cfg.GetLifetimes()
	store, err := deploymentBlob(ctx, cfg)
	if err != nil {
		return err
	}
	retention := cfg.GetRetention()
	results := cfg.GetTransactions()
	repository, err := catalog.New(ctx, catalog.NewArgs{
		Scope:        deploymentScope(cfg),
		Incarnation:  cfg.GetLocal().Owner.Incarnation,
		Dependencies: deps,
		Retention: catalog.Retention{
			History: retention.History, ResultPayload: retention.ResultPayload, OrphanGrace: retention.OrphanGrace,
		},
		Readers: lifetime.Readers, Writers: lifetime.Writers, PublicationQueue: lifetime.PublicationQueue,
		ResultRows: int64(results.ResultRows), ResultBytes: results.ResultBytes,
		RetainedControlBytes: retention.ControlBytes, ClockPolicy: clock,
		PairedSection: lifetime.PairedSection, MaximumLifetime: lifetime.HardDeadline,
		PublicationWait: lifetime.PublicationWait,
	})
	if err != nil {
		return err
	}
	a.catalog, a.life.owned.catalog = repository, repository.Close
	cacheLimits := cfg.GetCache()
	temporary := cfg.GetTemporaryStorage()
	// The cache is the only owner that charges this Ledger so far; the engine, transaction and cluster owners still
	// receive the raw limits, so it bounds no combined disposable-disk use yet.
	ledger, err := disk.New(ctx, disk.Args{QuotaBytes: temporary.TotalBytes, HeadroomBytes: temporary.HeadroomBytes})
	if err != nil {
		return err
	}
	files, err := cache.New(ctx, cache.Args{
		Store: store, Directory: cfg.GetTemporaryRoot(), MemoryBytes: cacheLimits.MemoryBytes,
		DiskBytes: cacheLimits.DiskBytes, Entries: cacheLimits.Entries, Handles: cacheLimits.Handles,
		Flights: cacheLimits.Flights, Waiters: cacheLimits.Waiters, FetchTimeout: cfg.GetFetchTimeout(), Ledger: ledger,
	})
	if err != nil {
		return err
	}
	a.cache, a.life.owned.cache = files, files.Close
	factory, err := duckdb.New(ctx, duckdb.NewArgs{
		TemporaryRoot: cfg.GetTemporaryRoot(), Limits: cfg.GetEngine(), Concurrency: cfg.GetQueryConcurrency(),
		TemporaryTotalBytes: temporary.TotalBytes, TemporaryHeadroomBytes: temporary.HeadroomBytes,
	})
	if err != nil {
		return err
	}
	a.engine, a.life.owned.engine = factory, factory.Close
	tables, err := tableio.New(ctx, tableio.NewArgs{Store: store, Cache: files, UploadLimit: cfg.GetUploadConcurrency()})
	if err != nil {
		return err
	}
	a.readSchema = func(ctx context.Context, r tableio.MetadataRead) (model.Schema, error) {
		return tables.ReadSchema(ctx, repository, r)
	}
	a.schemaLifetime = min(cfg.GetCursors().Lifetime, lifetime.HardDeadline/2)
	a.schemaClose = cfg.GetCursors().CloseTimeout
	indexes, err := index.New(ctx, index.NewArgs{
		Catalog: repository, Tables: tables, Store: store, Cache: files, MaximumRuns: cfg.GetIndexRuns(), RunBytes: cfg.GetIndexRunBytes(),
		KeyBytes: cfg.GetIndexKeyBytes(), CodecVersion: cfg.GetIndexCodec(),
	})
	if err != nil {
		return err
	}
	compiler, err := compile.New(ctx, cfg.GetCompiler())
	if err != nil {
		return err
	}
	validator, err := integrity.New(ctx, integrity.NewArgs{
		Compiler: compiler, Engine: factory, Indexes: indexes, Limits: cfg.GetIntegrity(),
	})
	if err != nil {
		return err
	}
	policy, err := authorize.New(ctx, authorize.NewArgs{Catalog: repository, Administrators: cfg.GetAdministrators()})
	if err != nil {
		return err
	}
	a.policy = policy
	manager, err := cluster.New(ctx, cluster.NewArgs{
		Catalog: repository, Store: store, Local: cfg.GetLocal(), Members: cfg.GetMembers(),
		TemporaryRoot: cfg.GetTemporaryRoot(), TrustRoots: cfg.GetTrustRoots(), RaftBytes: temporary.RaftBytes,
		TemporaryTotalBytes: temporary.TotalBytes, TemporaryHeadroomBytes: temporary.HeadroomBytes,
	})
	if err != nil {
		return err
	}
	a.cluster, a.life.owned.cluster = manager, manager.Close
	writes, err := mutation.New(ctx, mutation.NewArgs{
		Transactions: transaction.NewArgs{
			Catalog: repository, Cluster: manager, Policy: policy, Integrity: validator,
			ResolutionTimeout:   cfg.GetResolutionTimeout(),
			Limits:              cfg.GetTransactions(),
			TemporaryTotalBytes: temporary.TotalBytes, TemporaryHeadroomBytes: temporary.HeadroomBytes,
		},
		Engine: factory, Compiler: compiler, Tables: tables,
	})
	if err != nil {
		return err
	}
	a.mutation, a.life.owned.mutation = writes, writes.Shutdown
	local := cfg.GetLocal()
	reads, err := query.New(ctx, query.NewArgs{
		Catalog: repository, Policy: policy, Compiler: compiler, Engine: factory, Tables: tables,
		Limits: cfg.GetCursors(), RequestBytes: cfg.GetTransactions().RequestBytes, Endpoint: local.Owner.Endpoint, Incarnation: local.Owner.Incarnation,
	})
	if err != nil {
		return err
	}
	a.query, a.life.owned.query = reads, reads.Shutdown
	upkeep, err := maintenance.New(ctx, maintenance.NewArgs{
		Store: store, Catalog: repository, Tables: tables, Transactions: writes.Coordinator(),
		Interval: cfg.GetMaintenanceInterval(), OrphanGrace: retention.OrphanGrace,
		History: retention.History, Results: retention.ResultPayload,
		IcebergAge: retention.IcebergAge, IcebergCount: retention.IcebergCount,
	})
	if err != nil {
		return err
	}
	a.maintenance, a.life.owned.maintenance = upkeep, upkeep.Close
	a.life.mu.Lock()
	a.life.open = true
	a.life.mu.Unlock()
	return nil
}

// accountName is the storage account of an Azure Blob endpoint, https://<account>.blob.<suffix>; it is empty for any
// other host, which the catalog then rejects.
func accountName(accountURL string) string {
	u, err := url.Parse(accountURL)
	if err != nil {
		return ""
	}
	account, rest, ok := strings.Cut(u.Hostname(), ".")
	if !ok || !strings.HasPrefix(rest, "blob.") {
		return ""
	}
	return account
}

// Authenticator returns the authenticator that the application's catalog access checker also uses, with which the
// transport authenticates every call. It does no work and is not admitted, so it serves during and after Shutdown;
// a nil Application returns nil.
func (a *Application) Authenticator() auth.Authenticator {
	if a == nil {
		return nil
	}
	return a.auth
}

// ListTables admits the call and returns one page of current table names and UUIDs through [authorize.Policy.ListTables].
func (a *Application) ListTables(ctx context.Context, req *pb.ListTablesRequest) (*pb.ListTablesResponse, error) {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	return a.policy.ListTables(ctx, req)
}

// DescribeTable checks current access to the selected table and loads its exact schema under a read root.
// A catalog constraint referencing a missing local field is corrupt metadata, not a usable description.
// Hydration uses the earlier of the caller's deadline and the configured schema lifetime. A result is not
// returned if cancellation is observed after hydration, including during independent registration cleanup.
// The credential is authenticated again by catalog admission and borrow and not retained.
func (a *Application) DescribeTable(ctx context.Context, cred auth.Credential, req *pb.DescribeTableRequest) (*pb.DescribeTableResponse, error) {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	if a.catalogOnly || (a.projection != nil && a.readSchema == nil) {
		return nil, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("frontend has no protected table reader"), errors.ErrPermanent))
	}
	if a.projection != nil {
		var release func()
		ctx, release, err = a.projection.acquire(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
	}
	sel, err := a.policy.ReadTable(ctx, req)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, a.schemaLifetime)
	defer cancel()
	deadline, _ := ctx.Deadline()
	t := sel.Table
	schema, err := a.readSchema(ctx, tableio.MetadataRead{Table: t, Snapshot: sel.Snapshot, Record: sel.Record,
		Credential: cred, Deadline: deadline, CloseTimeout: a.schemaClose})
	if err != nil {
		return nil, err
	}
	name := t.GetName()
	if err := schema.CheckConstraintFields(ctx, t.GetConstraints()); err != nil {
		if errors.Details(err).GetKind() == pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			return nil, errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
				errors.Join(errors.New("catalog constraints and hydrated schema are inconsistent"), errors.ErrPermanent))
		}
		return nil, err
	}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}, Uuid: t.GetID().String(),
		Schema: schema.Wire(), Owner: t.GetOwner().Wire()}
	for _, c := range t.GetConstraints().All() {
		info.Constraints = append(info.Constraints, c.Wire())
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &pb.DescribeTableResponse{Table: info}, nil
}

// InspectSnapshot admits the call and returns catalog snapshot metadata through [authorize.Policy.InspectSnapshot].
func (a *Application) InspectSnapshot(ctx context.Context, req *pb.InspectSnapshotRequest) (*pb.InspectSnapshotResponse, error) {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	return a.policy.InspectSnapshot(ctx, req)
}

// OpenCursor opens a cursor over req's query through the query frontend, once admitted as [Application] describes.
func (a *Application) OpenCursor(ctx context.Context, req *pb.OpenCursorRequest) (*pb.OpenCursorResponse, error) {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	return a.query.Open(ctx, req)
}

// FetchCursor fetches the page of a cursor that req names through the query frontend, once admitted as [Application]
// describes.
func (a *Application) FetchCursor(ctx context.Context, req *pb.FetchCursorRequest) (*pb.FetchCursorResponse, error) {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	return a.query.Fetch(ctx, req)
}

// CloseCursor closes the cursor that req names through the query frontend, once admitted as [Application] describes.
func (a *Application) CloseCursor(ctx context.Context, req *pb.CloseCursorRequest) error {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return err
	}
	defer leave()
	return a.query.Close(ctx, req)
}

// ExecuteQuery streams pages after application admission. A projection frontend with StreamRows enabled uses
// cred on opening and each page; it holds its slot through synchronous sends and independent cleanup. Other
// restricted frontends refuse this operation. Shutdown waits until the admitted call and every send return.
func (a *Application) ExecuteQuery(ctx context.Context, cred auth.Credential, req *pb.ExecuteQueryRequest, send querySender) error {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return err
	}
	defer leave()
	if a.catalogOnly || a.projection != nil && a.projection.args.StreamRows == 0 {
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("streaming is unavailable in this frontend"), errors.ErrPermanent))
	}
	if a.projection != nil {
		return a.projection.stream(ctx, query.FlatRequestArgs{Policy: a.policy, Credential: cred}, req, send)
	}
	return a.query.Stream(ctx, req, send)
}

// querySender sends one independently owned bounded page on the current streaming call.
type querySender = func(*pb.ExecuteQueryResponse) error

// ExecuteTransaction passes cred to durable admission on a projection frontend. The catalog-only profile refuses
// every execution; the general profile delegates to its mutation frontend. Shutdown cancellation is not an abort.
func (a *Application) ExecuteTransaction(ctx context.Context, cred auth.Credential, req *pb.ExecuteTransactionRequest) (model.Receipt, error) {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	if a.catalogOnly {
		return model.Receipt{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("catalog-only mode does not execute transactions"), errors.ErrPermanent))
	}
	if a.projection != nil {
		return a.projection.execute(ctx, cred, req)
	}
	return a.mutation.Execute(ctx, cred, req)
}

// GetTransactionResult returns the outcome of the caller's transaction with idempotency key through the mutation
// frontend, which authenticates credential itself, once admitted as [Application] describes.
func (a *Application) GetTransactionResult(ctx context.Context, credential auth.Credential, key string) (model.Receipt, error) {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	return a.mutation.Lookup(ctx, credential, key)
}

// GetTransactionOutcome looks up only the caller's own durable state, without fetching stored rows. The GET-only
// profile verifies durable reads and retained terminal publication outcomes. An explicitly opted-in metadata
// reader can also verify an exact installed committing pointer. Neither reader settles active publications.
// All profiles authenticate credential afresh.
func (a *Application) GetTransactionOutcome(ctx context.Context, credential auth.Credential, key string) (model.Receipt, error) {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	if a.catalogOnly || a.projection != nil {
		return a.metadata.ReadOutcome(ctx, credential, key)
	}
	return a.catalog.Lookup(ctx, catalog.LookupArgs{Credential: credential, Key: key, OutcomeOnly: true})
}

// InspectAccess reports the caller's stored access for req's selector through the authorization policy, once admitted
// as [Application] describes.
func (a *Application) InspectAccess(ctx context.Context, req *pb.InspectAccessRequest) (*pb.InspectAccessResponse, error) {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	return a.policy.Inspect(ctx, req)
}

// ResolveOwner admits the call and returns the catalog's authorized routing hint through [authorize.Policy.ResolveOwner].
func (a *Application) ResolveOwner(ctx context.Context, name model.TableName) (model.Owner, error) {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return model.Owner{}, err
	}
	defer leave()
	return a.policy.ResolveOwner(ctx, name)
}

// requireAdmin authorizes the principal bound to ctx, a call already admitted, as a deployment administrator. A ctx
// without a valid principal is the error of auth.Principal, and a principal that is not an administrator the policy's
// error.
func (a *Application) requireAdmin(ctx context.Context) error {
	principal, err := auth.Principal(ctx)
	if err != nil {
		return err
	}
	return a.policy.Administrator(ctx, principal)
}

// ListMembers lists the cluster's members through the cluster manager, once admitted as [Application] describes and
// once the caller is authorized as an administrator.
func (a *Application) ListMembers(ctx context.Context) (immutable.Slice[cluster.Member], error) {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return immutable.Slice[cluster.Member]{}, err
	}
	defer leave()
	if err := a.requireAdmin(ctx); err != nil {
		return immutable.Slice[cluster.Member]{}, err
	}
	return a.cluster.Members(ctx)
}

// AddMember adds the member req describes through the cluster manager, once admitted as [Application] describes and
// once the caller is authorized as an administrator.
func (a *Application) AddMember(ctx context.Context, req *admin.AddMemberRequest) (model.Receipt, error) {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	if err := a.requireAdmin(ctx); err != nil {
		return model.Receipt{}, err
	}
	return a.cluster.Add(ctx, req)
}

// DrainMember drains the member req names through the cluster manager, once admitted as [Application] describes and
// once the caller is authorized as an administrator.
func (a *Application) DrainMember(ctx context.Context, req *admin.DrainMemberRequest) (model.Receipt, error) {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	if err := a.requireAdmin(ctx); err != nil {
		return model.Receipt{}, err
	}
	return a.cluster.Drain(ctx, req)
}

// RemoveMember removes the member req names through the cluster manager, once admitted as [Application] describes
// and once the caller is authorized as an administrator.
func (a *Application) RemoveMember(ctx context.Context, req *admin.RemoveMemberRequest) (model.Receipt, error) {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	if err := a.requireAdmin(ctx); err != nil {
		return model.Receipt{}, err
	}
	return a.cluster.Remove(ctx, req)
}

// GetGrants returns the grants of target through the authorization policy, once admitted as [Application] describes
// and once the caller is authorized as an administrator.
func (a *Application) GetGrants(ctx context.Context, target *admin.GrantTarget) (*admin.GrantSet, error) {
	ctx, leave, err := a.enterCatalog(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	if err := a.requireAdmin(ctx); err != nil {
		return nil, err
	}
	return a.policy.Grants(ctx, target)
}

// ReplaceGrants checks administrator status before replaying an exact recorded grant replacement with the caller's
// fresh credential. A new replacement is unsupported; neither path changes the grants.
func (a *Application) ReplaceGrants(ctx context.Context, cred auth.Credential, req *admin.ReplaceGrantsRequest) (model.Receipt, error) {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	if err := a.requireAdmin(ctx); err != nil {
		return model.Receipt{}, err
	}
	return a.mutation.Coordinator().ReplaceGrants(ctx, cred, req)
}

// RunMaintenance runs one maintenance pass through the maintenance frontend, once admitted as [Application]
// describes.
func (a *Application) RunMaintenance(ctx context.Context) error {
	ctx, leave, err := a.enter(ctx)
	if err != nil {
		return err
	}
	defer leave()
	return a.maintenance.Run(ctx)
}
