// Package config validates deployment settings before required clients can be constructed.
package config

import (
	"fmt"
	"math"
	"time"

	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	"github.com/element-of-surprise/iceflow/service/auth/entra"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/isset"
	"golang.org/x/exp/constraints"
)

//go:generate go tool github.com/gostdlib/base/values/generators/immutable -type Config -copy

// CacheLimits bounds the per-instance cache of verified immutable objects. Load requires every value to be positive
// except DiskBytes.
type CacheLimits struct {
	// MemoryBytes is the capacity in bytes of the memory tier.
	MemoryBytes int64
	// DiskBytes is the capacity in bytes of the optional disk tier under Config.TemporaryRoot; zero disables that
	// tier. It is never negative, and a positive value must fit usable temporary storage. The wire field must be
	// present, so omitting it is invalid rather than another way to disable the tier.
	DiskBytes int64
	// Handles bounds open handles to cached entries; an entry cannot be evicted while a handle to it is open.
	Handles int
	// Flights bounds distinct immutable-object fetches in progress; concurrent requests for one object share a
	// fetch.
	Flights int
	// Waiters bounds callers waiting for those fetches to finish.
	Waiters int
	// Entries bounds the cached objects that the cache owns at once: resident entries, retired entries whose cleanup
	// is pending and the places of fills in progress. It is a count of objects, independent of Handles, and an empty
	// object takes a place too.
	Entries int
}

// TemporaryStorageLimits is the capacity policy for disposable storage under Config.TemporaryRoot. Composition builds
// one shared disk Ledger from TotalBytes and HeadroomBytes and gives it to the cache, which charges its spill files to
// it; the DuckDB engine, transaction and cluster constructors still receive the same TotalBytes and HeadroomBytes and
// charge nothing to that Ledger yet. The values are shared, not per-owner partitions. Usable capacity is TotalBytes
// minus HeadroomBytes. The query spill, transaction staging and nonzero cache disk ceilings in Config, and RaftBytes,
// must each fit it. Load checks each ceiling alone: together they may exceed usable capacity, and only a reservation
// ledger that every owner charges can bound their combined use, which is still pending. Load requires every value to
// be positive.
type TemporaryStorageLimits struct {
	// TotalBytes is the total capacity in bytes of disposable storage.
	TotalBytes int64
	// HeadroomBytes is the part of TotalBytes that is never reserved; it must be below TotalBytes.
	HeadroomBytes int64
	// RaftBytes is the ceiling in bytes on the Raft WAL and snapshots, which only the cluster receives.
	RaftBytes int64
}

// LifetimeLimits bounds the catalog's lifetime registrations, which protect the data being read or written from
// garbage collection, and its global publication lane, which every catalog-changing request holds exclusively. Load
// requires every value to be positive.
type LifetimeLimits struct {
	// Readers bounds live reader registrations, including those that cursors hold, in the cluster-wide lifetime
	// registry.
	Readers int
	// Writers bounds live writer registrations in the cluster-wide lifetime registry.
	Writers int
	// PublicationQueue bounds requests queued for the publication lane; admission rejects requests beyond it rather
	// than queuing without bound.
	PublicationQueue int
	// ExpiryUncertainty bounds clock and round-trip uncertainty about a registration's expiry: garbage collection
	// waits for the latest possible expiry, and the registration's holder stops I/O before the earliest.
	ExpiryUncertainty time.Duration
	// PairedSection is the time budget for one section holding both the lifetime gate and the current-pointer
	// lease, such as a garbage-collection mark and seal or recording an outcome. Work that cannot fit aborts
	// without deleting anything.
	PairedSection time.Duration
	// HardDeadline is the hard maximum lifetime of a registration, which renewal never extends.
	HardDeadline time.Duration
	// PublicationWait bounds how long a request may wait for the publication lane.
	PublicationWait time.Duration
	// LeaseAcquisitions is the number of distinct lease IDs the process's Blob client may ever send. The client
	// retires every ID permanently and never evicts one, so once the limit is reached every further lease
	// acquisition fails with ResourceExhausted until the process restarts. It is not a limit on active leases, and
	// it has no default.
	LeaseAcquisitions int
}

// ClockLimits declares the bounds the catalog's server clock policy relies on; CatalogClock combines it with
// LifetimeLimits.ExpiryUncertainty to form a catalog.ClockPolicy. Load requires every field to be declared and the
// resulting policy to pass catalog.ClockPolicy.Validate, and supplies no defaults.
//
// The values are trusted deployment assertions, not measurements or proof: Load checks only their presence and
// intrinsic consistency. The operator must establish that the Azure Blob endpoint's Date and lease clocks and this
// host's monotonic clock actually stay within them, and that the host is never suspended while Iceflow runs; a
// declaration outside the deployment's real behavior voids the catalog's lease and lifetime reasoning.
type ClockLimits struct {
	// ServerTimeError bounds, in nanoseconds, how far the server's Date header clock may be from the server time that
	// leases and conditional requests use, in either direction. It must be set and nonnegative; a set zero is a
	// meaningful bound, while an unset value is a missing declaration.
	ServerTimeError isset.Int64
	// MaxRateErrorPPM bounds the local monotonic clock's rate against server time in parts per million, as
	// catalog.ClockPolicy.MaxRateErrorPPM defines. It must be set and below 1,000,000; a set zero is a meaningful
	// bound, while an unset value is a missing declaration.
	MaxRateErrorPPM isset.Uint32
	// MaxSampleAge is the most server time that may elapse after a Date sample's receipt before its interval is
	// stale. It must be positive.
	MaxSampleAge time.Duration
	// HostSuspensionDisabled is the deployment's assertion that the host is not suspended while Iceflow runs, since
	// the local monotonic clock may stop counting during a suspension. It must be true; false is a missing
	// declaration, not a weaker policy.
	HostSuspensionDisabled bool
}

// Retention is the retention policy for table history, transaction results, orphaned objects, Iceberg snapshots and
// control evidence. Load requires every value to be positive.
type Retention struct {
	// History is the time-travel window. Snapshots inside it root their table data; an expired catalog entry
	// remains as evidence but no longer roots its data.
	History time.Duration
	// ResultPayload is how long a transaction's result payload is kept. Looking up an expired payload returns
	// ResultExpired rather than executing the request again.
	ResultPayload time.Duration
	// OrphanGrace is the minimum age of an unreferenced object before garbage collection may consider it. It only
	// filters candidates and never authorizes a deletion.
	OrphanGrace time.Duration
	// IcebergAge is the age after which a table's non-current Iceberg snapshot may expire, subject to IcebergCount
	// and Iceberg ref rules.
	IcebergAge time.Duration
	// IcebergCount is the minimum number of Iceberg snapshots each table keeps, however old they are.
	IcebergCount int
	// ControlBytes is the capacity in bytes for permanently retained control evidence: identities, catalog
	// ancestry, outcome evidence and deletion tombstones.
	ControlBytes int64
}

// Config is one process's deployment configuration: its Blob storage scope and credential selection, listeners, TLS
// and trust-root file paths, disposable root, cluster members, token issuers, administrators, resource limits and
// clock declarations. It is loaded once per process, so a change takes effect only after a restart. Load is the only
// constructor that validates it and returns it as an ImConfig; a Config built or changed directly, or converted by
// Immutable, is unchecked. Unless a field says otherwise, Load requires each string and slice to be nonempty and each
// limit to be positive. It checks form and intrinsic consistency only: enforcing a limit is the job of the component
// that receives it, a clock declaration is an unverified deployment assertion, and configuration grants no cluster
// membership or recovery authority.
type Config struct {
	// AccountURL is the Blob service URL: an absolute https URL with a host and without user information, a path
	// other than /, a query (such as a SAS) or a fragment. Plain http is invalid because every credential mode sends a
	// bearer token to it. Load accepts exactly the account URLs blob.New accepts.
	AccountURL string
	// Container is the catalog's Blob container: an ordinary container name or the reserved $root or $web. Whether
	// the account permits a reserved container is not checked here.
	Container string
	// Prefix is the catalog's root Blob name prefix in Container, with the rules of blob.NewArgs.Prefix: it may be
	// empty, has no leading or trailing slash, is valid UTF-8 without a backslash or control character, and has no
	// segment ending with a dot; internal empty segments are kept. It has at most 1022 characters and 253 segments, so
	// a blob name still fits beneath it.
	Prefix string
	// CredentialMode selects how the process obtains its Azure credential. It is never inferred, so the zero value
	// and unknown modes are invalid, and managed identity never falls back to the default chain. Load constructs no
	// credential.
	CredentialMode blob.CredentialMode
	// ManagedIdentityClientID must be empty with blob.CredentialDefaultChain. With blob.CredentialManagedIdentity,
	// empty selects the system-assigned identity and a canonical lowercase non-nil UUID selects the user-assigned
	// identity with that client ID.
	ManagedIdentityClientID string
	// PublicEndpoint is the host:port address the public gRPC service listens on, not the address advertised to
	// clients and peers, which is Local.Owner.Endpoint. An empty or wildcard host binds every interface. A host is
	// an IP address or host name, checked syntactically and never resolved.
	PublicEndpoint string
	// AdminEndpoint is the host:port address the administration gRPC service listens on, with PublicEndpoint's
	// rules.
	AdminEndpoint string
	// CertificateFile is the path of the server's TLS certificate chain. A relative path resolves against the
	// security component's directory, joined as written without cleaning. Load does not read the file.
	CertificateFile string
	// PrivateKeyFile is the path of CertificateFile's private key, resolved like CertificateFile.
	PrivateKeyFile string
	// ClientCAFile is the optional path of a client CA bundle, resolved like CertificateFile. Empty selects
	// server-authenticated TLS; otherwise client certificates are required and verified in addition to bearer
	// authentication, never instead of it.
	ClientCAFile string
	// TemporaryRoot is the root directory of disposable local storage, which TemporaryStorage bounds; the cache,
	// DuckDB engine and cluster receive it. The node component's root resolves against that component's directory
	// and a WithTemporaryRoot override against the working directory, joined as written without cleaning. Load
	// neither inspects nor creates the directory.
	TemporaryRoot string
	// Local describes this process as a cluster member candidate. Owner.Node is a nonempty name, not a UUID.
	// Owner.Incarnation is a canonical lowercase non-nil UUID; it and Owner.ReplicaID must be fresh for each launch,
	// which Load cannot check. Owner.ReplicaID and Weight, the table-ownership placement weight, are positive.
	// Owner.Endpoint, the address advertised for table ownership and cursors, and RaftEndpoint need a non-wildcard
	// host and a nonzero port. State, Owner.Generation and Owner.Epoch are zero: configuration grants no
	// membership. Local need not appear in Members when joining an existing generation.
	Local cluster.Member
	// Members are the exact bootstrap voters for an empty catalog's genesis, in configured order; they are never
	// authority to replace an active generation. Each member is checked like Local, and their node IDs,
	// incarnations, replica IDs, endpoints and Raft endpoints are each unique as written.
	Members immutable.Slice[cluster.Member]
	// TrustRoots are the paths of trust roots that verify signed genesis and recovery authorizations, resolved like
	// CertificateFile and unique as resolved. Each must hold one Ed25519 public key as LoadSignatures requires. The
	// list may be empty, in which case authority checks that need a signature fail closed. Load does not read the
	// files, LoadSignatures does, and configuring them grants no recovery authority.
	TrustRoots immutable.Slice[string]
	// Issuers are the accepted Entra token issuers, each valid as entra.Issuer.Validate checks: a canonical lowercase
	// tenant UUID, the exact HTTPS iss (URL) and nonempty aud (Audience) claims it accepts, and an optional HTTPS
	// DiscoveryURL for issuers whose discovery document is not under URL. No (TenantID, URL, Audience) triple
	// repeats, and entries for the same (TenantID, URL) have the same DiscoveryURL. Load fetches nothing.
	Issuers immutable.Slice[entra.Issuer]
	// Administrators is the cluster-administrator allowlist of unique principals, whose components are nonempty
	// valid UTF-8. An "entra" principal names its tenant and subject by canonical lowercase UUID; other providers'
	// identities are kept as given. The list must be identical on every instance, which Load cannot check;
	// delegated grants live in the catalog.
	Administrators immutable.Slice[model.Principal]
	// Engine is each DuckDB execution's memory, spill, thread and page budget. SpillBytes is a single-operation
	// disk ceiling that must fit usable temporary storage.
	Engine engine.Limits
	// Compiler bounds a typed query plan's depth and node count.
	Compiler compile.Limits
	// Integrity bounds constraint validation: affected constraints, dependency tables, cascade depth, rows and
	// bytes, and the scan-fallback budget in bytes.
	Integrity integrity.Limits
	// Cache bounds the immutable-object cache.
	Cache CacheLimits
	// TemporaryStorage is the capacity policy for disposable storage under TemporaryRoot.
	TemporaryStorage TemporaryStorageLimits
	// Cursors limits query cursors: open cursors per principal and per instance, with PerPrincipal at most
	// PerInstance; rows and bytes per page; the idle timeout and absolute lifetime, with Idle at most Lifetime; and
	// the time allowed to close one.
	Cursors query.Limits
	// Lifetimes bounds lifetime registrations and the publication lane.
	Lifetimes LifetimeLimits
	// Clock declares the trusted server and host clock bounds that, with Lifetimes.ExpiryUncertainty, form the
	// catalog's clock policy; see ClockLimits and CatalogClock.
	Clock ClockLimits
	// Retention is the retention policy for history, results, orphans, Iceberg snapshots and control evidence.
	Retention Retention
	// QueryConcurrency is the size of the query pool: the most DuckDB engines that may exist at once, including
	// those that idle cursors keep.
	QueryConcurrency int
	// UploadConcurrency bounds parallel table uploads, which use a pool separate from queries.
	UploadConcurrency int
	// FetchTimeout bounds the cache's service work for one immutable-object fetch, independently of any waiter's
	// own cancellation.
	FetchTimeout time.Duration
	// UploadTimeout bounds one logical Blob Store.Put end to end, including SDK subrequests and any retries the
	// write protocol permits, for immutable uploads and conditional pointer writes; an earlier caller deadline
	// wins. It does not change lease-operation timeouts, authorize retries or prove that an ambiguous write
	// aborted.
	UploadTimeout time.Duration
	// ResolutionTimeout bounds the transaction coordinator's resolution of a commit attempt's outcome. Running out
	// of time never shows that the attempt did not commit.
	ResolutionTimeout time.Duration
	// Transactions bounds one transaction: its operations, request bytes, result rows and bytes, local staging
	// bytes and deadline. StagingBytes is a single-operation disk ceiling that must fit usable temporary storage.
	Transactions transaction.Limits
	// MaintenanceInterval is the period between background maintenance passes.
	MaintenanceInterval time.Duration
	// IndexRunBytes is the largest size in bytes of one immutable index run.
	IndexRunBytes int64
	// IndexRuns is the most runs one index manifest may list.
	IndexRuns int
	// IndexKeyBytes is the largest size in bytes of one encoded index key.
	IndexKeyBytes int64
	// IndexCodec is the positive index key codec version. It must name a codec this build implements, which Load
	// does not check.
	IndexCodec uint32
}

// options are Load's process-local overrides. There are no defaults: the zero value overrides nothing, and every
// budget comes from the deployment files.
type options struct {
	// temporaryRoot, when nonempty, replaces the node component's disposable root before final validation.
	temporaryRoot string
}

// Option changes one Load override and returns the updated options. Options are optional: Load applies them in order,
// each to the previous option's result, and a later option of the same kind replaces an earlier one's override.
type Option func(options) (options, error)

// WithTemporaryRoot replaces the node component's disposable root; the last override wins. root must be nonempty
// valid UTF-8 without NUL bytes. It is kept exactly, without trimming or cleaning, and is neither inspected nor
// created. Load resolves a relative override against the process working directory, not the node component's
// directory, and validates the result with the rest of the configuration.
func WithTemporaryRoot(root string) Option {
	return func(o options) (options, error) {
		if err := checkPath(root); err != nil {
			return o, fmt.Errorf("temporary root override: %w", err)
		}
		o.temporaryRoot = root
		return o, nil
	}
}

// Load reads the binary configuration manifest at path and exactly the node, security and resources component files
// it references, applies options and returns one validated configuration. path must be nonempty valid UTF-8 without a
// NUL byte and end in a file name; a relative path resolves against the process working directory. Each component
// reference must be a local path that stays beneath the manifest's directory, even through symbolic links.
// The manifest may hold at most 64 KiB and each component 4 MiB; a component must match the SHA-256 the manifest
// gives for its exact bytes before it is decoded. Each file must hold a version 1 record with the expected body and
// no unknown fields or enum numbers. Every field is converted without loss or defaults and the whole configuration is
// validated, including the clock declaration, which must be complete and form a policy that
// catalog.ClockPolicy.Validate accepts; no clock is measured. Relative TLS and trust-root paths resolve against the
// security component's directory and a configured temporary root against the node component's. Paths are joined as
// written, never cleaned. Those files are not read and the temporary root is neither inspected nor created. Load
// makes no network calls, starts no work and writes nothing.
//
// Load returns a configuration only if everything succeeds. A nil or invalid option, an invalid manifest path, or
// invalid file contents, including a file that is not regular, too large, escaping, or reached through a symbolic
// link loop, is a permanent CatRequest TypeInvalidArgument error. A canceled ctx or expired deadline is a CatRequest
// TypeCanceled or TypeDeadlineExceeded error. Other file system failures keep their cause: a missing file is a
// CatStorage TypeNotFound error, denied access a permanent CatStorage TypeUnauthorized error, a transient condition
// a CatStorage TypeTemporaryUnavailable error, and anything unexpected a CatInternal TypeInternal error.
func Load(ctx context.Context, path string, options ...Option) (ImConfig, error) {
	opts, err := resolveOptions(options)
	if err != nil {
		return ImConfig{}, errors.ErrInvalidArgument(ctx, err)
	}
	return load(ctx, path, opts)
}

// resolveOptions applies opts in order to the zero options, passing each option the previous option's result. The
// first nil or failing option stops resolution.
func resolveOptions(opts []Option) (options, error) {
	var resolved options
	for _, opt := range opts {
		if opt == nil {
			return options{}, errors.New("nil option")
		}
		next, err := opt(resolved)
		if err != nil {
			return options{}, err
		}
		resolved = next
	}
	return resolved, nil
}

// validateCredentials returns an error unless c names a known credential mode with a client ID that mode permits. The
// default chain requires an empty ManagedIdentityClientID; managed identity accepts an empty ID for the
// system-assigned identity or a canonical lowercase non-nil UUID for a user-assigned identity. It neither changes c
// nor consults Azure or the environment, and its errors omit the ID.
func validateCredentials(c Config) error {
	switch c.CredentialMode {
	case blob.CredentialDefaultChain:
		if c.ManagedIdentityClientID != "" {
			return errors.New("ManagedIdentityClientID is set with the default credential chain")
		}
	case blob.CredentialManagedIdentity:
		if c.ManagedIdentityClientID != "" && !canonicalUUID(c.ManagedIdentityClientID) {
			return errors.New("ManagedIdentityClientID is not a canonical lowercase non-nil UUID")
		}
	default:
		return fmt.Errorf("CredentialMode %d is not a known credential mode", c.CredentialMode)
	}
	return nil
}

// canonicalUUID reports whether s is the canonical lowercase text of a non-nil UUID.
func canonicalUUID(s string) bool { return uuidtext.ValidID(s) }

// validateResources returns an error naming each invalid resource limit in c, which it does not change. Every count,
// byte limit, duration and the index codec version must be positive, except that a zero Cache.DiskBytes disables the
// disk tier. Cursors.Rows must fit the uint32 RPC page limit. Cursors.PerPrincipal may not exceed
// Cursors.PerInstance, and Cursors.Idle may not exceed
// Cursors.Lifetime. TemporaryStorage.HeadroomBytes must be below TemporaryStorage.TotalBytes, and Engine.SpillBytes,
// Transactions.StagingBytes, a nonzero Cache.DiskBytes and TemporaryStorage.RaftBytes must each fit in the remaining
// usable capacity. That is intrinsic feasibility, not a partition: the ceilings may together exceed it, and only the
// runtime reservation ledger bounds their shared use. Presence and lossless conversion belong to the protobuf
// conversion producing c; codec support, admission and authorization are not checked here.
func validateResources(c Config) error {
	errs := []error{
		positive("Engine.MemoryBytes", c.Engine.MemoryBytes),
		positive("Engine.SpillBytes", c.Engine.SpillBytes),
		positive("Engine.Threads", c.Engine.Threads),
		positive("Engine.PageRows", c.Engine.PageRows),
		positive("Engine.PageBytes", c.Engine.PageBytes),
		positive("Compiler.Depth", c.Compiler.Depth),
		positive("Compiler.Nodes", c.Compiler.Nodes),
		positive("Integrity.Constraints", c.Integrity.Constraints),
		positive("Integrity.Dependencies", c.Integrity.Dependencies),
		positive("Integrity.CascadeDepth", c.Integrity.CascadeDepth),
		positive("Integrity.CascadeRows", c.Integrity.CascadeRows),
		positive("Integrity.CascadeBytes", c.Integrity.CascadeBytes),
		positive("Integrity.ScanBytes", c.Integrity.ScanBytes),
		positive("Cache.MemoryBytes", c.Cache.MemoryBytes),
		// Cache.DiskBytes may be zero; it is checked below.
		positive("Cache.Handles", c.Cache.Handles),
		positive("Cache.Flights", c.Cache.Flights),
		positive("Cache.Waiters", c.Cache.Waiters),
		positive("Cache.Entries", c.Cache.Entries),
		positive("TemporaryStorage.TotalBytes", c.TemporaryStorage.TotalBytes),
		positive("TemporaryStorage.HeadroomBytes", c.TemporaryStorage.HeadroomBytes),
		positive("TemporaryStorage.RaftBytes", c.TemporaryStorage.RaftBytes),
		positive("Cursors.PerPrincipal", c.Cursors.PerPrincipal),
		positive("Cursors.PerInstance", c.Cursors.PerInstance),
		positive("Cursors.Rows", c.Cursors.Rows),
		positive("Cursors.Bytes", c.Cursors.Bytes),
		positive("Cursors.Idle", c.Cursors.Idle),
		positive("Cursors.Lifetime", c.Cursors.Lifetime),
		positive("Cursors.CloseTimeout", c.Cursors.CloseTimeout),
		positive("Lifetimes.Readers", c.Lifetimes.Readers),
		positive("Lifetimes.Writers", c.Lifetimes.Writers),
		positive("Lifetimes.PublicationQueue", c.Lifetimes.PublicationQueue),
		positive("Lifetimes.ExpiryUncertainty", c.Lifetimes.ExpiryUncertainty),
		positive("Lifetimes.PairedSection", c.Lifetimes.PairedSection),
		positive("Lifetimes.HardDeadline", c.Lifetimes.HardDeadline),
		positive("Lifetimes.PublicationWait", c.Lifetimes.PublicationWait),
		positive("Lifetimes.LeaseAcquisitions", c.Lifetimes.LeaseAcquisitions),
		positive("Retention.History", c.Retention.History),
		positive("Retention.ResultPayload", c.Retention.ResultPayload),
		positive("Retention.OrphanGrace", c.Retention.OrphanGrace),
		positive("Retention.IcebergAge", c.Retention.IcebergAge),
		positive("Retention.IcebergCount", c.Retention.IcebergCount),
		positive("Retention.ControlBytes", c.Retention.ControlBytes),
		positive("QueryConcurrency", c.QueryConcurrency),
		positive("UploadConcurrency", c.UploadConcurrency),
		positive("FetchTimeout", c.FetchTimeout),
		positive("UploadTimeout", c.UploadTimeout),
		positive("ResolutionTimeout", c.ResolutionTimeout),
		positive("Transactions.Operations", c.Transactions.Operations),
		positive("Transactions.RequestBytes", c.Transactions.RequestBytes),
		positive("Transactions.ResultRows", c.Transactions.ResultRows),
		positive("Transactions.ResultBytes", c.Transactions.ResultBytes),
		positive("Transactions.StagingBytes", c.Transactions.StagingBytes),
		positive("Transactions.Deadline", c.Transactions.Deadline),
		positive("MaintenanceInterval", c.MaintenanceInterval),
		positive("IndexRunBytes", c.IndexRunBytes),
		positive("IndexRuns", c.IndexRuns),
		positive("IndexKeyBytes", c.IndexKeyBytes),
		positive("IndexCodec", c.IndexCodec),
	}
	if c.Cache.DiskBytes < 0 {
		errs = append(errs, fmt.Errorf("Cache.DiskBytes is negative: %d", c.Cache.DiskBytes))
	}
	if int64(c.Cursors.Rows) > math.MaxUint32 {
		errs = append(errs, fmt.Errorf("Cursors.Rows %d exceeds the uint32 cursor page limit", c.Cursors.Rows))
	}
	if c.Cursors.PerPrincipal > c.Cursors.PerInstance {
		errs = append(errs, fmt.Errorf("Cursors.PerPrincipal %d exceeds Cursors.PerInstance %d",
			c.Cursors.PerPrincipal, c.Cursors.PerInstance))
	}
	if c.Cursors.Idle > c.Cursors.Lifetime {
		errs = append(errs, fmt.Errorf("Cursors.Idle %v exceeds Cursors.Lifetime %v", c.Cursors.Idle, c.Cursors.Lifetime))
	}
	switch total, headroom := c.TemporaryStorage.TotalBytes, c.TemporaryStorage.HeadroomBytes; {
	case headroom >= total:
		errs = append(errs, fmt.Errorf("TemporaryStorage.HeadroomBytes %d is not below TemporaryStorage.TotalBytes %d",
			headroom, total))
	case headroom > 0:
		// 0 < headroom < total, so the subtraction cannot overflow and usable is positive.
		usable := total - headroom
		errs = append(errs,
			fitsTemporary("Engine.SpillBytes", c.Engine.SpillBytes, usable),
			fitsTemporary("Transactions.StagingBytes", c.Transactions.StagingBytes, usable),
			fitsTemporary("Cache.DiskBytes", c.Cache.DiskBytes, usable),
			fitsTemporary("TemporaryStorage.RaftBytes", c.TemporaryStorage.RaftBytes, usable),
		)
	}
	return errors.Join(errs...)
}

// positive returns an error naming field unless v is positive.
func positive[T constraints.Integer | time.Duration](field string, v T) error {
	if v > 0 {
		return nil
	}
	return fmt.Errorf("%s is not positive: %v", field, v)
}

// fitsTemporary returns an error naming field if v exceeds usable temporary storage.
func fitsTemporary(field string, v, usable int64) error {
	if v <= usable {
		return nil
	}
	return fmt.Errorf("%s %d exceeds usable temporary storage %d", field, v, usable)
}
