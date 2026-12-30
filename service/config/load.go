package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	configpb "github.com/element-of-surprise/iceflow/proto/config"
	storagepb "github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth/entra"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/internal/netaddr"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/types/known/durationpb"
)

// manifestLimit and componentLimit bound the bytes read from the manifest and from each component. They are parser
// bounds, not defaults for any deployment budget.
const (
	manifestLimit  = 64 * sizes.KiB
	componentLimit = 4 * sizes.MiB
)

// variant returns one body variant of a configuration record, or nil if the record holds another.
type variant[T any] func(*configpb.ConfigurationRecord) *T

// load implements Load once its options are resolved. A relative manifest path or temporary root override resolves
// against the working directory, which is read only when one is relative.
func load(ctx context.Context, path string, opts options) (ImConfig, error) {
	if err := ctx.Err(); err != nil {
		return ImConfig{}, fileError(ctx, err)
	}
	if err := checkPath(path); err != nil {
		return ImConfig{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("manifest path: %w", err))
	}
	var wd string
	if !filepath.IsAbs(path) || (opts.temporaryRoot != "" && !filepath.IsAbs(opts.temporaryRoot)) {
		cwd, err := os.Getwd()
		if err != nil {
			return ImConfig{}, fileError(ctx, fmt.Errorf("reading the working directory: %w", err))
		}
		wd = withSeparator(cwd)
	}
	dir, name := filepath.Split(resolve(wd, path))
	if !filepath.IsLocal(name) {
		return ImConfig{}, errors.ErrInvalidArgument(ctx, errors.New("manifest path does not end in a file name"))
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return ImConfig{}, fileError(ctx, fmt.Errorf("opening the manifest directory: %w", err))
	}
	c, err := loadIn(ctx, root, dir, name, wd, opts)
	if closeErr := root.Close(); closeErr != nil {
		err = withClose(ctx, err, fmt.Errorf("closing the manifest directory: %w", closeErr))
	}
	if err != nil {
		return ImConfig{}, err
	}
	return c.Immutable(), nil
}

// loadIn reads the manifest name and the components it references beneath root, whose path is dir, and returns the
// validated configuration they hold. dir and a nonempty wd end in a separator. Every error is classified.
func loadIn(ctx context.Context, root *os.Root, dir, name, wd string, opts options) (Config, error) {
	data, err := readInRoot(ctx, root, name, manifestLimit)
	if err != nil {
		return Config{}, fileError(ctx, fmt.Errorf("reading the manifest: %w", err))
	}
	m, err := decodeRecord(data, (*configpb.ConfigurationRecord).GetManifest)
	if err == nil {
		err = checkManifest(m)
	}
	if err != nil {
		return Config{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("manifest: %w", err))
	}
	node, err := readComponent(ctx, root, "node", m.GetNode(), (*configpb.ConfigurationRecord).GetNode)
	if err != nil {
		return Config{}, err
	}
	security, err := readComponent(ctx, root, "security", m.GetSecurity(), (*configpb.ConfigurationRecord).GetSecurity)
	if err != nil {
		return Config{}, err
	}
	resources, err := readComponent(ctx, root, "resources", m.GetResources(), (*configpb.ConfigurationRecord).GetResources)
	if err != nil {
		return Config{}, err
	}

	var c Config
	err = errors.Join(
		fromNode(&c, node, componentDir(dir, m.GetNode()), wd, opts),
		fromSecurity(ctx, &c, security, componentDir(dir, m.GetSecurity())),
		fromResources(ctx, &c, resources),
	)
	if err != nil {
		return Config{}, errors.ErrInvalidArgument(ctx, err)
	}
	return c, nil
}

// readComponent reads the component file ref names beneath root, verifies its SHA-256 over the bytes read, and only
// then decodes the record and returns the body that get selects.
func readComponent[T any](ctx context.Context, root *os.Root, name string, ref *configpb.ComponentRef, get variant[T]) (*T, error) {
	data, err := readInRoot(ctx, root, ref.GetPath(), componentLimit)
	if err != nil {
		return nil, fileError(ctx, fmt.Errorf("reading the %s component: %w", name, err))
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != ref.GetSha256() {
		return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("%s component does not match its manifest SHA-256", name))
	}
	body, err := decodeRecord(data, get)
	if err != nil {
		return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("%s component: %w", name, err))
	}
	return body, nil
}

// decodeRecord strictly decodes data as a version 1 configuration record and returns the body that get selects.
func decodeRecord[T any](data []byte, get variant[T]) (*T, error) {
	r := &configpb.ConfigurationRecord{}
	if err := decodeStrict(data, r); err != nil {
		return nil, err
	}
	if v := r.GetFormatVersion(); v != 1 {
		return nil, fmt.Errorf("format_version %d is not 1", v)
	}
	body := get(r)
	if body == nil {
		return nil, errors.New("record does not hold the expected body")
	}
	return body, nil
}

// checkManifest returns an error unless m references three distinct component files, each by a local path and the
// text form of a SHA-256 digest. Paths are compared exactly; a file reached by two spellings cannot hold two bodies.
func checkManifest(m *configpb.Manifest) error {
	refs := []struct {
		name string
		ref  *configpb.ComponentRef
	}{{"node", m.GetNode()}, {"security", m.GetSecurity()}, {"resources", m.GetResources()}}
	var errs []error
	seen := map[string]bool{}
	for _, r := range refs {
		p := r.ref.GetPath()
		switch {
		case r.ref == nil:
			errs = append(errs, fmt.Errorf("%s reference is missing", r.name))
		case checkPath(p) != nil || !filepath.IsLocal(p):
			errs = append(errs, fmt.Errorf("%s path is not a local path without a NUL byte", r.name))
		case !sha256Text(r.ref.GetSha256()):
			errs = append(errs, fmt.Errorf("%s sha256 is not 64 lowercase hexadecimal digits", r.name))
		case seen[p]:
			errs = append(errs, fmt.Errorf("%s path repeats another reference", r.name))
		}
		seen[p] = true
	}
	return errors.Join(errs...)
}

// fromNode sets c's node settings from n, whose file is in dir, and returns an error naming each invalid field. It
// checks a known credential mode's client ID with validateCredentials. A temporary root override replaces n's root,
// resolving against wd instead of dir. The root is not inspected.
func fromNode(c *Config, n *configpb.Node, dir, wd string, opts options) error {
	errs := []error{
		named("account_url", blobname.AccountURL(n.GetAccountUrl())),
		named("container", blobname.Container(n.GetContainer())),
		named("prefix", blobname.Prefix(n.GetPrefix())),
		named("public_listener", checkListener(n.GetPublicListener())),
		named("admin_listener", checkListener(n.GetAdminListener())),
	}
	c.AccountURL, c.Container, c.Prefix = n.GetAccountUrl(), n.GetContainer(), n.GetPrefix()
	c.ManagedIdentityClientID = n.GetManagedIdentityClientId()
	switch mode := n.GetCredentialMode(); mode {
	case configpb.CredentialMode_CREDENTIAL_MODE_DEFAULT_CHAIN:
		c.CredentialMode = blob.CredentialDefaultChain
		errs = append(errs, validateCredentials(*c))
	case configpb.CredentialMode_CREDENTIAL_MODE_MANAGED_IDENTITY:
		c.CredentialMode = blob.CredentialManagedIdentity
		errs = append(errs, validateCredentials(*c))
	default:
		errs = append(errs, fmt.Errorf("credential_mode %v is not a supported credential mode", mode))
	}
	c.PublicEndpoint, c.AdminEndpoint = n.GetPublicListener(), n.GetAdminListener()
	c.TemporaryRoot = resolve(dir, n.GetTemporaryRoot())
	if opts.temporaryRoot != "" {
		c.TemporaryRoot = resolve(wd, opts.temporaryRoot)
	}
	errs = append(errs, named("temporary_root", checkPath(c.TemporaryRoot)))
	if n.GetLocal() == nil {
		errs = append(errs, errors.New("local is missing"))
	} else {
		var err error
		c.Local, err = fromMember(n.GetLocal())
		errs = append(errs, named("local", err))
	}
	members, err := fromMembers(n.GetBootstrapMembers())
	c.Members = immutable.NewSlice(members)
	return errors.Join(append(errs, err)...)
}

// fromMembers converts the bootstrap members, which must be a nonempty list whose node IDs, process incarnations,
// replica IDs, endpoints and Raft endpoints are each unique. Their order is kept.
func fromMembers(ms []*storagepb.Member) ([]cluster.Member, error) {
	if len(ms) == 0 {
		return nil, errors.New("bootstrap_members is empty")
	}
	var (
		errs                                    []error
		members                                 = make([]cluster.Member, 0, len(ms))
		nodes, incarnations, endpoints, rafters = map[string]bool{}, map[string]bool{}, map[string]bool{}, map[string]bool{}
		replicas                                = map[uint64]bool{}
	)
	for i, m := range ms {
		field := fmt.Sprintf("bootstrap_members[%d]", i)
		member, err := fromMember(m)
		errs = append(errs, named(field, err),
			unique(nodes, field+".node_id", m.GetNodeId()),
			unique(incarnations, field+".process_incarnation", m.GetProcessIncarnation()),
			unique(replicas, field+".replica_id", m.GetReplicaId()),
			unique(endpoints, field+".endpoint", m.GetEndpoint()),
			unique(rafters, field+".raft_endpoint", m.GetRaftEndpoint()),
		)
		members = append(members, member)
	}
	return members, errors.Join(errs...)
}

// fromMember converts a configured member description. Its node ID is a nonempty name, not a UUID. The member has
// no live state, generation or epoch: configuration describes a candidate and grants it no membership.
func fromMember(m *storagepb.Member) (cluster.Member, error) {
	var errs []error
	if m.GetNodeId() == "" {
		errs = append(errs, errors.New("node_id is empty"))
	}
	if !canonicalUUID(m.GetProcessIncarnation()) {
		errs = append(errs, errors.New("process_incarnation is not a canonical lowercase non-nil UUID"))
	}
	errs = append(errs,
		positive("replica_id", m.GetReplicaId()),
		positive("weight", m.GetWeight()),
		named("endpoint", checkEndpoint(m.GetEndpoint())),
		named("raft_endpoint", checkEndpoint(m.GetRaftEndpoint())),
	)
	owner := model.Owner{
		Node: model.NodeID(m.GetNodeId()), Incarnation: m.GetProcessIncarnation(), ReplicaID: m.GetReplicaId(),
		Endpoint: m.GetEndpoint(),
	}
	return cluster.Member{Owner: owner, RaftEndpoint: m.GetRaftEndpoint(), Weight: m.GetWeight()}, errors.Join(errs...)
}

// fromSecurity sets c's security settings from s, whose file is in dir, and returns an error naming each invalid
// field. Relative paths resolve against dir; the files they name are not read, and no issuer URL is fetched.
func fromSecurity(ctx context.Context, c *Config, s *configpb.Security, dir string) error {
	c.CertificateFile = resolve(dir, s.GetCertificateFile())
	c.PrivateKeyFile = resolve(dir, s.GetPrivateKeyFile())
	c.ClientCAFile = resolve(dir, s.GetClientCaFile())
	errs := []error{
		named("certificate_file", checkPath(c.CertificateFile)),
		named("private_key_file", checkPath(c.PrivateKeyFile)),
	}
	if c.ClientCAFile != "" {
		errs = append(errs, named("client_ca_file", checkPath(c.ClientCAFile)))
	}

	if len(s.GetIssuers()) == 0 {
		errs = append(errs, errors.New("issuers is empty"))
	}
	issuers := make([]entra.Issuer, 0, len(s.GetIssuers()))
	type acceptance struct{ tenant, url, audience string }
	type origin struct{ tenant, url string }
	seenIssuers := map[acceptance]bool{}
	discovery := map[origin]string{}
	for i, is := range s.GetIssuers() {
		field := fmt.Sprintf("issuers[%d]", i)
		issuer := entra.Issuer{TenantID: is.GetTenantId(), URL: is.GetUrl(), Audience: is.GetAudience(), DiscoveryURL: is.GetDiscoveryUrl()}
		errs = append(errs, named(field, issuer.Validate(ctx)), unique(seenIssuers, field, acceptance{issuer.TenantID, issuer.URL, issuer.Audience}))
		o := origin{issuer.TenantID, issuer.URL}
		if d, ok := discovery[o]; ok && d != issuer.DiscoveryURL {
			errs = append(errs, fmt.Errorf("%s: discovery_url differs from an earlier entry's for the same tenant_id and url", field))
		}
		discovery[o] = issuer.DiscoveryURL
		issuers = append(issuers, issuer)
	}

	if len(s.GetAdministrators()) == 0 {
		errs = append(errs, errors.New("administrators is empty"))
	}
	admins := make([]model.Principal, 0, len(s.GetAdministrators()))
	seenAdmins := map[model.Principal]bool{}
	for i, a := range s.GetAdministrators() {
		field := fmt.Sprintf("administrators[%d]", i)
		p := model.Principal{Provider: a.GetProvider(), TenantID: a.GetTenantId(), SubjectID: a.GetSubjectId()}
		errs = append(errs, named(field, checkPrincipal(p)), unique(seenAdmins, field, p))
		admins = append(admins, p)
	}

	roots := make([]string, 0, len(s.GetRecoveryTrustRoots()))
	seenRoots := map[string]bool{}
	for i, root := range s.GetRecoveryTrustRoots() {
		field := fmt.Sprintf("recovery_trust_roots[%d]", i)
		root = resolve(dir, root)
		errs = append(errs, named(field, checkPath(root)), unique(seenRoots, field, root))
		roots = append(roots, root)
	}
	c.Issuers, c.Administrators, c.TrustRoots = immutable.NewSlice(issuers), immutable.NewSlice(admins), immutable.NewSlice(roots)
	return errors.Join(errs...)
}

// checkPrincipal applies the persisted iceflow.Principal rules, as model does: every component is nonempty valid
// UTF-8, and an Entra principal names its tenant and subject by canonical UUID. Other providers' identities are kept
// as given.
func checkPrincipal(p model.Principal) error {
	for _, s := range []string{p.Provider, p.TenantID, p.SubjectID} {
		if s == "" || !utf8.ValidString(s) {
			return errors.New("provider, tenant_id and subject_id are not all nonempty valid UTF-8")
		}
	}
	if p.Provider == "entra" && (!canonicalUUID(p.TenantID) || !canonicalUUID(p.SubjectID)) {
		return errors.New("entra tenant_id and subject_id are not canonical lowercase non-nil UUIDs")
	}
	return nil
}

// fromResources sets c's resource limits and clock declaration from r without loss or defaults and returns an error
// naming each missing message and each value that is missing or does not fit its Go type. Only when every value
// converts does it check them with validateResources, which would otherwise repeat those errors as zero values, and
// only when those limits are valid does it check the clock declaration with catalogClock, whose policy depends on
// Lifetimes.ExpiryUncertainty. ctx is used only to classify catalogClock's errors.
func fromResources(ctx context.Context, c *Config, r *configpb.Resources) error {
	var cv converter
	if g := r.GetEngine(); cv.present("engine", g != nil) {
		c.Engine = engine.Limits{
			MemoryBytes: g.GetMemoryBytes(),
			SpillBytes:  g.GetSpillBytes(),
			Threads:     cv.count("engine.threads", g.GetThreads()),
			PageRows:    cv.count("engine.page_rows", g.GetPageRows()),
			PageBytes:   g.GetPageBytes(),
		}
	}
	if g := r.GetCompiler(); cv.present("compiler", g != nil) {
		c.Compiler = compile.Limits{
			Depth: cv.count("compiler.depth", g.GetDepth()),
			Nodes: cv.count("compiler.nodes", g.GetNodes()),
		}
	}
	if g := r.GetIntegrity(); cv.present("integrity", g != nil) {
		c.Integrity = integrity.Limits{
			Constraints:  cv.count("integrity.constraints", g.GetConstraints()),
			Dependencies: cv.count("integrity.dependencies", g.GetDependencies()),
			CascadeDepth: cv.count("integrity.cascade_depth", g.GetCascadeDepth()),
			CascadeRows:  g.GetCascadeRows(),
			CascadeBytes: g.GetCascadeBytes(),
			ScanBytes:    g.GetScanBytes(),
		}
	}
	if g := r.GetCache(); cv.present("cache", g != nil) {
		// A present zero disables the disk tier; only an absent value is missing.
		cv.present("cache.disk_bytes", g.DiskBytes != nil)
		c.Cache = CacheLimits{
			MemoryBytes: g.GetMemoryBytes(),
			DiskBytes:   g.GetDiskBytes(),
			Handles:     cv.count("cache.handles", g.GetHandles()),
			Flights:     cv.count("cache.flights", g.GetFlights()),
			Waiters:     cv.count("cache.waiters", g.GetWaiters()),
			Entries:     cv.count("cache.entries", g.GetEntries()),
		}
	}
	if g := r.GetCursors(); cv.present("cursors", g != nil) {
		c.Cursors = query.Limits{
			PerPrincipal: cv.count("cursors.per_principal", g.GetPerPrincipal()),
			PerInstance:  cv.count("cursors.per_instance", g.GetPerInstance()),
			Rows:         cv.count("cursors.rows", g.GetRows()),
			Bytes:        g.GetBytes(),
			Idle:         cv.duration("cursors.idle", g.GetIdle()),
			Lifetime:     cv.duration("cursors.lifetime", g.GetLifetime()),
			CloseTimeout: cv.duration("cursors.close_timeout", g.GetCloseTimeout()),
		}
	}
	if g := r.GetLifetimes(); cv.present("lifetimes", g != nil) {
		c.Lifetimes = LifetimeLimits{
			Readers:           cv.count("lifetimes.readers", g.GetReaders()),
			Writers:           cv.count("lifetimes.writers", g.GetWriters()),
			PublicationQueue:  cv.count("lifetimes.publication_queue", g.GetPublicationQueue()),
			ExpiryUncertainty: cv.duration("lifetimes.expiry_uncertainty", g.GetExpiryUncertainty()),
			PairedSection:     cv.duration("lifetimes.paired_section", g.GetPairedSection()),
			HardDeadline:      cv.duration("lifetimes.hard_deadline", g.GetHardDeadline()),
			PublicationWait:   cv.duration("lifetimes.publication_wait", g.GetPublicationWait()),
			LeaseAcquisitions: cv.count("lifetimes.lease_acquisitions", g.GetLeaseAcquisitions()),
		}
	}
	if g := r.GetRetention(); cv.present("retention", g != nil) {
		c.Retention = Retention{
			History:       cv.duration("retention.history", g.GetHistory()),
			ResultPayload: cv.duration("retention.result_payload", g.GetResultPayload()),
			OrphanGrace:   cv.duration("retention.orphan_grace", g.GetOrphanGrace()),
			IcebergAge:    cv.duration("retention.iceberg_age", g.GetIcebergAge()),
			IcebergCount:  cv.count("retention.iceberg_count", g.GetIcebergCount()),
			ControlBytes:  g.GetControlBytes(),
		}
	}
	if g := r.GetTransactions(); cv.present("transactions", g != nil) {
		c.Transactions = transaction.Limits{
			Operations:   cv.count("transactions.operations", g.GetOperations()),
			RequestBytes: g.GetRequestBytes(),
			ResultRows:   cv.count("transactions.result_rows", g.GetResultRows()),
			ResultBytes:  g.GetResultBytes(),
			StagingBytes: g.GetStagingBytes(),
			Deadline:     cv.duration("transactions.deadline", g.GetDeadline()),
		}
	}
	if g := r.GetIndex(); cv.present("index", g != nil) {
		c.IndexRunBytes, c.IndexRuns = g.GetRunBytes(), cv.count("index.runs", g.GetRuns())
		c.IndexKeyBytes, c.IndexCodec = g.GetKeyBytes(), g.GetCodecVersion()
	}
	if g := r.GetTemporaryStorage(); cv.present("temporary_storage", g != nil) {
		c.TemporaryStorage = TemporaryStorageLimits{
			TotalBytes: g.GetTotalBytes(), HeadroomBytes: g.GetHeadroomBytes(), RaftBytes: g.GetRaftBytes(),
		}
	}
	if g := r.GetClock(); cv.present("clock", g != nil) {
		c.Clock = ClockLimits{
			MaxSampleAge:           cv.duration("clock.max_sample_age", g.GetMaxSampleAge()),
			HostSuspensionDisabled: g.GetHostSuspensionDisabled(),
		}
		// A present zero is a meaningful bound for both of these; only an absent value is missing. A bound whose
		// conversion fails stays unset, and its recorded error ends fromResources.
		if d, err := toDuration(g.GetServerTimeError()); err != nil {
			cv.errs = append(cv.errs, named("clock.server_time_error", err))
		} else {
			c.Clock.ServerTimeError = c.Clock.ServerTimeError.Set(int64(d))
		}
		if cv.present("clock.max_rate_error_ppm", g.MaxRateErrorPpm != nil) {
			c.Clock.MaxRateErrorPPM = c.Clock.MaxRateErrorPPM.Set(g.GetMaxRateErrorPpm())
		}
	}
	c.QueryConcurrency = cv.count("query_concurrency", r.GetQueryConcurrency())
	c.UploadConcurrency = cv.count("upload_concurrency", r.GetUploadConcurrency())
	c.FetchTimeout = cv.duration("fetch_timeout", r.GetFetchTimeout())
	c.UploadTimeout = cv.duration("upload_timeout", r.GetUploadTimeout())
	c.ResolutionTimeout = cv.duration("resolution_timeout", r.GetResolutionTimeout())
	c.MaintenanceInterval = cv.duration("maintenance_interval", r.GetMaintenanceInterval())
	if err := errors.Join(cv.errs...); err != nil {
		return err
	}
	if err := validateResources(*c); err != nil {
		return err
	}
	_, err := catalogClock(ctx, c.Lifetimes.ExpiryUncertainty, c.Clock)
	return named("clock", err)
}

// converter copies wire values to their Go types without loss, collecting an error naming each missing message and
// each value that is missing or does not fit.
type converter struct{ errs []error }

// present records an error naming field unless ok, which it returns.
func (cv *converter) present(field string, ok bool) bool {
	if !ok {
		cv.errs = append(cv.errs, fmt.Errorf("%s is missing", field))
	}
	return ok
}

// count returns v as an int, recording an error naming field if v does not fit (see toInt).
func (cv *converter) count(field string, v uint64) int {
	n, err := toInt(v)
	cv.errs = append(cv.errs, named(field, err))
	return n
}

// duration returns d as a time.Duration, recording an error naming field if d is missing, invalid or out of range
// (see toDuration).
func (cv *converter) duration(field string, d *durationpb.Duration) time.Duration {
	v, err := toDuration(d)
	cv.errs = append(cv.errs, named(field, err))
	return v
}

// checkListener returns an error unless s is a valid listen address. The host may be empty or a
// wildcard address, which binds every interface.
func checkListener(s string) error {
	return netaddr.Listener(s)
}

// checkEndpoint returns an error unless s is a valid advertised address: one whose host is neither
// empty nor a wildcard (unspecified) address and whose port is not 0.
func checkEndpoint(s string) error {
	return netaddr.Endpoint(s)
}

// checkPath returns an error unless p is a nonempty path of valid UTF-8 without a NUL byte. p is neither cleaned nor
// inspected.
func checkPath(p string) error {
	switch {
	case p == "":
		return errors.New("path is empty")
	case !utf8.ValidString(p):
		return errors.New("path is not valid UTF-8")
	case strings.IndexByte(p, 0) >= 0:
		return errors.New("path contains a NUL byte")
	}
	return nil
}

// resolve returns p if it is empty or absolute, and otherwise p beneath dir, which ends in a separator. It joins the
// text without cleaning it, so .. and symbolic links in p keep their meaning.
func resolve(dir, p string) string {
	if p == "" || filepath.IsAbs(p) {
		return p
	}
	return dir + p
}

// withSeparator returns dir ending in a separator.
func withSeparator(dir string) string {
	if dir == "" || os.IsPathSeparator(dir[len(dir)-1]) {
		return dir
	}
	return dir + string(filepath.Separator)
}

// componentDir returns the directory, ending in a separator, of the component that ref names in the manifest
// directory dir. It is the directory of the path as written, not of any symbolic link's target.
func componentDir(dir string, ref *configpb.ComponentRef) string {
	sub, _ := filepath.Split(ref.GetPath())
	return dir + sub
}

// sha256Text reports whether s is the text form of a SHA-256 digest: 64 lowercase hexadecimal digits.
func sha256Text(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == sha256.Size && hex.EncodeToString(b) == s
}

// named prefixes a non-nil err with field.
func named(field string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", field, err)
}

// unique records key in seen, returning an error naming field if it was already there.
func unique[K comparable](seen map[K]bool, field string, key K) error {
	if seen[key] {
		return fmt.Errorf("%s repeats an earlier entry", field)
	}
	seen[key] = true
	return nil
}

// fileError classifies a failure to read the configuration files, keeping err as the cause. An error that is already
// classified, such as one from withClose, keeps its classification, which a later cause such as a close failure
// cannot change. Cancellation and an expired deadline keep their own types. A stalled read is TemporaryUnavailable.
// For operating-system errors a missing file is NotFound, denied access is permanent Unauthorized, an invalid path
// is InvalidArgument and a known transient condition is TemporaryUnavailable. An unexpected errno is Internal.
// Remaining errors without an errno are treated as invalid input, such as an irregular or oversized file.
func fileError(ctx context.Context, err error) error {
	if e, ok := errors.AsType[errors.Error](err); ok {
		return errors.E(ctx, e.Category, e.Type, err)
	}
	switch {
	case errors.Is(err, context.Canceled):
		return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	case errors.Is(err, io.ErrNoProgress):
		return errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, err)
	}
	errno, ok := errors.AsType[syscall.Errno](err)
	if !ok {
		return errors.ErrInvalidArgument(ctx, err)
	}
	switch errno {
	case syscall.ENOENT:
		return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, err)
	case syscall.EACCES, syscall.EPERM:
		return errors.E(ctx, errors.CatStorage, errors.TypeUnauthorized, errors.Join(err, errors.ErrPermanent))
	case syscall.ENOTDIR, syscall.ELOOP, syscall.ENAMETOOLONG:
		return errors.ErrInvalidArgument(ctx, err)
	case syscall.EINTR, syscall.EAGAIN, syscall.EIO, syscall.EBUSY, syscall.EMFILE, syscall.ENFILE, syscall.ENOMEM,
		syscall.ETIMEDOUT:
		return errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, err)
	}
	return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
}

// withClose joins closeErr, a failure to close a file or directory, to err, keeping both as causes, and classifies
// the result as fileError classifies err alone, so a cleanup failure never changes an earlier error's classification.
// If err is nil, closeErr is classified alone.
func withClose(ctx context.Context, err, closeErr error) error {
	if err == nil {
		return fileError(ctx, closeErr)
	}
	err = fileError(ctx, err)
	e, _ := errors.AsType[errors.Error](err)
	return errors.E(ctx, e.Category, e.Type, errors.Join(err, closeErr))
}
