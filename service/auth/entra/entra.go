// Package entra authenticates the Microsoft Entra ID app-only access tokens that managed identities and service
// principals present as bearer credentials, against a configured set of trusted tenants, issuers and audiences.
//
// A token proves the principal {Provider: "entra", TenantID: tid, SubjectID: oid} only when it is an RS256 JWS that
// verifies under a current signing key of the configured issuer, and its claims name that issuer and tenant exactly,
// one accepted audience, version "1.0" or "2.0", a canonical lowercase non-nil object ID, an expiry and a not-before
// time that hold at the moment of validation with no added leeway, and the app-only marker idtyp "app", and it has no
// delegated scp claim. Entra omits idtyp unless the resource application requests it as an optional claim, so a
// deployment must configure that optional claim on its Iceflow application registration. Roles, groups, sub, appid
// and azp confer nothing.
//
// Signing keys come only from the configured issuer's HTTPS discovery document and the key set it names on the same
// origin; nothing in a token selects a URL. Keys are cached in memory per trusted issuer and fetched on demand, as
// Provider documents.
package entra

import (
	"bytes"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/internal/input"
	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/golang-jwt/jwt/v5"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// name is the provider name of every principal a Provider establishes.
const name = "entra"

const (
	// maxToken bounds a bearer token's length.
	maxToken = 16 * sizes.KiB
	// maxMetadata bounds a discovery document's length.
	maxMetadata = 64 * sizes.KiB
	// maxKeySet bounds a key set document's length.
	maxKeySet = 256 * sizes.KiB
	// maxKeys bounds the number of keys a key set document lists, usable or not.
	maxKeys = 64
	// maxKeyID bounds a key ID's length.
	maxKeyID = 256
	// minKeyBits and maxKeyBits bound an RSA signing key's modulus.
	minKeyBits, maxKeyBits = 2048, 4096

	// refreshAfter is how long after a successful fetch the next use of an issuer's keys refetches them.
	refreshAfter = time.Hour
	// validFor is how long after a successful fetch an issuer's keys may verify tokens, whether or not later
	// refreshes fail.
	validFor = 24 * time.Hour
	// cooldown is the least time between fetch attempts for one issuer, successful or not, whatever key ID a token
	// names.
	cooldown = 5 * time.Minute
	// fetchTimeout bounds one fetch of an issuer's discovery document and key set.
	fetchTimeout = 10 * time.Second
)

// Issuer is one accepted (tenant, issuer, audience) combination. Several Issuers may share a tenant and issuer to
// accept several audiences; they must then agree on DiscoveryURL.
type Issuer struct {
	// TenantID is the tenant, a canonical lowercase non-nil UUID that a token's tid claim must equal.
	TenantID string
	// URL is the issuer, an absolute HTTPS URL without credentials, query or fragment that a token's iss claim must
	// equal exactly, such as "https://login.microsoftonline.com/<tenant>/v2.0" for v2.0 tokens or
	// "https://sts.windows.net/<tenant>/" for v1.0 tokens.
	URL string
	// Audience is nonempty valid UTF-8 that a token's single aud claim must equal exactly.
	Audience string
	// DiscoveryURL is the issuer's OpenID Connect discovery document, an absolute HTTPS URL without credentials,
	// query or fragment. Empty means URL, less one trailing slash, followed by "/.well-known/openid-configuration",
	// which is right for v2.0 issuers. A v1.0 or sovereign-cloud issuer whose metadata is elsewhere, such as
	// "https://login.microsoftonline.com/<tenant>/.well-known/openid-configuration" for "https://sts.windows.net/<tenant>/",
	// names it here. The document's issuer must equal URL.
	DiscoveryURL string
}

// Validate checks i without any network access: TenantID is a canonical lowercase non-nil UUID, URL and any
// DiscoveryURL are absolute HTTPS URLs with a host and without credentials, query or fragment. An explicit port
// must be in the range 1 through 65535. Audience is nonempty valid UTF-8. An invalid Issuer is a permanent
// InvalidArgument error.
func (i Issuer) Validate(ctx context.Context) error {
	var errs []error
	if !uuidtext.ValidID(i.TenantID) {
		errs = append(errs, errors.New("tenant ID is not a canonical lowercase non-nil UUID"))
	}
	if err := checkURL(i.URL); err != nil {
		errs = append(errs, fmt.Errorf("issuer URL %w", err))
	}
	if i.Audience == "" || !utf8.ValidString(i.Audience) {
		errs = append(errs, errors.New("audience is not nonempty valid UTF-8"))
	}
	if i.DiscoveryURL != "" {
		if err := checkURL(i.DiscoveryURL); err != nil {
			errs = append(errs, fmt.Errorf("discovery URL %w", err))
		}
	}
	if len(errs) > 0 {
		return errors.ErrInvalidArgument(ctx, errors.Join(errs...))
	}
	return nil
}

// discovery returns i's effective discovery document URL.
func (i Issuer) discovery() string {
	if i.DiscoveryURL != "" {
		return i.DiscoveryURL
	}
	return strings.TrimSuffix(i.URL, "/") + "/.well-known/openid-configuration"
}

// checkURL returns an error unless s is valid UTF-8 and an absolute HTTPS URL with a nonempty hostname and no credentials,
// query or fragment. An explicit port must be a usable TCP destination port.
func checkURL(s string) error {
	if !utf8.ValidString(s) {
		return errors.New("is not valid UTF-8")
	}
	u, err := url.Parse(s)
	switch {
	case err != nil:
		return errors.New("does not parse")
	case u.Scheme != "https" || u.Hostname() == "" || u.Opaque != "":
		return errors.New("is not an absolute HTTPS URL")
	case u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(s, "#"):
		return errors.New("has credentials, a query or a fragment")
	}
	if port := u.Port(); port != "" || strings.HasSuffix(u.Host, ":") {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return errors.New("has a port outside 1 through 65535")
		}
	}
	return nil
}

// NewArgs are the arguments to New.
type NewArgs struct {
	// Issuers are the accepted combinations, which must be nonempty, each valid as Issuer.Validate checks, with no
	// repeated (TenantID, URL, Audience) and one DiscoveryURL for each (TenantID, URL).
	Issuers immutable.Slice[Issuer]
}

// trustKey identifies a trust entry by the token claims that select it.
type trustKey struct{ issuer, tenant string }

func (a NewArgs) validate(ctx context.Context) error {
	if a.Issuers.Len() == 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("no Entra issuer is configured"))
	}
	type triple struct{ tenant, url, audience string }
	seen := make(map[triple]bool, a.Issuers.Len())
	discovery := make(map[trustKey]string, a.Issuers.Len())
	for n, i := range a.Issuers.All() {
		if err := i.Validate(ctx); err != nil {
			return errors.ErrInvalidArgument(ctx, fmt.Errorf("issuer %d: %w", n, err))
		}
		t := triple{i.TenantID, i.URL, i.Audience}
		if seen[t] {
			return errors.ErrInvalidArgument(ctx, fmt.Errorf("issuer %d repeats a tenant, issuer and audience", n))
		}
		seen[t] = true
		k := trustKey{issuer: i.URL, tenant: i.TenantID}
		if d, ok := discovery[k]; ok && d != i.DiscoveryURL {
			return errors.ErrInvalidArgument(ctx, fmt.Errorf("issuer %d conflicts with the discovery URL of its tenant and issuer", n))
		}
		discovery[k] = i.DiscoveryURL
	}
	return nil
}

// options are New's optional replacements. The zero value replaces nothing: New fetches with a client of the default
// transport.
type options struct {
	// client, when set, replaces the default client.
	client *http.Client
}

// Option changes one of New's optional settings and returns the updated options. Options are optional and applied in
// order; a later option replaces the setting of an earlier one of the same kind.
type Option func(options) (options, error)

// WithClient replaces the default client, which has the default transport, that fetches discovery documents and key
// sets; the last WithClient wins. client must not be nil. A nil Transport selects the HTTP default, but a typed-nil
// Transport is invalid. New copies the client, and the provider's copy never follows
// redirects or keeps cookies; any Timeout client has still applies.
func WithClient(client *http.Client) Option {
	return func(o options) (options, error) {
		if client == nil {
			return o, errors.New("WithClient: nil client")
		}
		if client.Transport != nil && required.Missing(client.Transport) {
			return o, errors.New("WithClient: typed-nil transport")
		}
		o.client = client
		return o, nil
	}
}

// Provider is the auth.Provider for Entra bearer tokens. It is safe for concurrent use.
//
// Each trusted (tenant, issuer) has its own in-memory signing key cache, shared by its audiences. A token whose issuer
// has no keys, or keys fetched an hour or more ago, or that names a key ID the cached keys lack, fetches the issuer's
// discovery document and key set again, unless the issuer's last attempt, successful or not, was under five minutes
// ago. Concurrent callers share one fetch per issuer, which has its own deadline and continues if they leave. A
// successful fetch replaces the cached keys outright. When a refresh fails, keys fetched under 24 hours ago keep
// verifying tokens, and the failure is logged as a warning; keys are never used 24 hours or more after their fetch.
// Until a later refresh succeeds, a key ID the cached keys lack stays undecided rather than rejected. Nothing runs in
// the background, and a token never names a URL the provider fetches.
type Provider struct {
	// trusts are the trust entries, selected by a token's iss and tid claims.
	trusts immutable.Map[trustKey, *trust]
	// client is the provider's own copy of the WithClient client, or of a default client.
	client *http.Client
	// flight shares one fetch per trust entry among concurrent callers.
	flight sync.Flight[*trust, *keySet]

	// now returns the current time; tests replace it before first use.
	now func() time.Time
	// timeout bounds one fetch; tests replace it before first use.
	timeout time.Duration
}

// trust is one trusted (tenant, issuer) and its signing key cache.
type trust struct {
	issuer, tenant string
	// discovery is the effective discovery document URL.
	discovery string
	// audiences are the accepted audiences.
	audiences immutable.Set[string]
	// keys is the cache state, never nil; a refresh replaces it whole.
	keys sync.AtomicValue[*keySet]
}

// keySet is an immutable signing key cache state.
type keySet struct {
	// keys are the issuer's usable signing keys by key ID. Nothing modifies the keys.
	keys immutable.Map[string, *rsa.PublicKey]
	// fetched is when keys were fetched, or zero if never.
	fetched time.Time
	// attempted is when the last fetch was attempted, or zero if never.
	attempted time.Time
	// failed is whether the last attempted fetch failed, so keys may lack the issuer's current keys.
	failed bool
}

// valid reports whether ks's keys may verify tokens at now.
func (ks *keySet) valid(now time.Time) bool {
	return !ks.fetched.IsZero() && now.Before(ks.fetched.Add(validFor))
}

// mayFetch reports whether the cooldown after ks's last attempt has passed at now.
func (ks *keySet) mayFetch(now time.Time) bool {
	return ks.attempted.IsZero() || !now.Before(ks.attempted.Add(cooldown))
}

// New returns a Provider of args and options. It validates them, as NewArgs and Option document, without any network
// access; invalid args or a nil or invalid option are a permanent InvalidArgument error. The provider keeps its own
// copies of the issuers and client. Cancellation observed before options, after an option, or while building
// the issuer registry returns a classified context error and no provider.
func New(ctx context.Context, args NewArgs, options ...Option) (*Provider, error) {
	o, err := resolveOptions(ctx, options)
	if err != nil {
		return nil, err
	}
	if err := args.validate(ctx); err != nil {
		return nil, err
	}
	client := &http.Client{}
	if o.client != nil {
		*client = *o.client
	}
	client.Jar = nil
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	audiences := make(map[trustKey][]string, args.Issuers.Len())
	trusts := make(map[trustKey]*trust, args.Issuers.Len())
	for _, i := range args.Issuers.All() {
		if err := ctx.Err(); err != nil {
			return nil, contextError(ctx, err)
		}
		k := trustKey{issuer: i.URL, tenant: i.TenantID}
		audiences[k] = append(audiences[k], i.Audience)
		if trusts[k] == nil {
			trusts[k] = &trust{issuer: i.URL, tenant: i.TenantID, discovery: i.discovery()}
		}
	}
	for k, t := range trusts {
		t.audiences = immutable.NewSet(audiences[k])
		t.keys.Store(&keySet{})
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	return &Provider{trusts: immutable.NewMap(trusts), client: client, now: time.Now, timeout: fetchTimeout}, nil
}

// resolveOptions applies opts in order to the zero options, passing each option the previous option's result. The
// first nil or failing option stops resolution. Cancellation on entry or when an option returns takes precedence.
func resolveOptions(ctx context.Context, opts []Option) (options, error) {
	var resolved options
	if err := ctx.Err(); err != nil {
		return options{}, contextError(ctx, err)
	}
	for _, opt := range opts {
		if opt == nil {
			return options{}, errors.ErrInvalidArgument(ctx, errors.New("nil Option"))
		}
		next, err := opt(resolved)
		if done := ctx.Err(); done != nil {
			return options{}, contextError(ctx, done)
		}
		if err != nil {
			return options{}, errors.ErrInvalidArgument(ctx, err)
		}
		resolved = next
	}
	return resolved, nil
}

// Name returns "entra".
func (p *Provider) Name() string { return name }

// CanHandle reports whether credential is a bearer credential, its scheme matched case-insensitively, whose token is
// a compact JWS of three nonempty unpadded base64url segments no longer than 16 KiB. It does no I/O.
func (p *Provider) CanHandle(credential auth.Credential) bool {
	if !strings.EqualFold(credential.Scheme, "Bearer") || len(credential.Token) > maxToken {
		return false
	}
	segments, length := 1, 0
	for i := 0; i < len(credential.Token); i++ {
		switch c := credential.Token[i]; {
		case c == '.':
			if length == 0 {
				return false
			}
			segments, length = segments+1, 0
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9', c == '-', c == '_':
			length++
		default:
			return false
		}
	}
	return segments == 3 && length > 0
}

// Authenticate verifies credential, as the package documents, and returns the service principal it proves.
//
// A credential that proves no principal is a permanent TypeUnauthenticated error, including a token whose key ID the
// issuer's current keys, as last fetched successfully, lack. When the issuer has no keys that may verify tokens,
// because fetching them failed or is cooling down after a failure, or the token's key ID is not a cached key and the
// last refresh failed, the error is a retryable TypeTemporaryUnavailable. A done ctx returns its
// retryable cancellation or deadline error, even if a shared fetch it waited on completes; the fetch continues for
// any other caller. No error includes the credential or a claim value.
func (p *Provider) Authenticate(ctx context.Context, credential auth.Credential) (model.Principal, error) {
	if err := ctx.Err(); err != nil {
		return model.Principal{}, contextError(ctx, err)
	}
	if !p.CanHandle(credential) {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("credential is not a bearer JWS"))
	}

	unverified := jwt.MapClaims{}
	token, _, err := jwt.NewParser().ParseUnverified(credential.Token, unverified)
	if err != nil {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token is malformed"))
	}
	iss, _ := unverified["iss"].(string)
	tid, _ := unverified["tid"].(string)
	t, ok := p.trusts.Get(trustKey{issuer: iss, tenant: tid})
	if !ok {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token issuer and tenant are not trusted"))
	}
	kid, _ := token.Header["kid"].(string)
	_, crit := token.Header["crit"]
	switch {
	case token.Header["alg"] != jwt.SigningMethodRS256.Alg():
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token is not signed with RS256"))
	case kid == "" || len(kid) > maxKeyID:
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token has no valid key ID"))
	case crit:
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token has critical header extensions"))
	}

	key, err := p.key(ctx, t, kid)
	if err != nil {
		return model.Principal{}, err
	}
	claims := jwt.MapClaims{}
	parser := jwt.NewParser(
		jwt.WithValidMethods([]string{jwt.SigningMethodRS256.Alg()}), jwt.WithIssuer(t.issuer),
		jwt.WithExpirationRequired(), jwt.WithNotBeforeRequired(), jwt.WithLeeway(0), jwt.WithTimeFunc(p.now),
		jwt.WithStrictDecoding(),
	)
	if _, err := parser.ParseWithClaims(credential.Token, claims, func(*jwt.Token) (any, error) { return key, nil }); err != nil {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token signature, issuer or validity is not valid"))
	}
	principal, err := t.principal(ctx, claims)
	if err != nil {
		return model.Principal{}, err
	}
	if err := ctx.Err(); err != nil {
		return model.Principal{}, contextError(ctx, err)
	}
	return principal, nil
}

// principal returns the principal of verified claims, which already have t's issuer and valid exp and nbf.
func (t *trust) principal(ctx context.Context, claims jwt.MapClaims) (model.Principal, error) {
	tid, _ := claims["tid"].(string)
	oid, _ := claims["oid"].(string)
	ver, _ := claims["ver"].(string)
	idtyp, _ := claims["idtyp"].(string)
	_, scp := claims["scp"]
	aud, err := claims.GetAudience()
	switch {
	case err != nil || len(aud) != 1 || !t.audiences.Contains(aud[0]):
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token audience is not exactly one accepted audience"))
	case tid != t.tenant:
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token tenant is not the issuer's"))
	case ver != "1.0" && ver != "2.0":
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token version is not 1.0 or 2.0"))
	case idtyp != "app" || scp:
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token is not an app-only token"))
	}
	principal := model.Principal{Provider: name, TenantID: tid, SubjectID: oid}
	if principal.Validate(ctx) != nil {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("token object ID is not a canonical lowercase non-nil UUID"))
	}
	return principal, nil
}

// key returns t's signing key kid, first refreshing t's keys while they cannot verify tokens, are due for refresh or
// lack kid, and the cooldown allows. It decides again, at the current time, on each state a refresh returns: a shared
// refresh can return the caller's own state or one another caller stored, without a fetch since, and either may still
// be due. A further refresh needs that state's cooldown to have passed, and a done ctx ends the wait with its error.
func (p *Provider) key(ctx context.Context, t *trust, kid string) (*rsa.PublicKey, error) {
	ks := t.keys.Load()
	now := p.now()
	key, known := ks.keys.Get(kid)
	for (!ks.valid(now) || !now.Before(ks.fetched.Add(refreshAfter)) || !known) && ks.mayFetch(now) {
		var err error
		if ks, err = p.refresh(ctx, t, ks); err != nil {
			return nil, err
		}
		now = p.now()
		key, known = ks.keys.Get(kid)
	}
	switch {
	case !ks.valid(now):
		return nil, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
			errors.New("the issuer's signing keys are unavailable"), errors.WithLogLevel(errors.LevelWarn))
	case !known && ks.failed:
		return nil, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
			errors.New("the issuer's signing keys could not be refreshed to find the token's key ID"),
			errors.WithLogLevel(errors.LevelWarn))
	case !known:
		return nil, errors.ErrUnauthenticated(ctx, errors.New("token key ID is not a current signing key of its issuer"))
	}
	return key, nil
}

// refresh returns the cache state left by a call it shares with t's concurrent callers. The call fetches t's keys only
// if the state is still the one seen by the caller that started it; otherwise it returns the current state without a
// fetch. That state may have been stored before the caller started waiting or, for a caller that joined a call started
// from an earlier state, be seen itself, so it may still be due: callers must decide again on it. Only a done ctx is
// an error; a failed fetch is reported by the state it leaves.
func (p *Provider) refresh(ctx context.Context, t *trust, seen *keySet) (*keySet, error) {
	ch := p.flight.DoChan(ctx, t, func() (*keySet, error) {
		if current := t.keys.Load(); current != seen {
			return current, nil
		}
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.timeout)
		defer cancel()
		next := p.fetch(fctx, t, seen)
		t.keys.Store(next)
		return next, nil
	})
	r, res := chans.Get(ctx, ch)
	if res != chans.ResultOK {
		return nil, contextError(ctx, ctx.Err())
	}
	return r.Val, r.Err
}

// fetch fetches t's discovery document and key set and returns the state that replaces prior: the fetched keys, or
// on failure prior's keys with a new attempt time, marked failed. Its warnings name t's configured issuer and tenant
// and carry only download's own error text, never a discovery or key set URL it fetched or the HTTP client's error
// text. Cancellation of the fetch itself at handoff is a failed attempt and does not renew the prior keys.
func (p *Provider) fetch(ctx context.Context, t *trust, prior *keySet) *keySet {
	keys, err := p.download(ctx, t)
	now := p.now()
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		return &keySet{keys: keys, fetched: now, attempted: now}
	}
	if prior.valid(now) {
		context.Log(ctx).Warn("entra: refreshing signing keys failed; using last-known-good keys until they expire",
			"issuer", t.issuer, "tenant", t.tenant, "expires", prior.fetched.Add(validFor), "error", err.Error())
	} else {
		context.Log(ctx).Warn("entra: fetching signing keys failed", "issuer", t.issuer, "tenant", t.tenant, "error", err.Error())
	}
	return &keySet{keys: prior.keys, fetched: prior.fetched, attempted: now, failed: true}
}

// discoveryDocument selects the exact issuer and key-set URI fields from an issuer's discovery response.
type discoveryDocument struct {
	// Issuer must exactly match the configured issuer.
	Issuer string `json:"issuer"`
	// KeysURI must be an HTTPS URL on the discovery document's origin.
	KeysURI string `json:"jwks_uri"`
}

// UnmarshalJSON requires distinct member names and valid Unicode. Unknown discovery extensions are ignored,
// not matched case-insensitively to the fields selecting the signing keys.
func (d *discoveryDocument) UnmarshalJSON(b []byte) error {
	type document discoveryDocument
	return jsonv2.Unmarshal(b, (*document)(d))
}

// download fetches and validates t's discovery document and the usable keys of the key set it names.
func (p *Provider) download(ctx context.Context, t *trust) (immutable.Map[string, *rsa.PublicKey], error) {
	var meta discoveryDocument
	if err := p.get(ctx, t.discovery, maxMetadata, &meta); err != nil {
		return immutable.Map[string, *rsa.PublicKey]{}, fmt.Errorf("discovery document: %w", err)
	}
	if meta.Issuer != t.issuer {
		return immutable.Map[string, *rsa.PublicKey]{}, errors.New("discovery document names another issuer")
	}
	keysURL, err := sameOrigin(t.discovery, meta.KeysURI)
	if err != nil {
		return immutable.Map[string, *rsa.PublicKey]{}, err
	}
	var doc struct {
		Keys []jwk `json:"keys"`
	}
	if err := p.get(ctx, keysURL, maxKeySet, &doc); err != nil {
		return immutable.Map[string, *rsa.PublicKey]{}, fmt.Errorf("key set: %w", err)
	}
	return t.parseKeys(doc.Keys)
}

// sameOrigin returns keysURI if it is an absolute HTTPS URL without credentials or fragment on the scheme, host and
// port of discovery.
func sameOrigin(discovery, keysURI string) (string, error) {
	d, err := url.Parse(discovery)
	if err != nil {
		return "", errors.New("discovery URL does not parse")
	}
	u, err := url.Parse(keysURI)
	switch {
	case err != nil || !utf8.ValidString(keysURI):
		return "", errors.New("discovery document's jwks_uri is not a valid URL")
	case u.Scheme != "https" || u.Opaque != "" || u.User != nil || u.Fragment != "" || strings.Contains(keysURI, "#"):
		return "", errors.New("discovery document's jwks_uri is not an HTTPS URL without credentials or fragment")
	case !strings.EqualFold(u.Host, d.Host):
		return "", errors.New("discovery document's jwks_uri is not on the discovery document's origin")
	}
	return keysURI, nil
}

// get fetches u, which must answer 200 OK, and decodes it into v. The body must be one JSON value of at most limit
// bytes, with nothing but white space after it. A declared length must fit the limit and match the actual body.
// An unknown length is bounded by limit; in either case at most one excess byte is read. Each read must give a
// valid count, and 100 consecutive empty successful reads are refused. Cancellation observed on the last read
// discards the bytes before decoding, including when that read also reports EOF. Cancellation before dispatch
// prevents the request. Close must succeed, and cancellation observed through Close invalidates a decoded document.
// Errors never include u or the HTTP client's error text, which may carry u, so they are safe to log.
func (p *Provider) get(ctx context.Context, u string, limit int, v any) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return errors.New("request does not form")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := p.client.Do(req)
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return errors.New("request timed out")
	case err != nil:
		return errors.New("request failed")
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			result = errors.Join(result, errors.New("closing the response failed"))
		} else if result == nil {
			result = ctx.Err()
		}
	}()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("response status is %d", resp.StatusCode)
	}
	if resp.ContentLength > int64(limit) {
		return fmt.Errorf("response exceeds %d bytes", limit)
	}
	if resp.ContentLength < -1 {
		return errors.New("invalid response length")
	}
	ceiling := int64(limit)
	if resp.ContentLength >= 0 {
		ceiling = resp.ContentLength
	}
	body, err := input.ReadLimited(ctx, resp.Body, ceiling+1)
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return errors.New("reading the response timed out")
	case err != nil:
		return errors.New("reading the response failed")
	case len(body) > limit:
		return fmt.Errorf("response exceeds %d bytes", limit)
	case resp.ContentLength >= 0 && int64(len(body)) != resp.ContentLength:
		return errors.New("response body does not match its declared length")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(v); err != nil {
		return errors.New("response is not the expected JSON document")
	}
	if _, err := dec.Token(); err != io.EOF {
		return errors.New("response has data after its JSON document")
	}
	return nil
}

// jwk is the part of a published JSON Web Key that selects and defines an RSA signing key.
type jwk struct {
	Kty string `json:"kty"`
	// Use and Alg are the key's use and algorithm, which tell a present empty string from an omitted member.
	Use    member `json:"use"`
	Alg    member `json:"alg"`
	Kid    string `json:"kid"`
	N      string `json:"n"`
	E      string `json:"e"`
	Issuer string `json:"issuer"`
	// Ops are the key's permitted operations, nil only if the key has no key_ops member.
	Ops keyOps `json:"key_ops"`
}

// member is an optional JSON Web Key string member that, unlike a string, records whether a string was decoded, so a
// present empty string is not an omitted member. Like a string it is unchanged by null, so a null that repeats the
// member keeps the earlier string, and it decodes a string, including invalid UTF-8, exactly as a string does.
type member struct {
	value   string
	present bool
}

// UnmarshalJSON decodes member b into m, leaving m unchanged if b is null. A b that is neither null nor a string is an
// error.
func (m *member) UnmarshalJSON(b []byte) error {
	var s *string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	if s != nil {
		*m = member{value: *s, present: true}
	}
	return nil
}

// is reports whether m is omitted or is the string want.
func (m member) is(want string) bool { return !m.present || m.value == want }

// keyOps are the operations a JSON Web Key's key_ops member lists. A present member must be an array of strings, so
// unlike a plain string slice it rejects null, as a member or an element, which fails the whole key set as any other
// malformed member does.
type keyOps []string

// UnmarshalJSON decodes a present key_ops member b into o. A b that is not an array of strings is an error.
func (o *keyOps) UnmarshalJSON(b []byte) error {
	var ops []*string
	if err := json.Unmarshal(b, &ops); err != nil {
		return err
	}
	if ops == nil {
		return errors.New("key operations are not an array")
	}
	*o = make(keyOps, len(ops))
	for i, op := range ops {
		if op == nil {
			return errors.New("key operation is not a string")
		}
		(*o)[i] = *op
	}
	return nil
}

// parseKeys returns the usable signing keys of keys by key ID. Keys of another type or issuer, with a use or algorithm
// member, even an empty one, that is not "sig" or RS256, or whose key operations do not permit verification, are
// skipped; a key with "{tenantid}" in its issuer is t's only if
// the issuer, with t's tenant substituted, is t's. A usable key that is malformed, out of bounds, repeats a key ID or
// repeats a key operation, more than maxKeys keys, or no usable key, fails the whole set.
func (t *trust) parseKeys(keys []jwk) (immutable.Map[string, *rsa.PublicKey], error) {
	if len(keys) > maxKeys {
		return immutable.Map[string, *rsa.PublicKey]{}, fmt.Errorf("key set lists more than %d keys", maxKeys)
	}
	usable := make(map[string]*rsa.PublicKey, len(keys))
	for i, k := range keys {
		switch {
		case k.Kty != "RSA", !k.Use.is("sig"), !k.Alg.is(jwt.SigningMethodRS256.Alg()):
			continue
		case k.Issuer != "" && strings.ReplaceAll(k.Issuer, "{tenantid}", t.tenant) != t.issuer:
			continue
		case !verifies(k.Ops):
			continue
		case k.Kid == "" || len(k.Kid) > maxKeyID:
			return immutable.Map[string, *rsa.PublicKey]{}, fmt.Errorf("key %d has no valid key ID", i)
		case usable[k.Kid] != nil:
			return immutable.Map[string, *rsa.PublicKey]{}, fmt.Errorf("key %d repeats a key ID", i)
		case len(slices.Compact(slices.Sorted(slices.Values(k.Ops)))) != len(k.Ops):
			return immutable.Map[string, *rsa.PublicKey]{}, fmt.Errorf("key %d repeats a key operation", i)
		}
		key, err := rsaKey(k)
		if err != nil {
			return immutable.Map[string, *rsa.PublicKey]{}, fmt.Errorf("key %d %w", i, err)
		}
		usable[k.Kid] = key
	}
	if len(usable) == 0 {
		return immutable.Map[string, *rsa.PublicKey]{}, errors.New("key set has no usable signing key")
	}
	return immutable.NewMap(usable), nil
}

// verifies reports whether key operations ops permit signature verification: ops is nil, leaving it to the key's use,
// or lists "verify" and no operation but "sign" and "verify", which agree with the signing use.
func verifies(ops []string) bool {
	if ops == nil {
		return true
	}
	return slices.Contains(ops, "verify") && !slices.ContainsFunc(ops, func(op string) bool { return op != "sign" && op != "verify" })
}

// rsaKey returns the public key k defines: a minimally encoded modulus of minKeyBits to maxKeyBits bits and an odd
// exponent of at least 3 that fits in 31 bits.
func rsaKey(k jwk) (*rsa.PublicKey, error) {
	b64 := base64.RawURLEncoding.Strict()
	n, err := b64.DecodeString(k.N)
	if err != nil || len(n) == 0 || n[0] == 0 {
		return nil, errors.New("modulus is not minimal unpadded base64url")
	}
	modulus := new(big.Int).SetBytes(n)
	if bits := modulus.BitLen(); bits < minKeyBits || bits > maxKeyBits {
		return nil, fmt.Errorf("modulus has %d bits, not %d to %d", bits, minKeyBits, maxKeyBits)
	}
	e, err := b64.DecodeString(k.E)
	if err != nil || len(e) == 0 || len(e) > 4 || e[0] == 0 {
		return nil, errors.New("exponent is not minimal unpadded base64url of at most 32 bits")
	}
	exponent := 0
	for _, b := range e {
		exponent = exponent<<8 | int(b)
	}
	if exponent < 3 || exponent%2 == 0 || exponent > 1<<31-1 {
		return nil, errors.New("exponent is not odd, at least 3 and within 31 bits")
	}
	return &rsa.PublicKey{N: modulus, E: exponent}, nil
}

// contextError classifies err, the error of a done context, keeping it as the cause.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
