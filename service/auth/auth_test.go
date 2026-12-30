package auth_test

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

const (
	tenant  = "72f988bf-86f1-41af-91ab-2d7cd011db47"
	subject = "0f1e2d3c-4b5a-4968-8776-a5b4c3d2e1f0"
)

// provider is a scripted Provider. It returns principal, or err when set, and counts its Authenticate calls.
type provider struct {
	name       string
	claims     bool
	principal  model.Principal
	err        error
	cancel     context.CancelFunc
	afterClaim context.CancelFunc
	afterName  func()
	calls      int
}

// Name reports the configured route name after running any registration hook.
func (p *provider) Name() string {
	if p.afterName != nil {
		p.afterName()
	}
	return p.name
}

// CanHandle optionally ends the request as the provider reports its routing decision.
func (p *provider) CanHandle(auth.Credential) bool {
	if p.afterClaim != nil {
		p.afterClaim()
	}
	return p.claims
}
func (p *provider) Authenticate(ctx context.Context, credential auth.Credential) (model.Principal, error) {
	p.calls++
	if p.cancel != nil {
		p.cancel()
	}
	return p.principal, p.err
}

func entra(subjectID string) model.Principal {
	return model.Principal{Provider: "entra", TenantID: tenant, SubjectID: subjectID}
}

// kind returns the error kind and permanence a client sees for a Router error. The transport's Server.authenticate
// returns it unchanged to the unary and stream interceptors, which send it through errors.ToStatus: its codeFor chooses
// the gRPC code from the kind, and the client's errors.FromStatus restores a permanent detail as an error wrapping
// ErrPermanent.
func kind(err error) (pb.ErrorKind, bool) {
	d := errors.Details(err)
	return d.GetKind(), d.GetPermanent()
}

func TestNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		providers []auth.Provider
		wantErr   bool
	}{
		{name: "Success: one provider", providers: []auth.Provider{&provider{name: "entra"}}},
		{name: "Success: distinct providers", providers: []auth.Provider{&provider{name: "entra"}, &provider{name: "other"}}},
		{name: "Error: empty registry", wantErr: true},
		{name: "Error: nil provider", providers: []auth.Provider{&provider{name: "entra"}, nil}, wantErr: true},
		{name: "Error: typed nil provider after a valid route", providers: []auth.Provider{&provider{name: "entra"}, (*provider)(nil)}, wantErr: true},
		{name: "Error: duplicate provider name", providers: []auth.Provider{&provider{name: "entra"}, &provider{name: "entra"}}, wantErr: true},
		{name: "Error: empty provider name", providers: []auth.Provider{&provider{}}, wantErr: true},
		{name: "Error: invalid UTF-8 provider name", providers: []auth.Provider{&provider{name: "\xff"}}, wantErr: true},
	}
	for _, test := range tests {
		router, err := auth.New(t.Context(), immutable.NewSlice(test.providers))
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestNew(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			// New documents a permanent InvalidArgument error. No caller branches on it: the assertion protects New's
			// documented contract.
			if k, permanent := kind(err); k != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !permanent || router != nil {
				t.Errorf("TestNew(%s): got kind %v permanent %t router %v", test.name, k, permanent, router)
			}
		}
	}
}

// TestNewCanceled checks that a canceled registration neither calls the next provider nor returns a partial router.
func TestNewCanceled(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		cancelAfter int
		wantErr     bool
	}{
		{"Success: uncanceled registration", -1, false},
		{"Error: canceled before first name", 0, true},
		{"Error: canceled between names", 1, true},
		{"Error: canceled during final name", 2, true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		names := 0
		hook := func() {
			names++
			if names == test.cancelAfter {
				cancel()
			}
		}
		if test.cancelAfter == 0 {
			cancel()
		}
		r, err := auth.New(ctx, immutable.NewSlice([]auth.Provider{&provider{name: "one", afterName: hook}, &provider{name: "two", afterName: hook}}))
		cancel()
		if !test.wantErr {
			if err != nil || r == nil || names != 2 {
				t.Errorf("%s: router %v, name calls %d, error %v", test.name, r, names, err)
			}
			continue
		}
		// Startup must see cancellation rather than a malformed configuration or a usable router.
		if k, permanent := kind(err); r != nil || k != pb.ErrorKind_ERROR_KIND_CANCELED || permanent || !errors.Is(err, context.Canceled) || names != test.cancelAfter {
			t.Errorf("%s: router %v, name calls %d, error %v", test.name, r, names, err)
		}
	}
}

// TestNewOwnsRegistry replaces the caller's provider after construction; the router keeps routing to the original.
func TestNewOwnsRegistry(t *testing.T) {
	t.Parallel()
	original := &provider{name: "entra", claims: true, principal: entra(subject)}
	providers := []auth.Provider{original}
	router, err := auth.New(t.Context(), immutable.NewSlice(providers))
	if err != nil {
		t.Fatalf("TestNewOwnsRegistry: New: %v", err)
	}
	replacement := &provider{name: "entra", claims: true, principal: entra("1f1e2d3c-4b5a-4968-8776-a5b4c3d2e1f0")}
	providers[0] = replacement
	got, err := router.Authenticate(t.Context(), auth.Credential{Scheme: "Bearer", Token: "token"})
	if err != nil || got != entra(subject) || original.calls != 1 || replacement.calls != 0 {
		t.Errorf("TestNewOwnsRegistry: got %v, %v with calls %d and %d", got, err, original.calls, replacement.calls)
	}
}

// TestAuthenticate verifies routing, principal binding and the classification callers use to retry provider failures.
func TestAuthenticate(t *testing.T) {
	t.Parallel()
	bearer := auth.Credential{Scheme: "Bearer", Token: "token"}
	tests := []struct {
		name string
		// first and second are the two registered providers, edited from a first that claims and accepts.
		first, second func(*provider)
		credential    *auth.Credential
		canceled      bool
		// cancelDuring cancels the call's context while the selected provider authenticates.
		cancelDuring, cancelRouting bool
		wantFirst                   int
		wantKind                    pb.ErrorKind
		wantRetry                   bool
		wantProviderErr             bool
		wantErr                     bool
	}{
		{name: "Success: exactly one claimant", wantFirst: 1},
		{name: "Success: an unknown scheme is still routed", credential: &auth.Credential{Scheme: "Other", Token: "x"}, wantFirst: 1},
		{
			name: "Error: no claimant", first: func(p *provider) { p.claims = false },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: ambiguous claimants authenticate neither", second: func(p *provider) { p.claims = true },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name:     "Error: rejection never falls back",
			first:    func(p *provider) { p.principal, p.err = model.Principal{}, unauthenticated(t) },
			second:   func(p *provider) { p.claims = false },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantFirst: 1, wantErr: true,
		},
		{
			name:     "Error: retryable provider failure keeps its class",
			first:    func(p *provider) { p.principal, p.err = model.Principal{}, unavailable(t) },
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantFirst: 1, wantErr: true,
		},
		{
			name: "Error: a wrapped retryable provider pointer precedes concurrent cancellation", cancelDuring: true,
			first: func(p *provider) {
				outage := errors.E(t.Context(), errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("keys unavailable"))
				p.err = errors.Join(&outage, errors.New("key refresh deferred"))
			},
			wantKind: pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, wantRetry: true, wantProviderErr: true, wantFirst: 1, wantErr: true,
		},
		{
			name:     "Error: a typed nil central error proves no principal",
			first:    func(p *provider) { p.err = (*errors.Error)(nil) },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantFirst: 1, wantErr: true,
		},
		{
			name:     "Error: unclassified provider failure is an authentication failure",
			first:    func(p *provider) { p.principal, p.err = model.Principal{}, errors.New("raw failure") },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantFirst: 1, wantErr: true,
		},
		{
			name:     "Error: principal of another provider namespace",
			first:    func(p *provider) { p.principal.Provider = "other" },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantFirst: 1, wantErr: true,
		},
		{
			name:     "Error: malformed principal",
			first:    func(p *provider) { p.principal.SubjectID = "subject" },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantFirst: 1, wantErr: true,
		},
		{
			name:     "Error: zero principal without an error",
			first:    func(p *provider) { p.principal = model.Principal{} },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantFirst: 1, wantErr: true,
		},
		{
			name: "Error: absent scheme", credential: &auth.Credential{Token: "token"},
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: absent token", credential: &auth.Credential{Scheme: "Bearer"},
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantErr: true,
		},
		{
			name: "Error: canceled before routing", canceled: true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: canceled during the last routing check", cancelRouting: true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED, wantRetry: true, wantErr: true,
		},
		{
			name: "Error: canceled while authenticating", cancelDuring: true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED, wantRetry: true, wantFirst: 1, wantErr: true,
		},
		{
			name: "Error: a classified rejection precedes a cancellation while authenticating", cancelDuring: true,
			first:    func(p *provider) { p.principal, p.err = model.Principal{}, unauthenticated(t) },
			wantKind: pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, wantFirst: 1, wantErr: true,
		},
		{
			name: "Error: an unclassified provider failure while canceled is a cancellation", cancelDuring: true,
			first:    func(p *provider) { p.principal, p.err = model.Principal{}, errors.New("raw failure") },
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED, wantRetry: true, wantFirst: 1, wantErr: true,
		},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		first := &provider{name: "entra", claims: true, principal: entra(subject)}
		second := &provider{name: "second", principal: model.Principal{Provider: "second", TenantID: "t", SubjectID: "s"}}
		if test.first != nil {
			test.first(first)
		}
		if test.second != nil {
			test.second(second)
		}
		if test.cancelDuring {
			first.cancel = cancel
		}
		if test.cancelRouting {
			second.afterClaim = cancel
		}
		if test.canceled {
			cancel()
		}
		router, err := auth.New(t.Context(), immutable.NewSlice([]auth.Provider{first, second}))
		if err != nil {
			t.Fatalf("TestAuthenticate(%s): New: %v", test.name, err)
		}
		credential := bearer
		if test.credential != nil {
			credential = *test.credential
		}
		got, err := router.Authenticate(ctx, credential)
		cancel()
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestAuthenticate(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if test.wantProviderErr && err != first.err {
				t.Errorf("%s: router replaced the provider error", test.name)
			}
			if k, permanent := kind(err); k != test.wantKind || permanent == test.wantRetry || got != (model.Principal{}) {
				t.Errorf("TestAuthenticate(%s): got kind %v permanent %t principal %v", test.name, k, permanent, got)
			}
		case got != first.principal:
			t.Errorf("TestAuthenticate(%s): got principal %v, want %v", test.name, got, first.principal)
		}
		if first.calls != test.wantFirst || second.calls != 0 {
			t.Errorf("TestAuthenticate(%s): got calls %d and %d, want %d and 0", test.name, first.calls, second.calls, test.wantFirst)
		}
	}
}

func unauthenticated(t *testing.T) error {
	return errors.ErrUnauthenticated(t.Context(), errors.New("rejected"))
}

func unavailable(t *testing.T) error {
	return errors.E(t.Context(), errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("keys unavailable"))
}

type otherKey struct{}

func TestPrincipalBinding(t *testing.T) {
	t.Parallel()
	valid := entra(subject)
	tests := []struct {
		name    string
		ctx     func(context.Context) context.Context
		wantErr bool
	}{
		{name: "Success: bound principal", ctx: func(ctx context.Context) context.Context { return auth.WithPrincipal(ctx, valid) }},
		{
			name: "Success: rebinding replaces the principal",
			ctx: func(ctx context.Context) context.Context {
				return auth.WithPrincipal(auth.WithPrincipal(ctx, entra("1f1e2d3c-4b5a-4968-8776-a5b4c3d2e1f0")), valid)
			},
		},
		{name: "Error: unbound context", ctx: func(ctx context.Context) context.Context { return ctx }, wantErr: true},
		{
			name: "Error: a principal under another key is not bound",
			ctx:  func(ctx context.Context) context.Context { return context.WithValue(ctx, otherKey{}, valid) }, wantErr: true,
		},
		{
			name:    "Error: bound malformed principal",
			ctx:     func(ctx context.Context) context.Context { return auth.WithPrincipal(ctx, entra("subject")) },
			wantErr: true,
		},
		{
			name:    "Error: bound zero principal",
			ctx:     func(ctx context.Context) context.Context { return auth.WithPrincipal(ctx, model.Principal{}) },
			wantErr: true,
		},
	}
	for _, test := range tests {
		got, err := auth.Principal(test.ctx(t.Context()))
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestPrincipalBinding(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case err != nil:
			if k, permanent := kind(err); k != pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED || !permanent || got != (model.Principal{}) {
				t.Errorf("TestPrincipalBinding(%s): got kind %v permanent %t principal %v", test.name, k, permanent, got)
			}
		case got != valid:
			t.Errorf("TestPrincipalBinding(%s): got %v, want %v", test.name, got, valid)
		}
	}
}
