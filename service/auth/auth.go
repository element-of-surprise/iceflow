// Package auth routes a credential to the one provider that claims it and binds the principal it proves to a
// context. A provider's rejection is final: the router never falls back to another provider.
package auth

import (
	"fmt"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// Credential is one credential a caller presented, such as the scheme and token of a gRPC authorization value. It is
// secret: nothing stores or logs it, and no error includes it.
type Credential struct {
	// Scheme is the authorization scheme, such as "Bearer". Each provider decides which schemes it claims.
	Scheme string
	// Token is the scheme's credential text.
	Token string
}

// Provider authenticates the credentials it claims. A Router selects a provider only by its own CanHandle, so a
// provider must claim nothing another configured provider could also claim.
type Provider interface {
	// Name returns the provider's constant, nonempty, valid UTF-8 name. Every principal it establishes has it as
	// Provider.
	Name() string
	// CanHandle reports, from the credential's syntax alone and without I/O, whether the provider claims it.
	CanHandle(Credential) bool
	// Authenticate verifies a claimed credential and returns the valid principal it proves. A credential that does
	// not prove one is a permanent TypeUnauthenticated error; a provider that cannot currently decide returns a
	// retryable error, and a done ctx returns its cancellation or deadline error. No error includes the credential.
	Authenticate(context.Context, Credential) (model.Principal, error)
}

// Authenticator authenticates a fresh credential. Authentication proves only who the caller is; whether that principal
// may perform an operation is decided by authorization.
type Authenticator interface {
	// Authenticate returns the valid principal credential proves, with the error classes Router.Authenticate
	// documents.
	Authenticate(ctx context.Context, credential Credential) (model.Principal, error)
}

// route is one registered provider under the name it reported at construction.
type route struct {
	name     string
	provider Provider
}

// Router is the Authenticator that routes each credential to exactly one provider. It is safe for concurrent use.
type Router struct {
	// routes are the registered providers in registration order; the router owns them and never changes them.
	routes immutable.Slice[route]
}

// New returns a Router over providers, which must be nonempty, hold no nil provider, and have distinct, nonempty,
// valid UTF-8 names; anything else is a permanent InvalidArgument error. A typed-nil provider is refused
// before its Name method is called. The router reads each non-nil provider's name once during registration and
// keeps its own copy of the registry, so later changes to providers' backing array do not affect it. If ctx is
// done on entry or when a Name call returns, New returns the classified context error and no partial router.
func New(ctx context.Context, providers immutable.Slice[Provider]) (*Router, error) {
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	if providers.Len() == 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("no authentication provider is configured"))
	}
	routes := make([]route, 0, providers.Len())
	names := make(map[string]bool, providers.Len())
	for i, p := range providers.All() {
		if required.Missing(p) {
			return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("authentication provider %d is nil", i))
		}

		name := p.Name()
		if err := ctx.Err(); err != nil {
			return nil, contextError(ctx, err)
		}
		switch {
		case name == "" || !utf8.ValidString(name):
			return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("authentication provider %d has no valid name", i))
		case names[name]:
			return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("authentication provider name %q repeats", name))
		}
		names[name] = true
		routes = append(routes, route{name: name, provider: p})
	}
	return &Router{routes: immutable.NewSlice(routes)}, nil
}

// Authenticate routes credential to the one provider that claims it and returns the principal that provider proves.
//
// A done ctx before routing or after a claim check returns its retryable cancellation or deadline error without
// dispatching credential verification. A credential without a scheme or
// token, one no provider claims and one several providers claim all fail with a permanent TypeUnauthenticated error
// without calling any provider. The selected provider's central error (a value or a non-nil pointer, including
// a wrapped one) is returned as is, even if ctx is done by then, so a retryable failure stays retryable and a
// provider's definitive rejection stays permanent. Otherwise a ctx
// done once the provider returns returns its own retryable cancellation or deadline error. An unclassified provider
// error is a permanent TypeUnauthenticated error that omits its text, and so is a principal that is invalid, as
// model.Principal.Validate checks, or not of the selected provider. No error includes the credential.
func (r *Router) Authenticate(ctx context.Context, credential Credential) (model.Principal, error) {
	if err := ctx.Err(); err != nil {
		return model.Principal{}, contextError(ctx, err)
	}
	if credential.Scheme == "" || credential.Token == "" {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("credential has no scheme or token"))
	}
	var selected route
	claimants := 0
	for _, rt := range r.routes.All() {
		if rt.provider.CanHandle(credential) {
			selected = rt
			claimants++
		}
		if err := ctx.Err(); err != nil {
			return model.Principal{}, contextError(ctx, err)
		}
	}
	if claimants != 1 {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, fmt.Errorf("%d authentication providers claim the credential, not exactly one", claimants))
	}

	p, err := selected.provider.Authenticate(ctx, credential)
	if err != nil {
		if cause, ok := errors.AsType[*errors.Error](err); ok {
			if cause != nil {
				return model.Principal{}, err
			}
		} else if _, ok := errors.AsType[errors.Error](err); ok {
			return model.Principal{}, err
		}
		if err := ctx.Err(); err != nil {
			return model.Principal{}, contextError(ctx, err)
		}
		return model.Principal{}, errors.ErrUnauthenticated(ctx, fmt.Errorf("authentication provider %q returned an unclassified error", selected.name))
	}
	if err := ctx.Err(); err != nil {
		return model.Principal{}, contextError(ctx, err)
	}
	if p.Provider != selected.name {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, fmt.Errorf("authentication provider %q returned a principal of another provider", selected.name))
	}
	if p.Validate(ctx) != nil {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, fmt.Errorf("authentication provider %q returned a malformed principal", selected.name))
	}
	return p, nil
}

// principalKey is the private context key of the bound principal.
type principalKey struct{}

// WithPrincipal returns a context derived from ctx that binds principal, replacing any principal ctx binds. Only the
// principal is bound, never a credential. Principal still validates it when it is read.
func WithPrincipal(ctx context.Context, principal model.Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, principal)
}

// Principal returns the principal WithPrincipal bound to ctx. A context that binds none, or binds an invalid principal,
// is a permanent TypeUnauthenticated error.
func Principal(ctx context.Context) (model.Principal, error) {
	p, ok := ctx.Value(principalKey{}).(model.Principal)
	if !ok {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("no principal is bound to the request"))
	}
	if p.Validate(ctx) != nil {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("the principal bound to the request is malformed"))
	}
	return p, nil
}

// contextError classifies err, the error of a done context, keeping it as the cause.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}
