// Package query owns pinned cursor lifetimes, bounded replay pages, and streaming cleanup.
package query

import (
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/admission"
	"github.com/element-of-surprise/iceflow/service/internal/netaddr"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Limits bounds local cursor capacity, page sizes, idle time, total lifetime and cleanup.
type Limits struct {
	// PerPrincipal caps simultaneous cursors for one principal.
	PerPrincipal int
	// PerInstance caps simultaneous cursors across principals.
	PerInstance int
	// Rows caps rows in one reply page.
	Rows int
	// Bytes caps the encoded fetch reply, excluding transport framing.
	Bytes int64
	// Idle bounds inactivity between successful fetches and must not exceed Lifetime.
	Idle time.Duration
	// Lifetime caps total elapsed cursor time independently of activity.
	Lifetime time.Duration
	// CloseTimeout bounds an independent cleanup attempt.
	CloseTimeout time.Duration
}

// validatePages checks configured page and time ceilings shared by the general and flat request paths.
// Pool capacity is checked by its owner, not here.
func (l Limits) validatePages() error {
	if l.Rows <= 0 || uint64(l.Rows) > math.MaxUint32 || l.Bytes <= 0 || l.Idle <= 0 || l.Idle > l.Lifetime || l.CloseTimeout <= 0 {
		return errors.New("invalid cursor page or time limit")
	}
	return nil
}

// NewArgs configures a general cursor manager. Providers and their lifetimes remain caller-owned.
type NewArgs struct {
	// Catalog supplies snapshot and registration operations.
	Catalog catalog.Repository
	// Policy checks access to selected data.
	Policy *authorize.Policy
	// Compiler lowers typed plans.
	Compiler *compile.Compiler
	// Engine supplies disposable compute.
	Engine engine.Factory
	// Tables reads selected table files.
	Tables *tableio.Manager
	// Limits are the local cursor capacity, page and time ceilings.
	Limits Limits
	// RequestBytes limits each complete external cursor request, exclusive of transport framing.
	RequestBytes int64
	// Endpoint is an advertised host:port. Construction checks but does not rewrite, resolve or authenticate it.
	Endpoint string
	// Incarnation is the configured process UUID, not evidence that the process is incumbent.
	Incarnation string
}

// validate checks local provider presence, identity representation and intrinsic limit relationships.
func (a NewArgs) validate() error {
	if required.Missing(a.Catalog) || a.Policy == nil || a.Compiler == nil || required.Missing(a.Engine) || a.Tables == nil {
		return errors.New("query manager requires a catalog, policy, compiler, engine and tables")
	}
	l := a.Limits
	if a.RequestBytes <= 0 || l.PerPrincipal <= 0 || l.PerPrincipal > l.PerInstance {
		return errors.New("invalid cursor capacity or request byte limit")
	}
	if err := l.validatePages(); err != nil {
		return err
	}
	if err := netaddr.Endpoint(a.Endpoint); err != nil {
		return fmt.Errorf("cursor manager advertised endpoint: %w", err)
	}
	if !uuidtext.ValidID(a.Incarnation) {
		return errors.New("cursor manager requires a canonical nonzero process incarnation")
	}
	return nil
}

// Manager borrows its dependencies. Copies share admission and shutdown; the zero value admits no calls.
type Manager struct {
	args NewArgs
	life *admission.Gate
}

// gate gives an unconstructed manager the refusal of an uninitialized admission gate.
func (m *Manager) gate() *admission.Gate {
	if m == nil {
		return nil
	}
	return m.life
}

// New checks local configuration and opens admission without allocating a cursor or contacting a provider.
func New(ctx context.Context, args NewArgs) (*Manager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &Manager{args: args, life: admission.New()}, nil
}

// Open admits the call and checks the authenticated principal and complete request. A valid general opening returns
// UnsupportedOperation without registering a cursor or contacting a provider.
func (m *Manager) Open(ctx context.Context, request *pb.OpenCursorRequest) (*pb.OpenCursorResponse, error) {
	ctx, leave, err := m.gate().Enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	principal, err := auth.Principal(ctx)
	if err != nil {
		return nil, err
	}
	plan, err := model.FreezeCursorPlan(ctx, request, m.args.RequestBytes)
	if err != nil {
		return nil, err
	}
	return m.admitOpen(ctx, principal, plan, request)
}

// admitOpen resolves the page limits and snapshot selector for both entry points before any cursor registration.
func (m *Manager) admitOpen(ctx context.Context, p model.Principal, q model.Query, r *pb.OpenCursorRequest) (*pb.OpenCursorResponse, error) {
	page, err := m.args.Limits.opening(ctx, r)
	if err != nil {
		return nil, err
	}
	id, err := model.SelectedSnapshotID(ctx, r.GetSnapshot())
	if err != nil {
		return nil, err
	}
	return m.open(ctx, cursorOpen{p, q, id, page})
}

// cursorOpen carries the frozen plan, selected ID (zero for current) and bounded settings of one admitted call.
type cursorOpen struct {
	principal model.Principal
	plan      model.Query
	selection model.SnapshotID
	page      openingPage
}

// open refuses general cursor creation. The deadline is a request, not evidence that a lease is live.
func (m *Manager) open(ctx context.Context, args cursorOpen) (*pb.OpenCursorResponse, error) {
	return nil, generalCursorUnsupported(ctx)
}

// generalCursorUnsupported refuses operations that require the general cursor runtime, without inspecting a handle.
func generalCursorUnsupported(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.E(ctx, errors.CatQuery, errors.TypeUnsupportedOperation,
		errors.Join(errors.New("general cursor execution is not supported"), errors.ErrPermanent))
}

// Fetch admits the call and checks its principal and bounded envelope. A valid request returns UnsupportedOperation
// without consulting a provider, looking up a cursor or returning a page.
func (m *Manager) Fetch(ctx context.Context, request *pb.FetchCursorRequest) (*pb.FetchCursorResponse, error) {
	ctx, leave, err := m.gate().Enter(ctx)
	if err != nil {
		return nil, err
	}
	defer leave()
	principal, err := auth.Principal(ctx)
	if err != nil {
		return nil, err
	}
	if err := m.checkControl(ctx, request); err != nil {
		return nil, err
	}
	return m.fetch(ctx, principal, request, true)
}

// fetch refuses general cursor lookup without treating a route or an opaque handle as read authority.
func (m *Manager) fetch(ctx context.Context, p model.Principal, r *pb.FetchCursorRequest, recheck bool) (*pb.FetchCursorResponse, error) {
	return nil, generalCursorUnsupported(ctx)
}

// Close admits the call and checks its principal and bounded envelope. A valid request returns UnsupportedOperation;
// it neither establishes that a cursor exists nor reports that any registration has been released.
func (m *Manager) Close(ctx context.Context, request *pb.CloseCursorRequest) error {
	ctx, leave, err := m.gate().Enter(ctx)
	if err != nil {
		return err
	}
	defer leave()
	principal, err := auth.Principal(ctx)
	if err != nil {
		return err
	}
	if err := m.checkControl(ctx, request); err != nil {
		return err
	}
	return m.close(ctx, principal, request)
}

// cursorControl is a flat Fetch or Close request; neither contains nested messages.
type cursorControl interface {
	protoreflect.ProtoMessage
	SizeVT() int
	GetHandle() string
}

// checkControl refuses absent requests, unknown fields and oversized envelopes without looking up or copying a handle.
// A bounded handle must be valid protobuf string text. An empty handle is unrecognized. Neither proves ownership.
func (m *Manager) checkControl(ctx context.Context, r cursorControl) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	msg := r.ProtoReflect()
	if !msg.IsValid() || len(msg.GetUnknown()) != 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid cursor control request"))
	}
	if int64(r.SizeVT()) > m.args.RequestBytes {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("cursor request exceeds its encoded byte limit"), errors.ErrPermanent))
	}
	if r.GetHandle() == "" {
		return lostHandle(ctx)
	}
	if !utf8.ValidString(r.GetHandle()) {
		return errors.ErrInvalidArgument(ctx, errors.New("cursor handle is not valid UTF-8"))
	}
	return nil
}

// close refuses general cursor release without consulting a provider.
func (m *Manager) close(ctx context.Context, principal model.Principal, request *pb.CloseCursorRequest) error {
	return generalCursorUnsupported(ctx)
}

// Stream counts the entire call, including synchronous delivery and cleanup, as one admission. It checks the
// outer request's byte ceiling before opening. Until general opening is supported, it delivers no pages.
func (m *Manager) Stream(ctx context.Context, request *pb.ExecuteQueryRequest, send func(*pb.ExecuteQueryResponse) error) (err error) {
	ctx, leave, err := m.gate().Enter(ctx)
	if err != nil {
		return err
	}
	defer leave()
	principal, err := auth.Principal(ctx)
	if err != nil {
		return err
	}
	if send == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("query stream requires a page consumer"))
	}
	plan, err := model.FreezeStreamPlan(ctx, request, m.args.RequestBytes)
	if err != nil {
		return err
	}
	cursor, err := m.admitOpen(ctx, principal, plan, request.GetQuery())
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.args.Limits.CloseTimeout)
		defer cancel()
		err = errors.Join(err, m.close(closeCtx, principal, &pb.CloseCursorRequest{Handle: cursor.Handle}))
	}()
	for page := cursor.NextPage; ; page++ {
		batch, err := m.fetch(ctx, principal, &pb.FetchCursorRequest{Handle: cursor.Handle, Page: page}, false)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		eof := batch.Eof
		if err := send(&pb.ExecuteQueryResponse{SnapshotId: cursor.SnapshotId, Page: batch}); err != nil {
			return err
		}
		if eof {
			return ctx.Err()
		}
	}
}

// Shutdown permanently closes admission, cancels and joins admitted calls and leaves providers caller-owned.
// Canceling the wait does not reopen admission. General cursor creation and retained cursor cleanup are not implemented.
func (m *Manager) Shutdown(ctx context.Context) error { return m.gate().Close(ctx) }
