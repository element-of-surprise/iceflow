//go:build iceflow_local_demo

package catalog

import (
	"bytes"
	"crypto/sha256"
	"io/fs"
	"os"
	"strings"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/internal/input"
	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// LocalReads owns an in-memory copy of a pristine offline demo catalog and a volatile, canonically bound dispatch
// pool in the same namespace. It cannot open remote storage and must never be used for deployment or recovery. No
// change is written to the seed.
type LocalReads struct {
	target *blob.Local
	domain *identityDomain
}

// NewLocalReads copies a freshly generated local seed's objects/iceflow directory into private memory, funds the
// canonical control pool of that new namespace once and opens it. The caller owns root and must trust the seed and
// keep it unchanged during loading. It refuses transaction history, a nonempty lifetime registry, unknown control files
// and provider names, so a seed cannot supply pool records. Provider records share the namespace's object, byte and
// name limits. Every client comes from one factory of that namespace, so attachments see the same funding.
func NewLocalReads(ctx context.Context, root *os.Root) (*LocalReads, error) {
	if root == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("local read seed root is required"))
	}
	scope := localScope()
	target, err := blob.NewLocal(ctx, scope.Container, scope.Prefix)
	if err != nil {
		return nil, err
	}
	seed, err := root.OpenRoot("objects/iceflow")
	if err != nil {
		return nil, err
	}
	err = errors.Join(importLocal(ctx, seed, canonicalView{store: target.Client(), layout: newLayout(scope)}), seed.Close())
	if err != nil {
		return nil, err
	}
	pool, err := canonicalPool(ctx, target.Client, scope, sizes.GiB)
	if err != nil {
		return nil, err
	}
	if err := fundLocal(ctx, pool); err != nil {
		return nil, err
	}
	domain := &identityDomain{pool: pool}
	if err := domain.recover(ctx); err != nil {
		return nil, err
	}
	return &LocalReads{target: target, domain: domain}, nil
}

// fundLocal creates the empty canonical root of a namespace that this process has just created. It is never a reopen
// or repair: the create fails if any root already exists, and no other caller provisions a pool.
func fundLocal(ctx context.Context, p scopeCells) error {
	raw, err := proto.Marshal(&dispatch.ScopeCells{FormatVersion: 1, Account: p.scope.Account, Container: p.scope.Container, Prefix: p.scope.Prefix, Capacity: p.capacity})
	if err != nil {
		return err
	}
	return putLocal(ctx, p.cells, p.root, raw)
}

// putLocal creates an initial value once in a fresh memory store. Only a dispatched acknowledgement
// with a strong version establishes creation; it does not read back, adopt an existing value or resend.
func putLocal(ctx context.Context, s blob.Store, name string, data []byte) error {
	result, err := s.Put(ctx, blob.PutArgs{Location: name, Size: int64(len(data)), SHA256: sha256.Sum256(data), Body: &bodyReader{data: data}, IfNoneMatch: true})
	return writeOutcome(ctx, result, "", err)
}

// importLocal copies only regular files from the seed, requiring the four initial anchors and no enrolled work.
// It observes cancellation between reads of each file, not during a blocked filesystem call.
func importLocal(ctx context.Context, root *os.Root, s blob.Store) error {
	empty, err := proto.Marshal(&storage.LifetimesRecord{FormatVersion: 1})
	if err != nil {
		return err
	}
	anchors := map[string]bool{currentName: false, publicationName: false, lifetimesName: false, gcLeaseName: false}
	err = fs.WalkDir(root.FS(), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return errors.New("local seed contains a nonregular file")
		}
		_, anchor := anchors[path]
		if !anchor && !strings.HasPrefix(path, "catalog/snapshots/") && !strings.HasPrefix(path, "control/genesis/") &&
			!strings.HasPrefix(path, "control/generations/") && !strings.HasPrefix(path, "tables/sales/items/attempts/") &&
			!strings.HasPrefix(path, "tables/sales/orders/attempts/") {
			return errors.New("local seed contains unexpected work or catalog objects")
		}
		f, err := root.Open(path)
		if err != nil {
			return err
		}
		data, readErr := input.ReadLimited(ctx, f, 4*sizes.MiB+1)
		if err := errors.Join(readErr, f.Close()); err != nil {
			return err
		}
		if len(data) > 4*sizes.MiB || path == lifetimesName && !bytes.Equal(data, empty) ||
			(path == publicationName || path == gcLeaseName) && len(data) != 0 {
			return errors.New("oversized seed file or nonempty local control anchor")
		}
		if anchor {
			anchors[path] = true
		}
		return putLocal(ctx, s, path, data)
	})
	if err != nil {
		return err
	}
	for _, found := range anchors {
		if !found {
			return errors.New("local seed lacks a required catalog anchor")
		}
	}
	return nil
}

// Objects returns a read-only view of the in-memory data for a native closure resolver, table reader and cache. It
// is the canonicalView every attachment uses, so it reports provider records as absent, omits them from listings and
// fails on a malformed listing entry; the pool records are never table data.
func (l *LocalReads) Objects() blob.Store {
	return canonicalView{store: l.target.Reader(), layout: newLayout(localScope())}
}

// localDispatch only attaches clients from the same private memory namespace and recovered local domain.
type localDispatch struct{ local *LocalReads }

// Attach binds a fresh client from the pool's own factory, a new client of the same memory namespace, to the single
// process-local dispatch pool. It accepts no target client.
func (d localDispatch) Attach(a ControlAttachArgs) (ControlClient, error) {
	return d.local.domain.bindCanonical(context.Background(), a)
}

// localNoPublisher rejects every publication, irrespective of the principal, generation or apparent owner.
type localNoPublisher struct{}

// CheckPublisher refuses both admission and publication of writes through the tagged local frontend.
func (localNoPublisher) CheckPublisher(ctx context.Context, _ PublisherCheck) error {
	return unsupported(ctx, "local reads cannot publish")
}

// Open verifies the existing current catalog with the supplied signature policy and returns the local read Store.
// It uses only its private in-memory dispatcher and a publisher that always refuses. The caller owns the Store.
func (l *LocalReads) Open(ctx context.Context, sig SignatureVerifier, access AccessChecker, closure ClosureResolver) (*Store, error) {
	if l == nil || l.domain == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("uninitialized local warehouse"))
	}
	s, err := New(ctx, NewArgs{Scope: localScope(), Incarnation: uuid.New().String(),
		Dependencies: Dependencies{Signatures: sig, Access: access, Closure: closure, Publishers: localNoPublisher{}, Control: localDispatch{l}},
		Retention:    Retention{History: time.Hour, ResultPayload: time.Hour, OrphanGrace: time.Hour}, Readers: 8, Writers: 8, PublicationQueue: 4,
		ResultRows: 4096, ResultBytes: sizes.MiB, RetainedControlBytes: l.domain.pool.capacity,
		ClockPolicy:   ClockPolicy{MaxUncertainty: time.Second, ServerTimeError: 250 * time.Millisecond, MaxRateErrorPPM: 1000, MaxSampleAge: time.Minute},
		PairedSection: 10 * time.Second, MaximumLifetime: 10 * time.Minute, PublicationWait: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	if _, err := s.Current(ctx); err != nil {
		return nil, errors.Join(err, s.Close(context.WithoutCancel(ctx)))
	}
	return s, nil
}
