package integrity

import (
	"sync/atomic"
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/db/sqldb"
)

// RestoreWriter binds an exact-base registration to the plan that acquired it, without retaining credentials.
// The caller must keep both registration and reservation live and stop work upon loss.
type RestoreWriter struct {
	plan         RestorePlan
	pin          catalog.Pinned
	identity     catalog.Identity
	ticket       model.PublicationTicket
	declarations *atomic.Bool
}

// AdmitWriter registers the frozen restore plan and returns the association needed for protected row checks.
// On success the caller owns the registration and its release. Failure decides no transaction outcome.
func (p *RestorePlan) AdmitWriter(ctx context.Context, a WriterPinArgs) (*RestoreWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("missing restore plan"))
	}
	bound := *p
	pin, err := bound.PinWriter(ctx, a)
	if err != nil {
		return nil, err
	}
	return &RestoreWriter{plan: bound, pin: pin, identity: a.Identity, ticket: a.Reservation, declarations: new(atomic.Bool)}, nil
}

// Pinned returns the original registration for maintenance and release, not evidence that it is still live.
func (w RestoreWriter) Pinned() catalog.Pinned { return w.pin }

// RestoreCheckArgs supplies fresh read authority and bounded compute for checking a registered restore's final rows.
type RestoreCheckArgs struct {
	// Tables reads the supported flat Iceberg profile through independently admitted exact-head cursors.
	Tables *tableio.Manager
	// Database is an isolated caller-owned DuckDB with native resource limits and external access disabled.
	Database *sqldb.DB
	// Compiler bounds local and foreign probes.
	Compiler *compile.Compiler
	// Credential must prove the request principal and independently allow every read.
	Credential auth.Credential
	// Deadline bounds each read registration and cannot exceed the writer's registered hard deadline.
	Deadline time.Time
	// CloseTimeout bounds each cursor's independent release.
	CloseTimeout time.Duration
	// Rows bounds total decoded final rows across participants, not peak memory or bytes.
	Rows int
}

// validate rejects missing resources or invalid bounds before accessing the catalog.
func (a RestoreCheckArgs) validate(ctx context.Context) error {
	if a.Tables == nil || a.Database == nil || a.Compiler == nil || a.Deadline.IsZero() || a.CloseTimeout <= 0 || a.Rows <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("incomplete restore row check"))
	}
	return nil
}

// CheckRows reads the exact requested source for each target and the planning base for each unchanged peer,
// under fresh READ checks in addition to the writer admission. Each selected catalog record must be one of
// the registered roots. It then evaluates the current constraints without exposing the rows. Success does
// not establish registry compatibility, live writer authority, a validation receipt or permission to publish.
func (w *RestoreWriter) CheckRows(ctx context.Context, a RestoreCheckArgs) error {
	return w.check(ctx, a, nil)
}

// check optionally captures exact images, checks shared object identities and selects the profile by schema. Evolved
// builds and replays must satisfy the receipt's full enforcement restrictions before any files can be staged.
func (w *RestoreWriter) check(ctx context.Context, a RestoreCheckArgs, build *restoreCaptures) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.validate(ctx); err != nil {
		return err
	}
	if w == nil || w.plan.store == nil || a.Deadline.After(w.pin.Registration.Deadline) {
		return errors.ErrInvalidArgument(ctx, errors.New("missing restore writer or read exceeds its deadline"))
	}
	p := w.plan
	if err := proveRequestCaller(ctx, p.store, p.request, a.Credential); err != nil {
		return err
	}
	b, err := BindRestoreRequest(ctx, p.request, p.base.Snapshot, p.limits, p.peers)
	if err != nil {
		return err
	}
	roots := make(map[model.ObjectKey]bool)
	for _, ref := range w.pin.Registration.Roots.All() {
		roots[model.NewObjectKey(ref.Location, ref.Digest)] = true
	}
	base := p.base.Snapshot
	ref := p.base.Pointer.Snapshot
	versions := map[model.SnapshotID]restoreRecord{base.GetID(): {base, model.NewObjectKey(ref.Location, ref.Digest)}}
	targets := make(map[model.TableID]model.SnapshotID, len(b.Writes))
	for _, s := range b.Selections {
		targets[s.Table] = s.Source
	}
	names := make(map[model.TableID]model.TableName)
	for name, t := range base.GetTables().All() {
		names[t.GetID()] = name
	}
	images := make(map[model.TableID]RestoreImage, len(b.Rules.Reads))
	room := a.Rows
	for _, id := range b.Rules.Reads {
		if err := ctx.Err(); err != nil {
			return err
		}
		sid, ok := targets[id]
		if !ok {
			sid = base.GetID()
		}
		v, ok := versions[sid]
		if !ok {
			v.snapshot, v.record, err = p.store.AtRecord(ctx, sid)
			if err != nil {
				return err
			}
			versions[sid] = v
		}
		tb, ok := v.snapshot.GetTables().Get(names[id])
		if !roots[v.record] || !ok || tb.GetID() != id || v.snapshot.GetID() != sid {
			return errors.ErrInvalidArgument(ctx, errors.New("restore input differs from registered catalog or table"))
		}
		r := tableio.MetadataRead{Table: tb, Snapshot: sid, Record: v.record, Credential: a.Credential, Deadline: a.Deadline, CloseTimeout: a.CloseTimeout}
		var rows tableio.FlatTable
		if _, target := targets[id]; build != nil && target {
			source, err := build.capture(ctx, r)
			if err != nil {
				return err
			}
			pair := restoreInputs{current: source.Image, source: source.Image}
			if sid != base.GetID() {
				br := versions[base.GetID()]
				if !roots[br.record] {
					return errors.ErrInvalidArgument(ctx, errors.New("restore parent is not registered"))
				}
				r.Table, ok = base.GetTables().Get(names[id])
				if !ok || r.Table.GetID() != id {
					return errors.ErrInvalidArgument(ctx, errors.New("missing current restore parent"))
				}
				r.Snapshot, r.Record = base.GetID(), br.record
				current, err := build.capture(ctx, r)
				if err != nil {
					return err
				}
				pair.current = current.Image
				if err := tableio.CheckRestoreObjects(ctx, pair.current, pair.source); err != nil {
					return err
				}
				pair.evolved = !source.Rows.Schema.Equal(current.Rows.Schema)
				if pair.evolved {
					if len(b.Rules.Local) != 0 || len(b.Rules.Foreign) != 0 {
						return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
							errors.Join(errors.New("evolved restore cannot retain constraints"), errors.ErrPermanent))
					}
					for _, selection := range b.Selections {
						current, ok := base.GetTables().Get(selection.Name)
						if !ok || current.GetIndexes().Len() != 0 {
							return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
								errors.Join(errors.New("evolved restore requires unindexed targets"), errors.ErrPermanent))
						}
					}
				}
			}
			build.pairs[id] = pair
			rows = source.Rows
		} else {
			rows, err = a.Tables.ReadRewriteTable(ctx, p.store, r)
		}
		if err != nil {
			return err
		}
		if rows.Batch.NumRows() > room {
			return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("restore final images exceed row bound"), errors.ErrPermanent))
		}
		room -= rows.Batch.NumRows()
		images[id] = RestoreImage{Schema: rows.Schema, Rows: rows.Batch}
	}
	return CheckRestoreRows(ctx, RestoreRowsArgs{Rules: RestoreRuleArgs{Snapshot: base, Targets: b.Writes, Limits: p.limits, Participants: p.peers}, Images: images, Database: a.Database, Compiler: a.Compiler})
}

// restoreRecord identifies one exact committed catalog used to select final row inputs.
type restoreRecord struct {
	snapshot model.ImCatalogSnapshot
	record   model.ObjectKey
}
