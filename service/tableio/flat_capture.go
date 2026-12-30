package tableio

import (
	"crypto/sha256"
	"slices"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// FlatCapture contains the decoded current rows and the exact native files read to obtain them. Neither field
// contains a live handle or registration.
type FlatCapture struct {
	// Rows holds the frozen schema, batch and partition layout.
	Rows FlatTable
	// Image owns independent mutable object bytes, not shared with the cache or frozen rows.
	Image FlatImageArgs
}

// CaptureFlat reads a trusted [MetadataRead] under the same cursor, credential, row and byte bounds as
// [Manager.ReadFlatTable]. In that single scan it also captures the exact current managed metadata, list,
// manifests and live data, under the admitting store's configured scope. It does not collect retained history.
// Unlike the row-only scan, capture requires the catalog rewrite schema profile and refuses paths outside
// the selected table's managed namespace. The source-byte
// bound is not a peak memory bound. Admission checks the supplied table head against the selected catalog snapshot,
// not merely its retained closure; other supplied table fields remain trusted input. Any read or cleanup failure
// discards both results. A successful capture can be reopened locally but is neither ongoing read authority,
// deletion protection nor evidence of currentness at any later time.
func (m *Manager) CaptureFlat(ctx context.Context, store *catalog.Store, r MetadataRead) (FlatCapture, error) {
	return m.capture(ctx, store, r, rewriteFields)
}

// CaptureProjection captures the same managed files with the admission, ownership and bounds of
// [Manager.CaptureFlat], but decodes the read-only scan profile for metadata-only binding checks.
// Its result does not establish row-rewrite eligibility.
func (m *Manager) CaptureProjection(ctx context.Context, store *catalog.Store, r MetadataRead) (FlatCapture, error) {
	return m.capture(ctx, store, r, scanFields)
}

// capture keeps the selected cursor open until the profile's complete capture returns.
func (m *Manager) capture(ctx context.Context, store *catalog.Store, r MetadataRead, p fieldProfile) (FlatCapture, error) {
	return protectedTable(ctx, store, r, 64, func(root *catalog.ReadRoot) (FlatCapture, error) {
		return m.captureRoot(ctx, root, r, p)
	})
}

// captureRoot captures one table while its caller retains the matching admitted cursor.
func (m *Manager) captureRoot(ctx context.Context, root *catalog.ReadRoot, r MetadataRead, p fieldProfile) (FlatCapture, error) {
	scope, ok := root.Scope()
	if !ok {
		return FlatCapture{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("admitted root lacks storage scope"))
	}
	return captureFlat(ctx, scope, r.Table, m.flatSource(root, r.Credential), p)
}

// captureFlat gives the mutable image its own copies, so even a decoder that borrows input storage cannot expose
// its decoded values through the returned file bytes. All partial copies are discarded on failure.
func captureFlat(ctx context.Context, scope catalog.Scope, tb model.ImTable, source flatSource, p fieldProfile) (FlatCapture, error) {
	g := FlatImageArgs{Table: tb, Scope: scope}
	get := func(ctx context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
		if !scope.MatchesTableObject(loc, tb.GetName(), role, "") {
			return nil, flatRefusal(ctx, "capture requires a managed file of the selected table and role")
		}
		data, err := source(ctx, loc, role, limit)
		if err != nil {
			return nil, err
		}
		if int64(len(data)) > limit {
			return nil, flatBound(ctx)
		}
		ref := model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)}
		g.Objects = append(g.Objects, FlatImageObject{Object: catalog.ClosureObject{Role: role, Ref: ref}, Bytes: slices.Clone(data)})
		return data, nil
	}
	rows, err := readFlatSnapshot(ctx, flatSelection{id: tb.GetID(), root: tb.GetMetadata(), read: get, profile: p})
	if err != nil {
		return FlatCapture{}, err
	}
	g.Table = tb.SetMetadata(rows.Layout.metadata)
	return FlatCapture{Rows: rows, Image: g}, nil
}
