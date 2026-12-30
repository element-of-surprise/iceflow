package tableio

import (
	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// CaptureCompaction returns the complete protected flat input for a proposed whole-table small-file merge.
// The exact catalog record is required. Every live file must use the default spec and the same tuple (empty or
// one supported nullable identity), with unsorted default order zero and no statistics files. Retired layouts
// are retained. Different input tuples or spec IDs are not a single-file merge. It returns nil without error
// if fewer than two live Parquet files exist or any exceeds maxBytes (inclusive, at most 4 MiB). Size is checked
// on verified bytes after [Manager.CaptureFlat]'s bounded scan; it is not an I/O or peak memory limit. Tombstones and
// historical files do not count. The caller owns a successful capture, not continuing deletion protection,
// writer authority or evidence the record is still current. Nothing is staged, uploaded, published or deleted.
func (m *Manager) CaptureCompaction(ctx context.Context, s *catalog.Store, r MetadataRead, maxBytes int64) (*FlatCapture, error) {
	if err := r.compactionLimit(ctx, maxBytes); err != nil {
		return nil, err
	}
	c, err := m.CaptureFlat(ctx, s, r)
	if err != nil {
		return nil, err
	}
	return c.compactionInputs(ctx, maxBytes)
}

// compactionLimit refuses invalid selection and per-file bounds before storage I/O.
func (r MetadataRead) compactionLimit(ctx context.Context, maxBytes int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Record.Location() == "" || maxBytes <= 0 || maxBytes > flatLimit {
		return errors.ErrInvalidArgument(ctx, errors.New("compaction requires an exact record and bounded positive file size"))
	}
	return nil
}

// compactionInputs returns this capture only if its layout and every live input qualify.
func (c *FlatCapture) compactionInputs(ctx context.Context, maxBytes int64) (*FlatCapture, error) {
	v, err := restoreVersion(ctx, c.Image)
	if err != nil {
		return nil, err
	}
	meta, err := v.metadata(ctx)
	if err != nil {
		return nil, err
	}
	if err := compactLayout(ctx, meta); err != nil {
		return nil, err
	}
	if c.Rows.Layout.mixedFiles {
		return nil, nil
	}

	files := 0
	for _, file := range c.Image.Objects {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if file.Object.Role == catalog.RoleData {
			if file.Object.Ref.Size > maxBytes {
				return nil, nil
			}
			files++
		}
	}
	if files < 2 {
		return nil, nil
	}
	return c, nil
}

// RecheckCompaction reopens a caller-owned candidate against a fresh protected capture under the specified
// small-file ceiling. It checks [ReadFlatCompaction]'s graph and row invariants and observes the same catalog
// record and table head before releasing the cursor. The caller must not mutate candidate during the check.
// Success verifies the native graph only, not other catalog fields, output registration, maintenance permission,
// ongoing currentness, durability or a publication fence.
func (m *Manager) RecheckCompaction(ctx context.Context, s *catalog.Store, r MetadataRead, limit int64, candidate FlatImageArgs) error {
	if err := r.compactionLimit(ctx, limit); err != nil {
		return err
	}
	_, err := protectedTable(ctx, s, r, 64, func(root *catalog.ReadRoot) (struct{}, error) {
		base, err := m.captureRoot(ctx, root, r, rewriteFields)
		if err != nil {
			return struct{}{}, err
		}
		c, err := base.compactionInputs(ctx, limit)
		if err != nil {
			return struct{}{}, err
		}
		if c == nil {
			return struct{}{}, errors.ErrInvalidArgument(ctx, errors.New("selected table no longer qualifies for compaction"))
		}
		if _, err := ReadFlatCompaction(ctx, c.Image, candidate); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, r.checkCurrent(ctx, s)
	})
	return err
}

// compactLayout checks the selected flat reader's default layout before a merge. The reader already bound its
// partition transform by stable ID; merge eligibility additionally requires all live files in one default-spec tuple.
func compactLayout(ctx context.Context, meta table.Metadata) error {
	if err := refuseStatistics(ctx, meta); err != nil {
		return err
	}
	active := meta.PartitionSpecByID(meta.DefaultPartitionSpec())
	if active == nil || active.NumFields() > 0 && active.IsUnpartitioned() || meta.DefaultSortOrder() != 0 {
		return flatRefusal(ctx, "compaction requires an empty or identity spec and unsorted default order zero")
	}
	for _, order := range meta.SortOrders() {
		if order.OrderID() == 0 && order.Len() == 0 {
			return ctx.Err()
		}
	}
	return flatRefusal(ctx, "compaction requires an explicit unsorted order zero")
}
