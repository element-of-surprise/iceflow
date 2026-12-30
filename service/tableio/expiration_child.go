package tableio

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"io"
	"iter"
	"strconv"

	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// PreviewExpiration returns a local metadata-only child, or nil without error if there is nothing to expire.
// It recomputes the selection of [Manager.ReadExpirationCandidates] inside a fresh protected read of the
// exact supplied base; it does not check whether that base remains current. It accepts no prior candidate IDs.
// The caller owns the returned bytes. No object is uploaded, no FileIO or cleanup callback is installed, and
// neither READ nor the caller-supplied time authorizes maintenance or publication.
func (m *Manager) PreviewExpiration(ctx context.Context, store *catalog.Store, r MetadataRead, p ExpirationPolicy) ([]byte, error) {
	if err := p.validate(ctx); err != nil {
		return nil, err
	}
	if r.Record.Location() == "" {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("expiration preview needs an exact catalog record"))
	}
	return protectedTable(ctx, store, r, maxClosureObjects, func(root *catalog.ReadRoot) ([]byte, error) {
		raw, err := m.metadataBytes(ctx, root, r)
		if err != nil {
			return nil, err
		}
		return p.child(ctx, raw, r.Table)
	})
}

// RecheckExpiration recomputes a nonempty metadata-only child under fresh READ and compares its exact bytes
// with candidate. Before releasing the cursor it also reads current and requires the same catalog record,
// table UUID and metadata key. An unrelated catalog advance therefore refuses the candidate without rebasing.
// The caller must not modify candidate during the check. Success is an observation, not a maintenance grant,
// trusted clock, continuous registration, reservation, publication fence or physical deletion permission.
func (m *Manager) RecheckExpiration(ctx context.Context, s *catalog.Store, r MetadataRead, p ExpirationPolicy, candidate []byte) error {
	if err := p.validate(ctx); err != nil {
		return err
	}
	if len(candidate) > flatLimit {
		return flatBound(ctx)
	}
	if len(candidate) == 0 || r.Record.Location() == "" {
		return errors.ErrInvalidArgument(ctx, errors.New("expiration replay needs an exact base and nonempty candidate"))
	}
	_, err := protectedTable(ctx, s, r, maxClosureObjects, func(root *catalog.ReadRoot) (struct{}, error) {
		raw, err := m.metadataBytes(ctx, root, r)
		if err != nil {
			return struct{}{}, err
		}
		got, err := p.child(ctx, raw, r.Table)
		if err != nil {
			return struct{}{}, err
		}
		if !bytes.Equal(got, candidate) {
			return struct{}{}, errors.ErrInvalidArgument(ctx, errors.New("expiration replay differs from candidate metadata"))
		}
		return struct{}{}, r.checkCurrent(ctx, s)
	})
	return err
}

// checkCurrent observes the exact selected catalog record and table head, without rebasing or fencing a write.
func (r MetadataRead) checkCurrent(ctx context.Context, s *catalog.Store) error {
	v, err := s.Current(ctx)
	if err != nil {
		return err
	}
	ref := v.Pointer.Snapshot
	tb, ok := v.Snapshot.GetTables().Get(r.Table.GetName())
	if v.Pointer.SnapshotID != r.Snapshot || model.NewObjectKey(ref.Location, ref.Digest) != r.Record || !ok ||
		tb.GetID() != r.Table.GetID() || tb.GetMetadata().Location != r.Table.GetMetadata().Location || tb.GetMetadata().Digest != r.Table.GetMetadata().Digest {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed,
			errors.Join(errors.New("maintenance base is no longer current"), errors.ErrPermanent))
	}
	return ctx.Err()
}

// child removes selected snapshots and trims the snapshot log at its last missing snapshot. It validates the
// source log's membership and final head before selection, then reuses the private ID index to trim the log.
// The resulting metadata uses the proposed time, not the builder's clock. Log comparison streams both histories.
// Selection and raw record retention use the same native snapshot inventory, in source order. Retained records
// are borrowed from the source until marshaling; discarded snapshot records need no per-record byte copy.
func (p ExpirationPolicy) child(ctx context.Context, raw []byte, tb model.ImTable) ([]byte, error) {
	meta, err := expirationParent(ctx, raw, tb.GetID(), p.Inventory)
	if err != nil {
		return nil, err
	}
	all := meta.snapshots
	ids, err := p.selectAncestors(ctx, meta)
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	if err := refuseStatistics(ctx, meta); err != nil {
		return nil, err
	}
	if err := metadataDeletionMode(ctx, meta.Properties().Get(table.MetadataDeleteAfterCommitEnabledKey, "false")); err != nil {
		return nil, err
	}
	if p.AsOfMS < meta.LastUpdatedMillis() {
		return nil, flatRefusal(ctx, "expiration preview time precedes the selected metadata")
	}
	fields, err := metadataFields(ctx, raw)
	if err != nil {
		return nil, err
	}
	remaining := meta.positions
	for _, id := range ids {
		delete(remaining, id)
	}
	retained := make([]json.RawMessage, 0, len(remaining))
	retained, err = selectRecords(ctx, fields["snapshots"], retained, len(all), func(i int) bool {
		_, keep := remaining[all[i].SnapshotID]
		return keep
	})
	if err != nil {
		return nil, err
	}
	fields["snapshots"], err = json.Marshal(retained)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	count, skip := 0, 0
	for entry := range meta.SnapshotLogs() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		count++
		if _, keep := remaining[entry.SnapshotID]; !keep {
			skip = count
		}
	}
	if skip != 0 {
		fields["snapshot-log"], err = expirationLog(ctx, fields["snapshot-log"], skip, count-skip, nil)
		if err != nil {
			return nil, err
		}
	}
	edit, err := previousEdit(ctx, meta, tb.GetMetadata().Location)
	if err != nil {
		return nil, err
	}
	fields["metadata-log"], err = edit.apply(ctx, fields["metadata-log"])
	if err != nil {
		return nil, err
	}
	fields["last-updated-ms"] = json.RawMessage(strconv.FormatInt(p.AsOfMS, 10))
	out, err := json.Marshal(fields)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if len(out) > flatLimit {
		return nil, flatBound(ctx)
	}
	check, err := table.ParseMetadataBytes(out)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if err := checkExpirationSuffix(ctx, meta.SnapshotLogs(), check.SnapshotLogs(), skip); err != nil {
		return nil, err
	}
	if err := overwriteAppend(ctx, meta.PreviousFiles(), check.PreviousFiles(), edit.skip, edit.last); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// checkExpirationSuffix compares every decoded ID and timestamp, including repeated visits, without collecting logs.
func checkExpirationSuffix(ctx context.Context, parent, child iter.Seq[table.SnapshotLogEntry], skip int) error {
	next, stop := iter.Pull(child)
	defer stop()
	for entry := range parent {
		if err := ctx.Err(); err != nil {
			return err
		}
		if skip > 0 {
			skip--
			continue
		}
		if got, ok := next(); !ok || got != entry {
			return manifestCorrupt(ctx, errors.New("expiration log differs from retained suffix"))
		}
	}
	if _, ok := next(); ok || skip != 0 {
		return manifestCorrupt(ctx, errors.New("expiration log length differs from retained suffix"))
	}
	return ctx.Err()
}

// appendParentLog checks all predecessor entries, retains the native previous-versions suffix and appends
// the exact parent file and time. When the suffix is empty it does not copy discarded records.
func appendParentLog(ctx context.Context, meta table.Metadata, raw json.RawMessage, loc string) (json.RawMessage, error) {
	edit, err := previousEdit(ctx, meta, loc)
	if err != nil {
		return nil, err
	}
	return edit.apply(ctx, raw)
}

// apply copies the planned suffix from the same parent's raw log, preserving extensions on retained entries.
func (e previousLogEdit) apply(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	if e.keep == 0 {
		out, err := json.Marshal([1]table.MetadataLogEntry{e.last})
		if err != nil {
			return nil, manifestCorrupt(ctx, err)
		}
		return out, nil
	}
	last, err := json.Marshal(e.last)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	return expirationLog(ctx, raw, e.skip, e.keep, last)
}

// expirationLog skips the discarded prefix and borrows only retained records from the validated parent array.
// The counts come from that same parent's native log. The returned compact JSON owns its bytes.
func expirationLog(ctx context.Context, raw json.RawMessage, skip, keep int, last json.RawMessage) (json.RawMessage, error) {
	entries := make([]json.RawMessage, 0, keep+1)
	entries, err := selectRecords(ctx, raw, entries, skip+keep, func(i int) bool { return i >= skip })
	if err != nil {
		return nil, err
	}
	if last != nil {
		entries = append(entries, last)
	}
	out, err := json.Marshal(entries)
	if err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	return out, nil
}

// metadataFields indexes the top-level members of an already validated Iceberg object without copying their
// payloads. The caller may replace map entries, but must not mutate their borrowed bytes or raw during the edit.
func metadataFields(ctx context.Context, raw []byte) (map[string]json.RawMessage, error) {
	d := jsontext.NewDecoder(bytes.NewBuffer(raw), jsontext.AllowDuplicateNames(true))
	if t, err := d.ReadToken(); err != nil || t.Kind() != '{' {
		return nil, manifestCorrupt(ctx, errors.Join(err, errors.New("expected a metadata object")))
	}
	fields := make(map[string]json.RawMessage)
	for d.PeekKind() != '}' {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t, err := d.ReadToken()
		if err != nil {
			return nil, manifestCorrupt(ctx, err)
		}
		name := t.String()
		if _, ok := fields[name]; ok {
			return nil, manifestCorrupt(ctx, errors.New("duplicate metadata property"))
		}
		v, err := d.ReadValue()
		if err != nil {
			return nil, manifestCorrupt(ctx, err)
		}
		end := d.InputOffset()
		fields[name] = raw[end-int64(len(v)) : end : end]
	}
	if _, err := d.ReadToken(); err != nil {
		return nil, manifestCorrupt(ctx, err)
	}
	if _, err := d.ReadToken(); err != io.EOF {
		return nil, manifestCorrupt(ctx, errors.Join(err, errors.New("unexpected data after metadata object")))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return fields, nil
}

// selectRecords appends views into raw for selected positions in a validated metadata array, or all if keep is nil.
// A mismatch with the native record count, trailing input or observed cancellation returns no records.
func selectRecords(ctx context.Context, raw []byte, dst []json.RawMessage, count int, keep func(int) bool) ([]json.RawMessage, error) {
	d := jsontext.NewDecoder(bytes.NewBuffer(raw), jsontext.AllowDuplicateNames(true))
	if t, err := d.ReadToken(); err != nil || t.Kind() != '[' {
		return nil, manifestCorrupt(ctx, errors.Join(err, errors.New("expected a metadata array")))
	}
	for i := range count {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if keep != nil && !keep(i) {
			if err := d.SkipValue(); err != nil {
				return nil, manifestCorrupt(ctx, err)
			}
			continue
		}
		v, err := d.ReadValue()
		if err != nil {
			return nil, manifestCorrupt(ctx, err)
		}
		end := d.InputOffset()
		dst = append(dst, raw[end-int64(len(v)):end:end])
	}
	if t, err := d.ReadToken(); err != nil || t.Kind() != ']' {
		return nil, manifestCorrupt(ctx, errors.Join(err, errors.New("metadata array length differs from parsed count")))
	}
	if _, err := d.ReadToken(); err != io.EOF {
		return nil, manifestCorrupt(ctx, errors.Join(err, errors.New("unexpected data after metadata array")))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return dst, nil
}
