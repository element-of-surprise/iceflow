package index

import (
	"bytes"
	"encoding/hex"
	"math"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
)

// StoredCheck selects one stored baseline to compare with the current writer encoding of its protected row scan.
type StoredCheck struct {
	// Store and Tables admit the exact catalog record and read its native and index files.
	Store  *catalog.Store
	Tables *tableio.Manager
	// Read binds the catalog record, table head, credential and deadline.
	Read tableio.MetadataRead
	// Constraint is the selected stored key UUID.
	Constraint string
	// Rows, Keys and KeyBytes bound scanned rows, distinct keys and individual encoded key bytes.
	Rows, Keys, KeyBytes int
	// RunBuffer is nonempty exclusive caller scratch, possibly overwritten even on failure. It is not retained.
	RunBuffer []byte
}

// validate checks required providers and positive bounds before any catalog access.
func (a StoredCheck) validate(ctx context.Context) error {
	if a.Store == nil || a.Tables == nil || a.Rows <= 0 || a.Keys <= 0 || a.KeyBytes <= 0 || len(a.RunBuffer) == 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("stored index comparison requires providers and positive scan and scratch bounds"))
	}
	return nil
}

// CheckStored rebuilds a zero- or single-run baseline from a protected full scan at the selected record.
// The stored count, key range and entire file must match this writer's output. No externally supplied SSTable is
// opened. A semantically equivalent file from a different encoding may be refused. Success is an observation of
// those bytes and rows, not authority to answer a later lookup, a negative result, or evidence for a commit.
func CheckStored(ctx context.Context, args StoredCheck) error {
	return checkStored(ctx, args, nil, nil, storedLimits{1, int64(len(args.RunBuffer))})
}

// VerifyArgs selects one expected descriptor at an exact catalog record for protected full-scan verification.
type VerifyArgs struct {
	// Read carries the selected table head, snapshot, record, credential and bounded cleanup deadline.
	Read tableio.MetadataRead
	// Index supplies the expected constraint and manifest identity; supplied size and enrichment must match.
	Index model.IndexRef
	// Rows and Keys are positive limits on scanned rows and distinct encoded keys.
	Rows, Keys int
	// RunBuffer is nonempty exclusive scratch, reused for each reconstructed file. It also bounds the combined key
	// payload retained from the full scan. Verification may overwrite it but never retains it.
	RunBuffer []byte
}

// validate requires an expected descriptor and positive replay limits independently of the stored data.
func (a VerifyArgs) validate() error {
	if a.Index.ConstraintID == "" || a.Index.Manifest.Location == "" || a.Index.Manifest.Size < 0 ||
		a.Rows <= 0 || a.Keys <= 0 || len(a.RunBuffer) == 0 {
		return errors.New("index verification requires an expected descriptor, positive scan limits and scratch")
	}
	return nil
}

// Verify compares the selected catalog baseline and protected native rows as [CheckStored] does, also requiring the
// expected manifest identity and any supplied enrichment. The manager caps the key size, stored run and run
// reconstruction scratch; the reader's shared source limit also applies to the stored files. Success establishes only
// equality with this writer's encoding at that selection, not authority to probe or publish. Multiple runs must
// cover the full scan's non-NULL keys and fit both the run count and total byte bounds. Overlapping ranges must
// each encode the current absolute count of every covered key, including keys also present in a newer run.
func (m *Manager) Verify(ctx context.Context, a VerifyArgs) error {
	return m.verify(ctx, a, nil)
}

// CountAt returns the absolute count of one tuple at the exact selection in a, or zero and an error on failure.
// Each call performs a complete protected scan and stored-byte comparison before seeking in the locally rebuilt run or,
// for multiple runs, the verified scan counts. A permitted NULL tuple or absent key counts zero. Cells are borrowed in field order.
// Neither a match nor a miss establishes currentness, grants later access, or authorizes a constraint decision.
func (m *Manager) CountAt(ctx context.Context, a VerifyArgs, cells []*pb.Scalar) (uint64, error) {
	counts, err := m.CountsAt(ctx, a, [][]*pb.Scalar{cells})
	if err != nil {
		return 0, err
	}
	return counts[0], nil
}

// CountsAt performs one complete protected verification for 1 through 4096 borrowed tuples, then seeks their
// counts in input order under the same deadline. Duplicate tuples retain their positions. The caller must not
// modify the inputs during the call. Success returns caller-owned counts only for this selection; any failure
// returns nil, never a successful prefix. No run, read grant or proof for a later write escapes the call.
func (m *Manager) CountsAt(ctx context.Context, a VerifyArgs, tuples [][]*pb.Scalar) ([]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(tuples) == 0 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("protected count requires at least one tuple"))
	}
	if len(tuples) > 4096 {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("protected count exceeds tuple limit"), errors.ErrPermanent))
	}
	p := countProbe{tuples: tuples}
	if err := m.verify(ctx, a, &p); err != nil {
		return nil, err
	}
	return p.counts, nil
}

// countProbe holds an optional synchronous lookup over a reproduced file or verified full-scan counts.
type countProbe struct {
	tuples [][]*pb.Scalar
	counts []uint64
}

// finish runs a requested lookup only after verification, under the same deadline and key-size limit.
func (p *countProbe) finish(ctx context.Context, schema *storage.KeySchema, limit int, run []byte) error {
	if p == nil {
		return ctx.Err()
	}
	var err error
	p.counts, err = countTuples(ctx, schema, p.tuples, limit, run)
	return err
}

// fromCounts answers in caller order only after all runs agree with the full scan. The sorted counts
// and reusable encoding stay private to this verification. It tests the next scan key and its predecessor
// before binary search. Keys strictly between those neighbors are known misses; a backward step also tries
// the preceding scan entry, and larger jumps search only their own side. Every tuple still goes through validation.
func (p *countProbe) fromCounts(ctx context.Context, schema *storage.KeySchema, limit int, verified []keyCount) error {
	if p == nil {
		return ctx.Err()
	}
	size, err := keyBaseSize(ctx, schema, limit)
	if err != nil {
		return err
	}
	out := make([]uint64, len(p.tuples))
	var scratch []byte
	next := 0
	for i, tuple := range p.tuples {
		key, present, err := encodeInto(ctx, schema, tuple, size, limit, scratch)
		if err != nil {
			return err
		}
		if present {
			scratch = key
			if next == len(verified) || verified[next].key != string(key) {
				if next > 0 && verified[next-1].key == string(key) {
					out[i] = verified[next-1].count
					continue
				}
				lo, hi := 0, len(verified)
				switch {
				case next < hi && verified[next].key < string(key):
					lo = next + 1
				case next > 0 && verified[next-1].key > string(key):
					hi = next - 1
					if hi > 0 && verified[hi-1].key == string(key) {
						next = hi
						out[i] = verified[next-1].count
						continue
					}
				default:
					continue
				}
				pos, ok := slices.BinarySearchFunc(verified[lo:hi], key, func(e keyCount, k []byte) int {
					return bytes.Compare([]byte(e.key), k)
				})
				next = lo + pos
				if !ok {
					continue
				}
			}
			out[i] = verified[next].count
			next++
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p.counts = out
	return nil
}

// verify applies the manager's limits to both verification and an optional lookup.
func (m *Manager) verify(ctx context.Context, a VerifyArgs, probe *countProbe) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m == nil || m.args.Catalog == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("index verification requires a configured manager"))
	}
	if err := a.validate(); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	keyBytes, buf := m.buildLimits(a.RunBuffer)
	return checkStored(ctx, StoredCheck{Store: m.args.Catalog, Tables: m.args.Tables, Read: a.Read,
		Constraint: a.Index.ConstraintID, Rows: a.Rows, Keys: a.Keys, KeyBytes: keyBytes, RunBuffer: buf},
		&a.Index, probe, storedLimits{m.args.MaximumRuns, m.args.RunBytes})
}

// buildLimits caps the caller's scratch and representable key size at this manager's configured byte limits.
func (m *Manager) buildLimits(buf []byte) (int, []byte) {
	n := min(int64(len(buf)), m.args.RunBytes)
	return int(min(m.args.KeyBytes, int64(math.MaxInt))), buf[:n:n]
}

// storedLimits bounds the number and combined bytes of stored files independently of per-file reconstruction space.
type storedLimits struct {
	count int
	bytes int64
}

// checkStored reselects the descriptor independently of expected and compares the stored files with the full scan.
func checkStored(ctx context.Context, args StoredCheck, expected *model.IndexRef, probe *countProbe, limits storedLimits) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := args.validate(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, args.Read.Deadline)
	defer cancel()
	v, err := args.Tables.ReadIndexRows(ctx, args.Store, tableio.IndexRowsRead{
		Read: args.Read, Constraint: args.Constraint, Rows: args.Rows, RunBytes: limits.bytes,
		FileBytes: int64(len(args.RunBuffer)), MaxRuns: limits.count,
	})
	if err != nil {
		return err
	}
	fail := func() error {
		return errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("stored baseline differs from selected native rows"))
	}
	var manifest storage.IndexManifestRecord
	if err := manifest.UnmarshalVT(v.Manifest); err != nil {
		return errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
	}
	if expected != nil {
		ref := expected.Manifest
		if ref.Location != v.Index.Manifest.Location || ref.Digest != v.Index.Manifest.Digest ||
			ref.Size != 0 && ref.Size != int64(len(v.Manifest)) ||
			(expected.CodecVersion != 0 || expected.Definition != (model.Digest{})) &&
				(expected.CodecVersion != manifest.CodecVersion || hex.EncodeToString(expected.Definition[:]) != manifest.DefinitionSha256) {
			return fail()
		}
	}
	bounds := baselineBounds{countLimits{args.Rows, args.Keys}, args.KeyBytes, len(args.RunBuffer)}
	binding, counts, err := bounds.project(ctx, v.Table, v.Rows, args.Constraint)
	if err != nil {
		return err
	}
	if len(v.Runs) > 1 {
		if err := checkCoveringRuns(ctx, manifest.Runs, v.Runs, counts, args.RunBuffer); err != nil {
			return err
		}
		return probe.fromCounts(ctx, binding.Schema, args.KeyBytes, counts)
	}
	if len(counts) == 0 {
		if len(manifest.Runs) != 0 || v.Run != nil {
			return fail()
		}

		return probe.finish(ctx, binding.Schema, args.KeyBytes, nil)
	}
	if len(manifest.Runs) != 1 || manifest.Runs[0].Entries != uint64(len(counts)) ||
		string(manifest.Runs[0].MinimumKey) != counts[0].key || string(manifest.Runs[0].MaximumKey) != counts[len(counts)-1].key {
		return fail()
	}
	n, err := writeCountRun(ctx, args.RunBuffer, counts)
	if err != nil {
		return err
	}
	if !bytes.Equal(args.RunBuffer[:n], v.Run) {
		return fail()
	}
	return probe.finish(ctx, binding.Schema, args.KeyBytes, args.RunBuffer[:n:n])
}

// checkCoveringRuns verifies that each declared run covers a contiguous slice of the full-scan counts and that
// their union leaves no gaps, before reconstructing any file. With overlapping ranges every stored absolute count
// must match the current scan regardless of precedence. Identical spans share one reconstruction, not one
// comparison: every stored file must match. No stored SSTable is opened; no tombstone is accepted.
func checkCoveringRuns(ctx context.Context, runs []*storage.IndexRun, files [][]byte, counts []keyCount, scratch []byte) error {
	fail := func() error {
		return errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("index runs do not cover the selected row counts"))
	}
	if len(runs) != len(files) {
		return fail()
	}
	type span struct{ start, end, file int }
	spans := make([]span, len(runs))
	for i, r := range runs {
		if err := ctx.Err(); err != nil {
			return err
		}
		start, ok := slices.BinarySearchFunc(counts, r.MinimumKey, func(e keyCount, key []byte) int {
			return bytes.Compare([]byte(e.key), key)
		})
		if !ok || r.Entries == 0 || r.Entries > uint64(len(counts)-start) {
			return fail()
		}
		end := start + int(r.Entries)
		if counts[end-1].key != string(r.MaximumKey) {
			return fail()
		}
		spans[i] = span{start, end, i}
	}
	slices.SortFunc(spans, func(a, b span) int {
		if a.start != b.start {
			return a.start - b.start
		}
		return a.end - b.end
	})
	covered := 0
	for _, s := range spans {
		if s.start > covered {
			return fail()
		}
		covered = max(covered, s.end)
	}
	if covered != len(counts) {
		return fail()
	}
	var previous span
	var n int
	for _, s := range spans {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.start != previous.start || s.end != previous.end {
			var err error
			n, err = writeCountRun(ctx, scratch, counts[s.start:s.end])
			if err != nil {
				return err
			}
			previous = s
		}
		if !bytes.Equal(scratch[:n], files[s.file]) {
			return fail()
		}
	}
	return ctx.Err()
}
