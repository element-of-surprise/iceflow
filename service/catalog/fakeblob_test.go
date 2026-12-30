package catalog_test

// This file is a deterministic in-memory Azure Blob Store for catalog runtime tests. It has two layers, as a real
// deployment does:
//
//   - fakeBlob is the atomic backend shared by every client: strong reads and listings, immutable creates,
//     ETag-conditioned replacement and deletion, strong ETags, exact data, digest and size, and finite server leases
//     evaluated on a manual clock. Every request is applied atomically at the moment the backend applies it, never when
//     it was sent, so a delayed request is judged against the ETag and lease state of its application time.
//   - fakeStore is one client process, implementing blob.Store with the adapter's contract: its own retired lease IDs
//     and conservative local lease authority, its send-time lease gate, its body verification and its error
//     classification. Separate fakeStore values share one backend but no local lease knowledge, as separate
//     processes do.
//
// Between them sits the transport, which a test controls with armed faults: a request may stall before it is sent,
// fail without being sent, be held in flight while the test decides when the backend applies it, and have its answer
// arrive normally, without a Date, lost, rejected or never applied. A canceled call abandons its held request, which
// the backend may still apply later. The journal records every call, physical send, application and late answer.
// Send and Respond return only once the released call returned, including by abandoning its request, or parked its
// next request, so a test may move the clock right after them; they do not await the caller's work after a call returns.
//
// A Get body returns at most fakeReadChunk bytes per read and, like the adapter over net/http, io.EOF together with its
// last bytes, so a reader that drops the bytes of a read returning io.EOF loses data; setEOFShape selects the split
// shape. A body fault at a byte offset stalls the read until the test resumes it intact, truncated or reset, or until
// its context ends or the body is closed, so a test can move the clock after the headers arrived.
//
// The backend gives clients no capability Azure lacks. In particular it accepts a proposed lease ID again once the
// earlier lease with that ID expired, renews an expired lease that was not modified or leased again since, and keeps
// a lease alive at the server longer than the client's conservative deadline when a request was applied late. Only
// a client's own registry refuses to send an ID twice, and a restarted client has a new registry, so a runtime that
// reuses a persisted lease ID after a restart is not masked: the journal shows the second physical acquisition.
//
// Not modeled: per-client clock offsets or clock-rate drift (every client reads the one true clock; only the server
// Date is skewed), Azure's possible LeaseAlreadyPresent for a while after a lease expired (the fake grants exactly at
// expiry, the hostile case for fencing), lease breaks and block uploads.

import (
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/sizes"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	fakeLeaseMin = 15 * time.Second
	fakeLeaseMax = 60 * time.Second
	// fakeMaxObject is the adapter's block-list ceiling of 50,000 chunks of 4 MiB.
	fakeMaxObject int64 = 4 * sizes.MiB * 50_000
	// fakeReadChunk is the most bytes one body read returns, so a reader that assumes one Read fills its buffer fails.
	fakeReadChunk = 1021
	// fakeScratch is how much of a Put body is read at once. The stored bytes grow only with bytes actually read, so a
	// huge declared Size allocates nothing by itself.
	fakeScratch = 32 * sizes.KiB
	// fakeGuard bounds, in real time, how long a test waits for a request to reach a point it controls.
	fakeGuard = 10 * time.Second
)

// fakeEpoch is the manual clock's start. Its fraction of a second shows that server Dates are truncated.
var fakeEpoch = time.Date(2026, time.October, 25, 12, 0, 0, 250_000_000, time.UTC)

var (
	errFakeReset     = errors.New("fake transport: connection reset after the request was written")
	errFakeBodyReset = errors.New("fake transport: connection reset while reading the body")
	errFakeStopped   = errors.New("fake blob: test ended with the request parked")
)

// fakeClock is the one true clock of a test: clients read it as local time and the backend applies requests and
// expires leases by it. It moves only when the test advances it.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

// Now returns the current manual time.
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by d. Time never runs backwards.
func (c *fakeClock) Advance(d time.Duration) {
	if d < 0 {
		panic("fakeClock.Advance: negative duration")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// fakeOp is a physical Blob request kind.
type fakeOp uint8

const (
	fakeGet fakeOp = iota + 1
	fakePut
	fakeDelete
	fakeList
	fakeAcquire
	fakeRenew
	fakeRelease
)

func (o fakeOp) String() string {
	names := [...]string{"invalid", "get", "put", "delete", "list", "acquire", "renew", "release"}
	if int(o) >= len(names) {
		return names[0]
	}
	return names[o]
}

// fakeRequest is one store call's request as the transport would send it.
type fakeRequest struct {
	// Call numbers the store method call; every page of one List shares it.
	Call int
	// Seq numbers the physical request; zero when the call failed before a request was formed.
	Seq int
	// Client names the fakeStore that made the call.
	Client string
	Op     fakeOp
	// Name is the full blob name, the List prefix, or the caller's location when it could not be resolved.
	Name string
	// Lease is the proposed ID of an acquisition, the ID of a renewal or release, or the lease a Put is conditioned on.
	Lease blob.LeaseID
	// Duration is an acquisition's requested lease duration. A renewal keeps the acquired duration, as in Azure.
	Duration    time.Duration
	IfMatch     blob.ETag
	IfNoneMatch bool
	Size        int64
	Digest      model.Digest
	// Marker is the List continuation after which the page starts.
	Marker string

	body []byte
}

// fakeEventKind is what a journal entry records.
type fakeEventKind uint8

const (
	// fakeSent is a request leaving its client: the physical dispatch.
	fakeSent fakeEventKind = iota + 1
	// fakeApplied is the backend applying a request atomically, with its answer.
	fakeApplied
	// fakeReturned is a store method returning to its caller, once per call.
	fakeReturned
	// fakeDiscarded is an answer that arrived after its call was abandoned.
	fakeDiscarded
	// fakeExternal is a change the test made directly to the backend.
	fakeExternal
)

func (k fakeEventKind) String() string {
	names := [...]string{"invalid", "sent", "applied", "returned", "discarded", "external"}
	if int(k) >= len(names) {
		return names[0]
	}
	return names[k]
}

// fakeEvent is one journal entry. Seq orders all entries; At is the manual time it happened.
type fakeEvent struct {
	Seq     int
	Kind    fakeEventKind
	Request fakeRequest
	At      time.Time
	// Status, Code and ETag are the backend's answer for fakeApplied and fakeDiscarded entries.
	Status int
	Code   string
	ETag   blob.ETag
	// Server is the second-granular Date of the backend's answer.
	Server time.Time
	// Timing and Err are what a fakeReturned call returned.
	Timing blob.Time
	Err    error
	Note   string
}

func (e fakeEvent) String() string {
	r := e.Request
	s := fmt.Sprintf("#%d %s %s/%d %s %s %q", e.Seq, e.At.Format("15:04:05.000"), r.Client, r.Seq, e.Kind, r.Op, r.Name)
	if r.Lease != blob.LeaseID(uuid.Nil()) {
		s += fmt.Sprintf(" lease=%s/%s", uuid.UUID(r.Lease), r.Duration)
	}
	if r.IfMatch != "" {
		s += " if-match=" + string(r.IfMatch)
	}
	if r.IfNoneMatch {
		s += " if-none-match=*"
	}
	if e.Status != 0 {
		s += fmt.Sprintf(" -> %d %s %s", e.Status, e.Code, e.ETag)
	}
	if e.Kind == fakeReturned {
		s += fmt.Sprintf(" dispatched=%t err=%v", e.Timing.Dispatched, e.Err)
	}
	if e.Note != "" {
		s += " (" + e.Note + ")"
	}
	return s
}

// fakeObject is one stored blob version and its server lease. Its data slice is never modified in place.
type fakeObject struct {
	data     []byte
	digest   model.Digest
	noDigest bool
	etag     blob.ETag
	modified time.Time
	// lease is the remembered lease ID: the active lease, or an expired one Azure keeps until the blob is modified or
	// leased again. leaseUntil is the true-clock instant the server lease ends.
	lease      blob.LeaseID
	leaseFor   time.Duration
	leaseUntil time.Time
}

func (o *fakeObject) leased(now time.Time) bool {
	return o.lease != blob.LeaseID(uuid.Nil()) && now.Before(o.leaseUntil)
}

// fakeObjectState is a copy of a stored blob for assertions.
type fakeObjectState struct {
	Data       []byte
	Digest     model.Digest
	ETag       blob.ETag
	Modified   time.Time
	Lease      blob.LeaseID
	LeaseUntil time.Time
	// Leased reports a server lease that is active now.
	Leased bool
}

// fakeListed is one item of a List page.
type fakeListed struct {
	name     string
	etag     blob.ETag
	size     int64
	digest   model.Digest
	noDigest bool
	modified time.Time
}

// fakeAnswer is the backend's answer to one applied request.
type fakeAnswer struct {
	// at is the true time the backend applied the request.
	at     time.Time
	status int
	code   string
	etag   blob.ETag
	server time.Time
	object fakeObject
	items  []fakeListed
	next   string
}

// fakeBodyState reports how far a Get body was read, for asserting complete verified reads and closure.
type fakeBodyState struct {
	Client   string
	Name     string
	ETag     blob.ETag
	Size     int64
	Read     int64
	Verified bool
	EOF      bool
	Closed   bool
	Err      error
}

// fakeBlob is the atomic backend shared by every fakeStore of a test.
type fakeBlob struct {
	t         *testing.T
	clock     *fakeClock
	container string
	base      string
	stop      chan struct{}

	mu             sync.Mutex
	changed        chan struct{}
	skew           time.Duration
	pageSize       int
	eofShape       fakeEOFShape
	missingIfMatch int
	// parked counts, per Call, the requests that parked at a stall or in flight under Hold.
	parked     map[int]int
	clients    map[string]bool
	blobs      map[string]*fakeObject
	versions   uint64
	calls      int
	requests   int
	journalled []fakeEvent
	faults     []*fakeArmed
	bodies     []*fakeBodyState
}

// newFakeBlob returns an empty backend for the container and prefix, with its manual clock at fakeEpoch and two
// items per List page. At cleanup it releases parked requests and, unless the test already failed, reports any
// armed fault that matched no request and any Get body that was never closed.
func newFakeBlob(t *testing.T, container, prefix string) *fakeBlob {
	t.Helper()
	if container == "" || strings.HasSuffix(prefix, "/") {
		t.Fatalf("newFakeBlob: container %q and prefix %q are not a valid scope", container, prefix)
	}
	s := &fakeBlob{
		t:         t,
		clock:     &fakeClock{now: fakeEpoch},
		container: container,
		stop:      make(chan struct{}),
		changed:   make(chan struct{}),
		pageSize:  2,
		// Azure documents 412 for an If-Match that the current blob does not satisfy; setMissingIfMatch selects 404.
		missingIfMatch: http.StatusPreconditionFailed,
		parked:         map[int]int{},
		clients:        map[string]bool{},
		blobs:          map[string]*fakeObject{},
	}
	if prefix != "" {
		s.base = prefix + "/"
	}
	t.Cleanup(func() {
		close(s.stop)
		if t.Failed() {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, h := range s.faults {
			switch {
			case h.req == nil:
				t.Errorf("fake blob: an armed fault matched no request")
			case h.fault.Body != fakeBodyIntact && !h.bodyReached:
				t.Errorf("fake blob: an armed body fault at byte %d of %s was never reached", h.fault.BodyAt, h.req.Name)
			}
		}
		for _, b := range s.bodies {
			if !b.Closed {
				t.Errorf("fake blob: %s's body of %s (ETag %s) was never closed after reading %d of %d bytes",
					b.Client, b.Name, b.ETag, b.Read, b.Size)
			}
		}
	})
	return s
}

// setSkew sets how far the server's Date runs ahead of the true clock; negative runs behind.
func (s *fakeBlob) setSkew(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.skew = d
}

// setPageSize sets the most items one List page returns.
func (s *fakeBlob) setPageSize(n int) {
	if n < 1 {
		s.t.Fatalf("fakeBlob.setPageSize(%d): want at least 1", n)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pageSize = n
}

// fakeEOFShape is how a Get body reports its end.
type fakeEOFShape uint8

const (
	// fakeEOFWithData returns io.EOF with the last bytes, as the adapter over net/http does, so a reader that drops
	// the bytes of a read ending in io.EOF loses data.
	fakeEOFWithData fakeEOFShape = iota
	// fakeEOFAfterData returns the last bytes with a nil error and io.EOF on the next read, also legal for io.Reader.
	fakeEOFAfterData
)

// setEOFShape sets how bodies opened later report their end.
func (s *fakeBlob) setEOFShape(shape fakeEOFShape) {
	if shape > fakeEOFAfterData {
		s.t.Fatalf("fakeBlob.setEOFShape(%d): unknown shape", shape)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.eofShape = shape
}

// setMissingIfMatch sets the status of a Put whose If-Match names a blob that does not exist: 412 ConditionNotMet,
// the default, or 404 BlobNotFound. Azure's documentation does not settle which it returns, so a caller must infer
// neither absence nor a negative outcome from either.
func (s *fakeBlob) setMissingIfMatch(status int) {
	if status != http.StatusPreconditionFailed && status != http.StatusNotFound {
		s.t.Fatalf("fakeBlob.setMissingIfMatch(%d): want 412 or 404", status)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.missingIfMatch = status
}

// client returns a new client process with its own lease registry of at most acquisitions IDs.
func (s *fakeBlob) client(name string, acquisitions int) *fakeStore {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if name == "" || s.clients[name] || acquisitions < 1 {
		s.t.Fatalf("fakeBlob.client(%q, %d): want a new name and at least one acquisition", name, acquisitions)
	}
	s.clients[name] = true
	return &fakeStore{svc: s, name: name, limit: acquisitions, leases: map[blob.LeaseID]*fakeLease{}}
}

// name returns the full blob name of rel, a name relative to the prefix.
func (s *fakeBlob) name(rel string) string {
	s.t.Helper()
	name := s.base + rel
	if err := s.check(name); err != nil {
		s.t.Fatalf("fakeBlob.name(%q): %v", rel, err)
	}
	return name
}

// location returns the canonical az:// location of rel.
func (s *fakeBlob) location(rel string) string {
	s.t.Helper()
	return s.locate(s.name(rel))
}

// on matches op requests for rel, a blob name or List prefix relative to the prefix.
func (s *fakeBlob) on(op fakeOp, rel string) func(fakeRequest) bool {
	name := s.base + rel
	return func(r fakeRequest) bool {
		return r.Op == op && r.Name == name
	}
}

// seed writes data at rel outside any client, keeping an active lease, and returns the new ETag.
func (s *fakeBlob) seed(rel string, data []byte) blob.ETag {
	s.t.Helper()
	name := s.name(rel)
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	o := &fakeObject{data: slices.Clone(data), digest: sha256.Sum256(data), etag: s.etagLocked(), modified: s.serverLocked(now)}
	if cur := s.blobs[name]; cur != nil && cur.leased(now) {
		o.lease, o.leaseFor, o.leaseUntil = cur.lease, cur.leaseFor, cur.leaseUntil
	}
	s.blobs[name] = o
	s.externalLocked(name, now, "seed "+string(o.etag))
	return o.etag
}

// remove deletes rel outside any client, ignoring its lease.
func (s *fakeBlob) remove(rel string) {
	s.t.Helper()
	name := s.name(rel)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.blobs[name] == nil {
		s.t.Fatalf("fakeBlob.remove(%q): no such blob", rel)
	}
	delete(s.blobs, name)
	s.externalLocked(name, s.clock.Now(), "remove")
}

// corrupt replaces rel's stored bytes, keeping its recorded digest, ETag and lease, as damage at rest would.
func (s *fakeBlob) corrupt(rel string, data []byte) {
	s.t.Helper()
	name := s.name(rel)
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.blobs[name]
	if cur == nil {
		s.t.Fatalf("fakeBlob.corrupt(%q): no such blob", rel)
	}
	o := *cur
	o.data = slices.Clone(data)
	s.blobs[name] = &o
	s.externalLocked(name, s.clock.Now(), "corrupt bytes")
}

// dropDigest removes rel's recorded SHA-256 metadata, which the adapter can never have written.
func (s *fakeBlob) dropDigest(rel string) {
	s.t.Helper()
	name := s.name(rel)
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.blobs[name]
	if cur == nil {
		s.t.Fatalf("fakeBlob.dropDigest(%q): no such blob", rel)
	}
	o := *cur
	o.noDigest = true
	s.blobs[name] = &o
	s.externalLocked(name, s.clock.Now(), "drop digest metadata")
}

// object returns a copy of the blob at rel.
func (s *fakeBlob) object(rel string) (fakeObjectState, bool) {
	s.t.Helper()
	name := s.name(rel)
	s.mu.Lock()
	defer s.mu.Unlock()
	o := s.blobs[name]
	if o == nil {
		return fakeObjectState{}, false
	}
	return fakeObjectState{
		Data: slices.Clone(o.data), Digest: o.digest, ETag: o.etag, Modified: o.modified,
		Lease: o.lease, LeaseUntil: o.leaseUntil, Leased: o.leased(s.clock.Now()),
	}, true
}

// events returns a copy of the journal.
func (s *fakeBlob) events() []fakeEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.journalled)
}

// journal returns the entries of kind whose request matches; a nil match selects every request.
func (s *fakeBlob) journal(kind fakeEventKind, match func(fakeRequest) bool) []fakeEvent {
	var out []fakeEvent
	for _, e := range s.events() {
		if e.Kind == kind && (match == nil || match(e.Request)) {
			out = append(out, e)
		}
	}
	return out
}

// bodyStates returns a copy of every Get body's progress.
func (s *fakeBlob) bodyStates() []fakeBodyState {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]fakeBodyState, 0, len(s.bodies))
	for _, b := range s.bodies {
		out = append(out, *b)
	}
	return out
}

func (s *fakeBlob) etagLocked() blob.ETag {
	s.versions++
	return blob.ETag(fmt.Sprintf(`"0x8DE%012X"`, s.versions))
}

// serverLocked returns the server's second-granular Date at true time now.
func (s *fakeBlob) serverLocked(now time.Time) time.Time {
	return now.Add(s.skew).UTC().Truncate(time.Second)
}

func (s *fakeBlob) recordLocked(e fakeEvent) fakeEvent {
	e.Seq = len(s.journalled) + 1
	e.Request.body = nil
	s.journalled = append(s.journalled, e)
	return e
}

func (s *fakeBlob) externalLocked(name string, now time.Time, note string) {
	s.recordLocked(fakeEvent{Kind: fakeExternal, Request: fakeRequest{Name: name}, At: now, Note: note})
}

func (s *fakeBlob) notifyLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// await waits until ready, which runs under s.mu, reports true. It fails when ctx ends or the test ends.
func (s *fakeBlob) await(ctx context.Context, ready func() bool) error {
	for {
		s.mu.Lock()
		ok, ch := ready(), s.changed
		s.mu.Unlock()
		if ok {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.stop:
			return errFakeStopped
		}
	}
}

// begin numbers a new store call.
func (s *fakeBlob) begin(client string, op fakeOp, location string) fakeRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return fakeRequest{Call: s.calls, Client: client, Op: op, Name: location}
}

// applyLocked applies req atomically at the current true time and records the answer.
func (s *fakeBlob) applyLocked(req fakeRequest) fakeAnswer {
	now := s.clock.Now()
	ans := fakeAnswer{at: now, server: s.serverLocked(now)}
	cur := s.blobs[req.Name]
	nilID := blob.LeaseID(uuid.Nil())
	switch req.Op {
	case fakeGet:
		if cur == nil {
			ans.status, ans.code = http.StatusNotFound, "BlobNotFound"
			break
		}
		ans.status, ans.etag, ans.object = http.StatusOK, cur.etag, *cur
	case fakePut:
		// ETag conditions are judged before lease conditions, as service/blob's HTTP fake does; Azure's precedence
		// when both fail is not documented.
		switch leased := cur != nil && cur.leased(now); {
		case req.IfMatch != "" && cur == nil && s.missingIfMatch == http.StatusNotFound:
			ans.status, ans.code = http.StatusNotFound, "BlobNotFound"
		case req.IfMatch != "" && (cur == nil || cur.etag != req.IfMatch):
			ans.status, ans.code = http.StatusPreconditionFailed, "ConditionNotMet"
		case req.IfNoneMatch && cur != nil:
			ans.status, ans.code = http.StatusConflict, "BlobAlreadyExists"
		case leased && req.Lease == nilID:
			ans.status, ans.code = http.StatusPreconditionFailed, "LeaseIdMissing"
		case leased && req.Lease != cur.lease:
			ans.status, ans.code = http.StatusPreconditionFailed, "LeaseIdMismatchWithBlobOperation"
		case !leased && req.Lease != nilID:
			ans.status, ans.code = http.StatusPreconditionFailed, "LeaseNotPresentWithBlobOperation"
		default:
			o := &fakeObject{data: req.body, digest: req.Digest, etag: s.etagLocked(), modified: ans.server}
			// An active lease survives a write; a modification makes Azure forget an expired one.
			if leased {
				o.lease, o.leaseFor, o.leaseUntil = cur.lease, cur.leaseFor, cur.leaseUntil
			}
			s.blobs[req.Name] = o
			ans.status, ans.etag = http.StatusCreated, o.etag
		}
	case fakeDelete:
		switch {
		case cur == nil:
			ans.status, ans.code = http.StatusNotFound, "BlobNotFound"
		case cur.etag != req.IfMatch:
			ans.status, ans.code = http.StatusPreconditionFailed, "ConditionNotMet"
		case cur.leased(now):
			ans.status, ans.code = http.StatusPreconditionFailed, "LeaseIdMissing"
		default:
			delete(s.blobs, req.Name)
			ans.status = http.StatusAccepted
		}
	case fakeList:
		var names []string
		for name := range s.blobs {
			if strings.HasPrefix(name, req.Name) && name > req.Marker {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		if len(names) > s.pageSize {
			names = names[:s.pageSize]
			ans.next = names[len(names)-1]
		}
		for _, name := range names {
			o := s.blobs[name]
			ans.items = append(ans.items, fakeListed{name: name, etag: o.etag, size: int64(len(o.data)), digest: o.digest,
				noDigest: o.noDigest, modified: o.modified})
		}
		ans.status = http.StatusOK
	case fakeAcquire:
		switch {
		case cur == nil:
			ans.status, ans.code = http.StatusNotFound, "BlobNotFound"
		case cur.leased(now) && cur.lease != req.Lease:
			ans.status, ans.code = http.StatusConflict, "LeaseAlreadyPresent"
		default:
			// Azure grants any proposed ID, including one whose earlier lease expired, and regrants an active lease
			// to its own ID with the new duration. A lease operation never changes the ETag.
			cur.lease, cur.leaseFor, cur.leaseUntil = req.Lease, req.Duration, now.Add(req.Duration)
			ans.status = http.StatusCreated
		}
	case fakeRenew, fakeRelease:
		switch {
		case cur == nil:
			ans.status, ans.code = http.StatusNotFound, "BlobNotFound"
		case cur.lease == nilID:
			ans.status, ans.code = http.StatusConflict, "LeaseNotPresentWithLeaseOperation"
		case cur.lease != req.Lease:
			ans.status, ans.code = http.StatusConflict, "LeaseIdMismatchWithLeaseOperation"
		case req.Op == fakeRenew:
			// Like Azure, this renews an expired lease whose ID is still remembered: the blob was neither modified
			// nor leased again since it expired.
			cur.leaseUntil = now.Add(cur.leaseFor)
			ans.status = http.StatusOK
		default:
			cur.lease, cur.leaseFor, cur.leaseUntil = nilID, 0, time.Time{}
			ans.status = http.StatusOK
		}
	}
	s.recordLocked(fakeEvent{Kind: fakeApplied, Request: req, At: now, Status: ans.status, Code: ans.code, ETag: ans.etag,
		Server: ans.server})
	return ans
}

// resolve mirrors the adapter: a name relative to the prefix, or a canonical az:// location within the scope.
func (s *fakeBlob) resolve(location string) (name, canonical string, err error) {
	if rest, ok := strings.CutPrefix(location, "az://"); ok {
		if name, err = s.parse(location, rest); err != nil {
			return "", "", err
		}
	} else {
		name = s.base + location
	}
	if err := s.check(name); err != nil {
		return "", "", err
	}
	return name, s.locate(name), nil
}

func (s *fakeBlob) check(name string) error {
	if !strings.HasPrefix(name, s.base) || len(name) == len(s.base) || name[len(s.base)] == '/' {
		return errors.New("location is outside the configured container and prefix")
	}
	if err := blobname.Name(name); err != nil {
		return fmt.Errorf("blob name %w", err)
	}
	return nil
}

func (s *fakeBlob) resolvePrefix(prefix string) (string, error) {
	name := s.base + prefix
	if rest, ok := strings.CutPrefix(prefix, "az://"); ok {
		var err error
		if name, err = s.parse(prefix, rest); err != nil {
			return "", err
		}
	}
	switch {
	case !strings.HasPrefix(name, s.base):
		return "", errors.New("prefix is outside the configured container and prefix")
	case strings.HasPrefix(name[len(s.base):], "/") || !utf8.ValidString(name) || utf8.RuneCountInString(name) > blobname.MaxRunes:
		return "", errors.New("prefix is not a valid blob-name prefix")
	case strings.ContainsRune(name, '\\') || strings.ContainsFunc(name, unicode.IsControl):
		return "", errors.New("prefix contains a backslash or control character")
	}
	return name, nil
}

func (s *fakeBlob) parse(location, rest string) (string, error) {
	container, escaped, ok := strings.Cut(rest, "/")
	if !ok || container != s.container {
		return "", errors.New("location is outside the configured container")
	}
	name, err := url.PathUnescape(escaped)
	if err != nil {
		return "", errors.New("location has an invalid percent escape")
	}
	if s.locate(name) != location {
		return "", errors.New("location is not a canonical az:// location")
	}
	return name, nil
}

func (s *fakeBlob) locate(name string) string {
	return "az://" + s.container + "/" + blobname.Escape(name)
}

// fakeUnsent is a failure that keeps a request from leaving its client.
type fakeUnsent uint8

const (
	// fakeSends lets the request leave.
	fakeSends fakeUnsent = iota
	// fakeNoConnection fails before any byte is written: TemporaryUnavailable.
	fakeNoConnection
	// fakeNoToken fails to obtain a token: permanent Unauthenticated.
	fakeNoToken
)

// fakeReply is how a sent request's answer reaches its client.
type fakeReply uint8

const (
	// fakeAnswered delivers the backend's answer with its Date.
	fakeAnswered fakeReply = iota
	// fakeNoDate delivers the backend's answer without a valid Date.
	fakeNoDate
	// fakeLost resets the connection after the request was written: the client gets no answer. Without Hold the
	// backend applied the request; with Hold it may apply it before or after.
	fakeLost
	// fakeRejected applies the request but delivers 412 ConditionNotMet, an adversary stronger than one at-most-once
	// exchange can be, standing for a lost success followed by a rejection. Put and Delete only.
	fakeRejected
	// fakeDropped loses the request after it was written: the backend never applies it.
	fakeDropped
)

// fakeBodyFault is what happens to a Get body when a read reaches the fault's byte offset, after the headers arrived.
type fakeBodyFault uint8

const (
	// fakeBodyIntact reads on.
	fakeBodyIntact fakeBodyFault = iota
	// fakeBodyStall parks the read until Resume, the body's Close or the end of the read's context.
	fakeBodyStall
	// fakeBodyShort ends the body before its length: nonpermanent ObjectUnavailable, as the adapter classifies it.
	fakeBodyShort
	// fakeBodyReset resets the connection: TemporaryUnavailable.
	fakeBodyReset
)

// fakeFault schedules what happens to the first request Match selects. Each fault matches one request.
type fakeFault struct {
	// Match runs under the backend's lock and must not call the fake.
	Match func(fakeRequest) bool
	// Unsent fails the request before it leaves, after any Stall.
	Unsent fakeUnsent
	// Stall parks the request before it is sent, as a slow token or scheduler would, until Send. The client's lease
	// gate and context are checked when it leaves.
	Stall bool
	// Hold parks the sent request in flight until the test calls Respond; Apply decides when, if ever, the backend
	// applies it. A call whose context ends meanwhile returns, abandoning the request, which Apply may still apply.
	Hold bool
	// Reply shapes the answer of a request that is not held.
	Reply fakeReply
	// Body faults the matched Get's body when a read reaches byte BodyAt, which must be before the body's end; a fault
	// at or past the end fails the test and is not attached. Reads before it end at BodyAt, so the fault is reached
	// exactly there. The Get must be answered.
	Body   fakeBodyFault
	BodyAt int64
}

// fakeArmed controls one armed fault. Its methods must be called from the test goroutine. Send and Respond return only
// once the released call returned, including by abandoning its request, or parked a later request at a stall or under
// Hold; a test may then move the clock without racing the fake client. They do not wait for the caller's work after a
// call returns.
type fakeArmed struct {
	svc   *fakeBlob
	fault fakeFault

	// Guarded by svc.mu.
	req        *fakeRequest
	sent       bool
	sentAt     time.Time
	dispatched bool
	applied    bool
	answer     *fakeAnswer
	replied    bool
	reply      fakeReply
	receivedAt time.Time
	abandoned  bool
	returned   bool
	err        error

	// Body fault progress, guarded by svc.mu.
	body        *fakeBodyState
	bodyReached bool
	bodyParked  bool
	bodyResumed bool
	bodyNext    fakeBodyFault
	bodyLeft    bool
}

// arm schedules fault for the first later request it matches.
func (s *fakeBlob) arm(fault fakeFault) *fakeArmed {
	s.t.Helper()
	switch {
	case fault.Match == nil:
		s.t.Fatalf("fakeBlob.arm: Match is required")
	case fault.Unsent != fakeSends && (fault.Hold || fault.Reply != fakeAnswered):
		s.t.Fatalf("fakeBlob.arm: an unsent request has no flight or reply")
	case fault.Hold && fault.Reply != fakeAnswered:
		s.t.Fatalf("fakeBlob.arm: a held request's reply is given to Respond")
	case fault.Body > fakeBodyReset || fault.BodyAt < 0 || fault.Body == fakeBodyIntact && fault.BodyAt != 0:
		s.t.Fatalf("fakeBlob.arm: body fault %d at byte %d is not valid", fault.Body, fault.BodyAt)
	case fault.Body != fakeBodyIntact && (fault.Unsent != fakeSends || fault.Reply != fakeAnswered):
		s.t.Fatalf("fakeBlob.arm: a body fault needs an answered Get")
	}
	h := &fakeArmed{svc: s, fault: fault}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = append(s.faults, h)
	return h
}

func (s *fakeBlob) matchLocked(req fakeRequest) *fakeArmed {
	for _, h := range s.faults {
		if h.req == nil && h.fault.Match(req) {
			h.req = &req
			if h.fault.Stall {
				s.parked[req.Call]++
			}
			if h.fault.Body != fakeBodyIntact && req.Op != fakeGet {
				s.t.Errorf("fake blob: a body fault matched a %s request", req.Op)
			}
			s.notifyLocked()
			return h
		}
	}
	return nil
}

func (h *fakeArmed) wait(what string, ready func() bool) fakeRequest {
	t := h.svc.t
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), fakeGuard)
	defer cancel()
	if err := h.svc.await(ctx, ready); err != nil {
		t.Fatalf("fake blob: waiting for a request to be %s: %v", what, err)
	}
	h.svc.mu.Lock()
	defer h.svc.mu.Unlock()
	return *h.req
}

// Stalled waits until the matched request is parked before its send, and returns it.
func (h *fakeArmed) Stalled() fakeRequest {
	h.svc.t.Helper()
	if !h.fault.Stall {
		h.svc.t.Fatalf("fakeArmed.Stalled: the fault does not stall")
	}
	return h.wait("stalled", func() bool { return h.req != nil })
}

// Send lets a stalled request leave now; its gate and context are checked at this time. It returns once the call
// returned, the request is in flight under Hold, or the call parked its next request.
func (h *fakeArmed) Send() {
	t := h.svc.t
	t.Helper()
	s := h.svc
	s.mu.Lock()
	if !h.fault.Stall || h.req == nil || h.sent {
		s.mu.Unlock()
		t.Fatalf("fakeArmed.Send: no stalled request to send")
	}
	h.sent, h.sentAt = true, s.clock.Now()
	call := h.req.Call
	parks := s.parked[call]
	s.notifyLocked()
	s.mu.Unlock()
	h.wait("sent", func() bool { return h.returned || s.parked[call] > parks })
}

// InFlight waits until a held request was sent, and returns it.
func (h *fakeArmed) InFlight() fakeRequest {
	h.svc.t.Helper()
	if !h.fault.Hold {
		h.svc.t.Fatalf("fakeArmed.InFlight: the fault does not hold")
	}
	return h.wait("in flight", func() bool { return h.dispatched })
}

// Apply has the backend apply the held request now and returns the applied journal entry. It may run after the call
// was abandoned or its connection reset, but at most once and never after the request was dropped.
func (h *fakeArmed) Apply() fakeEvent {
	t := h.svc.t
	t.Helper()
	s := h.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case !h.fault.Hold || !h.dispatched:
		t.Fatalf("fakeArmed.Apply: no held request in flight")
	case h.applied:
		t.Fatalf("fakeArmed.Apply: the request was already applied")
	case h.replied && h.reply == fakeDropped:
		t.Fatalf("fakeArmed.Apply: the request was dropped")
	}
	ans := s.applyLocked(*h.req)
	h.applied, h.answer = true, &ans
	s.notifyLocked()
	return s.journalled[len(s.journalled)-1]
}

// Respond delivers reply to the held request's client now. fakeAnswered, fakeNoDate and fakeRejected need Apply first;
// fakeDropped forbids it. An answer to an abandoned call is journaled as discarded. Respond returns once the call
// returned, which an abandoned call always does, or parked its next request.
func (h *fakeArmed) Respond(reply fakeReply) {
	t := h.svc.t
	t.Helper()
	s := h.svc
	s.mu.Lock()
	problem := ""
	switch {
	case !h.fault.Hold || !h.dispatched || h.replied:
		problem = "no held request awaiting an answer"
	case (reply == fakeAnswered || reply == fakeNoDate || reply == fakeRejected) && !h.applied:
		problem = "an answer needs Apply first"
	case reply == fakeDropped && h.applied:
		problem = "an applied request cannot be dropped"
	case reply == fakeRejected && h.req.Op != fakePut && h.req.Op != fakeDelete:
		problem = "only a Put or Delete can be rejected after applying"
	}
	if problem != "" {
		s.mu.Unlock()
		t.Fatalf("fakeArmed.Respond: %s", problem)
	}
	h.replied, h.reply, h.receivedAt = true, reply, s.clock.Now()
	if h.abandoned {
		e := fakeEvent{Kind: fakeDiscarded, Request: *h.req, At: h.receivedAt, Note: "answer " + fakeReplyName(reply)}
		if h.answer != nil {
			e.Status, e.Code, e.ETag, e.Server = h.answer.status, h.answer.code, h.answer.etag, h.answer.server
		}
		s.recordLocked(e)
	}
	call := h.req.Call
	parks := s.parked[call]
	s.notifyLocked()
	s.mu.Unlock()
	h.wait("answered", func() bool { return h.returned || s.parked[call] > parks })
}

// Returned waits until the matched request's store call returned, and returns its error.
func (h *fakeArmed) Returned() error {
	h.svc.t.Helper()
	h.wait("returned", func() bool { return h.returned })
	h.svc.mu.Lock()
	defer h.svc.mu.Unlock()
	return h.err
}

// Abandoned reports whether the held request's call returned before an answer.
func (h *fakeArmed) Abandoned() bool {
	h.svc.mu.Lock()
	defer h.svc.mu.Unlock()
	return h.abandoned
}

// BodyParked waits until a read of the matched Get's body is parked at its stall, and returns the body's state.
func (h *fakeArmed) BodyParked() fakeBodyState {
	h.svc.t.Helper()
	if h.fault.Body != fakeBodyStall {
		h.svc.t.Fatalf("fakeArmed.BodyParked: the fault does not stall a body")
	}
	h.wait("parked in its body", func() bool { return h.bodyParked })
	h.svc.mu.Lock()
	defer h.svc.mu.Unlock()
	return *h.body
}

// Resume lets the parked body read go on: fakeBodyIntact reads on, fakeBodyShort ends the body there and fakeBodyReset
// resets its connection. It returns once the parked read returned.
func (h *fakeArmed) Resume(next fakeBodyFault) {
	t := h.svc.t
	t.Helper()
	s := h.svc
	s.mu.Lock()
	problem := ""
	switch {
	case !h.bodyParked || h.bodyResumed || h.bodyLeft:
		problem = "no parked body read"
	case next == fakeBodyStall || next > fakeBodyReset:
		problem = fmt.Sprintf("body fault %d is not intact, short or reset", next)
	}
	if problem != "" {
		s.mu.Unlock()
		t.Fatalf("fakeArmed.Resume: %s", problem)
	}
	h.bodyResumed, h.bodyNext = true, next
	s.notifyLocked()
	s.mu.Unlock()
	h.wait("read on", func() bool { return h.bodyLeft })
}

func fakeReplyName(r fakeReply) string {
	names := [...]string{"answered", "no date", "lost", "rejected", "dropped"}
	if int(r) >= len(names) {
		return "invalid"
	}
	return names[r]
}

// fakeLeaseState mirrors the adapter's local lease states.
type fakeLeaseState uint8

const (
	fakeLeasePending fakeLeaseState = iota
	fakeLeaseHeld
	fakeLeaseExpired
	fakeLeaseUncertain
	fakeLeaseRejected
	fakeLeaseLost
	fakeLeaseReleased
)

// fakeLease is a client's local evidence for one lease ID, as in the adapter's registry. It is never removed.
type fakeLease struct {
	name     string
	duration time.Duration
	state    fakeLeaseState
	deadline time.Time
	busy     fakeOp
}

// fakeStore is one client process. It implements blob.Store as service/blob's Azure adapter does.
type fakeStore struct {
	svc   *fakeBlob
	name  string
	limit int

	mu     sync.Mutex
	leases map[blob.LeaseID]*fakeLease
}

var _ blob.Store = (*fakeStore)(nil)

// leaseState returns this client's local state and conservative deadline for id.
func (c *fakeStore) leaseState(id blob.LeaseID) (fakeLeaseState, time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.leases[id]
	if rec == nil {
		return 0, time.Time{}, false
	}
	return rec.state, rec.deadline, true
}

// fakeKind is how an uncertain outcome is classified, as in the adapter.
type fakeKind uint8

const (
	fakeKindRead fakeKind = iota
	fakeKindWrite
	fakeKindAcquire
	fakeKindLease
)

// fakeResult is what the transport delivered for one request.
type fakeResult struct {
	timing    blob.Time
	ans       *fakeAnswer
	unsent    error
	cause     error
	requestID string
	// h is the fault that matched the request, if any.
	h *fakeArmed
}

// failed reports a request that did not get a successful answer.
func (r fakeResult) failed() bool {
	return r.ans == nil || r.ans.status >= 300
}

func (r fakeResult) status() int {
	if r.ans == nil {
		return 0
	}
	return r.ans.status
}

// exchange runs one request through the transport and, unless it is lost before, the backend. gate, when set, must
// permit the request at its send time.
func (c *fakeStore) exchange(ctx context.Context, req *fakeRequest, gate func(time.Time) error) fakeResult {
	s := c.svc
	s.mu.Lock()
	s.requests++
	req.Seq = s.requests
	h := s.matchLocked(*req)
	s.mu.Unlock()
	res := fakeResult{requestID: fmt.Sprintf("fake-%d", req.Seq), h: h}

	sentAt := time.Time{}
	if h != nil && h.fault.Stall {
		if err := s.await(ctx, func() bool { return h.sent }); err != nil {
			res.unsent = fakeUnsentError(ctx, err)
			return res
		}
		s.mu.Lock()
		sentAt = h.sentAt
		s.mu.Unlock()
	}
	if err := ctx.Err(); err != nil {
		res.unsent = fakeUnsentError(ctx, err)
		return res
	}
	if h != nil {
		switch h.fault.Unsent {
		case fakeNoConnection:
			err := errors.New("fake transport: no connection was obtained")
			res.unsent = fakeClassify(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, err)
			return res
		case fakeNoToken:
			err := errors.Join(errors.New("fake transport: cannot obtain an Azure Storage token"), errors.ErrPermanent)
			res.unsent = errors.E(ctx, errors.CatAuthentication, errors.TypeUnauthenticated, err)
			return res
		}
	}
	if sentAt.IsZero() {
		sentAt = s.clock.Now()
	}
	if gate != nil {
		if err := gate(sentAt); err != nil {
			res.unsent = err
			return res
		}
	}

	res.timing = blob.Time{Sent: sentAt, Dispatched: true}
	reply := fakeAnswered
	s.mu.Lock()
	s.recordLocked(fakeEvent{Kind: fakeSent, Request: *req, At: sentAt})
	held := h != nil && h.fault.Hold
	if h != nil {
		h.dispatched = true
		if held {
			s.parked[req.Call]++
		}
		s.notifyLocked()
		if h.fault.Reply == fakeRejected && req.Op != fakePut && req.Op != fakeDelete {
			s.t.Errorf("fake blob: only a Put or Delete can be rejected after applying, not %s", req.Op)
		}
	}
	if !held {
		if h != nil {
			reply = h.fault.Reply
		}
		// The in-memory transport has no latency: the answer arrives when the backend applies the request.
		res.timing.Received = s.clock.Now()
		if reply != fakeDropped {
			ans := s.applyLocked(*req)
			res.ans, res.timing.Received = &ans, ans.at
		}
	}
	s.mu.Unlock()

	if held {
		err := s.await(ctx, func() bool { return h.replied })
		s.mu.Lock()
		if err != nil && !h.replied {
			h.abandoned = true
			res.timing.Received = s.clock.Now()
			s.notifyLocked()
			s.mu.Unlock()
			res.cause = err
			return res
		}
		reply, res.ans, res.timing.Received = h.reply, h.answer, h.receivedAt
		s.mu.Unlock()
	}

	switch reply {
	case fakeAnswered:
		res.timing.Server = res.ans.server
	case fakeNoDate:
	case fakeRejected:
		res.timing.Server = res.ans.server
		res.ans = &fakeAnswer{status: http.StatusPreconditionFailed, code: "ConditionNotMet", server: res.ans.server}
	default:
		res.ans, res.cause = nil, errFakeReset
	}
	return res
}

// done journals a returning call, completes any fault handle matched by it and returns err.
func (c *fakeStore) done(req fakeRequest, timing blob.Time, err error) error {
	s := c.svc
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordLocked(fakeEvent{Kind: fakeReturned, Request: req, At: s.clock.Now(), Timing: timing, Err: err})
	for _, h := range s.faults {
		if h.req != nil && h.req.Call == req.Call {
			h.returned, h.err = true, err
		}
	}
	s.notifyLocked()
	return err
}

// Get opens the blob at location for a verified streaming read.
func (c *fakeStore) Get(ctx context.Context, location string) (blob.Object, error) {
	req := c.svc.begin(c.name, fakeGet, location)
	name, canonical, err := c.svc.resolve(location)
	if err != nil {
		return blob.Object{}, c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, err))
	}
	req.Name = name
	res := c.exchange(ctx, &req, nil)
	if res.failed() {
		err, _ := fakeOutcome(ctx, fakeKindRead, res)
		return blob.Object{}, c.done(req, res.timing, err)
	}
	if res.timing.Server.IsZero() {
		return blob.Object{}, c.done(req, res.timing, fakeProtocol(ctx, "to Get Blob has an unrequested body encoding or no valid Date"))
	}
	o := res.ans.object
	if o.noDigest {
		err := fmt.Errorf("blob %q: blob has no iceflow_sha256 metadata", canonical)
		return blob.Object{}, c.done(req, res.timing, fakeCorrupt(ctx, err))
	}
	state := &fakeBodyState{Client: c.name, Name: name, ETag: o.etag, Size: int64(len(o.data))}
	body := &fakeBody{ctx: ctx, svc: c.svc, state: state, data: o.data, hash: sha256.New(), want: o.digest}
	c.svc.mu.Lock()
	c.svc.bodies = append(c.svc.bodies, state)
	body.shape = c.svc.eofShape
	if h := res.h; h != nil && h.fault.Body != fakeBodyIntact {
		// A fault at or past the end fails the test and is not attached, so the body reads exactly its stored bytes.
		if h.fault.BodyAt >= state.Size {
			c.svc.t.Errorf("fake blob: a body fault at byte %d is not before the end of %s's %d bytes", h.fault.BodyAt, name, state.Size)
		} else {
			h.body, body.fault = state, h
		}
	}
	c.svc.mu.Unlock()
	ref := model.ObjectRef{Location: canonical, Digest: o.digest, Size: int64(len(o.data))}
	return blob.Object{Body: body, ETag: o.etag, Ref: ref, Timing: res.timing}, c.done(req, res.timing, nil)
}

// Put writes args.Body under exactly one ETag condition and, unless args.LeaseID is nil, that lease.
func (c *fakeStore) Put(ctx context.Context, args blob.PutArgs) (blob.WriteResult, error) {
	req := c.svc.begin(c.name, fakePut, args.Location)
	req.Lease, req.IfMatch, req.IfNoneMatch, req.Size, req.Digest = args.LeaseID, args.IfMatch, args.IfNoneMatch, args.Size, args.SHA256
	if err := fakeValidPut(args); err != nil {
		return blob.WriteResult{}, c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, err))
	}
	name, _, err := c.svc.resolve(args.Location)
	if err != nil {
		return blob.WriteResult{}, c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, err))
	}
	req.Name = name
	leased := args.LeaseID != blob.LeaseID(uuid.Nil())
	if leased {
		if err := c.check(ctx, args.LeaseID, name); err != nil {
			return blob.WriteResult{}, c.done(req, blob.Time{}, err)
		}
	}
	data, err := fakeReadBody(ctx, args)
	if err != nil {
		return blob.WriteResult{}, c.done(req, blob.Time{}, err)
	}
	req.body = data
	if err := fakeAlive(ctx); err != nil {
		return blob.WriteResult{}, c.done(req, blob.Time{}, err)
	}
	var gate func(time.Time) error
	if leased {
		if err := c.check(ctx, args.LeaseID, name); err != nil {
			return blob.WriteResult{}, c.done(req, blob.Time{}, err)
		}
		gate = c.gate(ctx, args.LeaseID, name)
	}
	res := c.exchange(ctx, &req, gate)
	if res.failed() {
		err, _ := fakeOutcome(ctx, fakeKindWrite, res)
		return blob.WriteResult{Timing: res.timing}, c.done(req, res.timing, err)
	}
	if res.ans.status != http.StatusCreated || res.timing.Server.IsZero() {
		err := errors.New("Azure Blob accepted the write without status 201, a valid ETag and a valid Date")
		err = errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, err)
		return blob.WriteResult{Timing: res.timing}, c.done(req, res.timing, err)
	}
	return blob.WriteResult{ETag: res.ans.etag, Timing: res.timing}, c.done(req, res.timing, nil)
}

// Delete deletes the blob at location only if its current version has ETag ifMatch.
func (c *fakeStore) Delete(ctx context.Context, location string, ifMatch blob.ETag) error {
	req := c.svc.begin(c.name, fakeDelete, location)
	req.IfMatch = ifMatch
	if !fakeValidETag(ifMatch) {
		return c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, errors.New("ifMatch is not a strong entity tag")))
	}
	name, _, err := c.svc.resolve(location)
	if err != nil {
		return c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, err))
	}
	req.Name = name
	res := c.exchange(ctx, &req, nil)
	if res.failed() {
		err, _ := fakeOutcome(ctx, fakeKindWrite, res)
		return c.done(req, res.timing, err)
	}
	if res.ans.status != http.StatusAccepted {
		err := fmt.Errorf("Azure Blob accepted Delete Blob with status %d instead of 202", res.ans.status)
		return c.done(req, res.timing, errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, err))
	}
	return c.done(req, res.timing, nil)
}

// List visits every blob under prefix in name order, one page per request, and returns visit's first error unchanged.
func (c *fakeStore) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	req := c.svc.begin(c.name, fakeList, prefix)
	if visit == nil {
		return c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, errors.New("visit is required")))
	}
	listPrefix, err := c.svc.resolvePrefix(prefix)
	if err != nil {
		return c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, err))
	}
	req.Name = listPrefix
	var timing blob.Time
	for {
		if err := fakeAlive(ctx); err != nil {
			return c.done(req, timing, err)
		}
		res := c.exchange(ctx, &req, nil)
		timing = res.timing
		if res.failed() {
			err, _ := fakeOutcome(ctx, fakeKindRead, res)
			return c.done(req, timing, err)
		}
		for _, item := range res.ans.items {
			location := c.svc.locate(item.name)
			if err := c.svc.check(item.name); err != nil {
				err = errors.Join(errors.New("listed blob name cannot be addressed by this adapter"), err)
				return c.done(req, timing, fakeCorrupt(ctx, err))
			}
			if item.noDigest {
				return c.done(req, timing, fakeCorrupt(ctx, fmt.Errorf("blob %q: blob has no iceflow_sha256 metadata", location)))
			}
			if err := fakeAlive(ctx); err != nil {
				return c.done(req, timing, err)
			}
			info := blob.ObjectInfo{
				Ref:  model.ObjectRef{Location: location, Digest: item.digest, Size: item.size},
				ETag: item.etag, ModifiedAt: item.modified,
			}
			if err := visit(info); err != nil {
				return c.done(req, timing, err)
			}
		}
		if res.ans.next == "" {
			return c.done(req, timing, fakeAlive(ctx))
		}
		req.Marker = res.ans.next
	}
}

// AcquireLease acquires a finite lease with an ID this client sends at most once.
func (c *fakeStore) AcquireLease(ctx context.Context, args blob.LeaseArgs) (blob.Time, error) {
	req := c.svc.begin(c.name, fakeAcquire, args.Location)
	req.Lease, req.Duration = args.ID, args.Duration
	if err := fakeValidLease(args); err != nil {
		return blob.Time{}, c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, err))
	}
	name, _, err := c.svc.resolve(args.Location)
	if err != nil {
		return blob.Time{}, c.done(req, blob.Time{}, errors.ErrInvalidArgument(ctx, err))
	}
	req.Name = name
	if err := c.reserve(ctx, args.ID, name, args.Duration); err != nil {
		return blob.Time{}, c.done(req, blob.Time{}, err)
	}
	res := c.exchange(ctx, &req, nil)
	timing := res.timing
	if res.failed() {
		err, unapplied := fakeOutcome(ctx, fakeKindAcquire, res)
		if unapplied {
			c.settle(args.ID, fakeLeaseRejected, time.Time{})
		} else {
			c.settle(args.ID, fakeLeaseUncertain, time.Time{})
		}
		return timing, c.done(req, timing, err)
	}
	deadline := timing.Sent.Add(args.Duration)
	var problem string
	switch {
	case res.ans.status != http.StatusCreated:
		problem = fmt.Sprintf("Azure Blob answered Acquire Lease with status %d or another lease ID", res.ans.status)
	case timing.Server.IsZero():
		problem = "Azure Blob answered Acquire Lease without a valid Date"
	case ctx.Err() != nil:
		problem = "Acquire Lease was answered after its context ended"
	case !timing.Received.Before(deadline) || !c.svc.clock.Now().Before(deadline):
		problem = "Acquire Lease was answered after the lease's conservative expiry"
	}
	if problem != "" {
		c.settle(args.ID, fakeLeaseUncertain, time.Time{})
		cause := errors.New(problem)
		if ctx.Err() != nil {
			cause = errors.Join(cause, ctx.Err())
		}
		return timing, c.done(req, timing, errors.E(ctx, errors.CatConflict, errors.TypeAmbiguousAcquisition, cause))
	}
	c.settle(args.ID, fakeLeaseHeld, deadline)
	return timing, c.done(req, timing, nil)
}

// RenewLease renews a lease this client acquired and still holds within its conservative expiry.
func (c *fakeStore) RenewLease(ctx context.Context, location string, id blob.LeaseID) (blob.Time, error) {
	req := c.svc.begin(c.name, fakeRenew, location)
	req.Lease = id
	name, err := c.leaseTarget(ctx, location, id)
	if err != nil {
		return blob.Time{}, c.done(req, blob.Time{}, err)
	}
	req.Name = name
	if err := c.beginLease(ctx, id, name, fakeRenew); err != nil {
		return blob.Time{}, c.done(req, blob.Time{}, err)
	}
	res := c.exchange(ctx, &req, c.gate(ctx, id, name))
	timing := res.timing
	if res.failed() {
		err, unapplied := fakeOutcome(ctx, fakeKindLease, res)
		if unapplied && fakeLostLease(res.status()) {
			c.end(id, fakeLeaseLost)
		} else {
			c.idle(id)
		}
		return timing, c.done(req, timing, err)
	}
	switch {
	case res.ans.status != http.StatusOK:
		c.idle(id)
		return timing, c.done(req, timing, fakeProtocol(ctx, fmt.Sprintf("to Renew Lease has status %d or another lease ID", res.ans.status)))
	case timing.Server.IsZero():
		c.idle(id)
		return timing, c.done(req, timing, fakeProtocol(ctx, "to Renew Lease has no valid Date"))
	case !c.renewed(id, timing.Sent, timing.Received):
		err := errors.New("Renew Lease was answered after the lease's conservative expiry")
		return timing, c.done(req, timing, errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err))
	}
	return timing, c.done(req, timing, nil)
}

// ReleaseLease releases a lease this client acquired, including an ambiguous or locally expired one.
func (c *fakeStore) ReleaseLease(ctx context.Context, location string, id blob.LeaseID) error {
	req := c.svc.begin(c.name, fakeRelease, location)
	req.Lease = id
	name, err := c.leaseTarget(ctx, location, id)
	if err != nil {
		return c.done(req, blob.Time{}, err)
	}
	req.Name = name
	if err := c.beginLease(ctx, id, name, fakeRelease); err != nil {
		return c.done(req, blob.Time{}, err)
	}
	res := c.exchange(ctx, &req, nil)
	if res.failed() {
		err, unapplied := fakeOutcome(ctx, fakeKindLease, res)
		switch {
		case unapplied && fakeLostLease(res.status()):
			c.end(id, fakeLeaseLost)
		case unapplied:
			c.idle(id)
		default:
			c.end(id, fakeLeaseUncertain)
		}
		return c.done(req, res.timing, err)
	}
	if res.ans.status != http.StatusOK {
		c.end(id, fakeLeaseUncertain)
		return c.done(req, res.timing, fakeProtocol(ctx, fmt.Sprintf("to Release Lease has status %d", res.ans.status)))
	}
	c.end(id, fakeLeaseReleased)
	return c.done(req, res.timing, nil)
}

func (c *fakeStore) leaseTarget(ctx context.Context, location string, id blob.LeaseID) (string, error) {
	if id == blob.LeaseID(uuid.Nil()) {
		return "", errors.ErrInvalidArgument(ctx, errors.New("lease ID must not be the nil UUID"))
	}
	name, _, err := c.svc.resolve(location)
	if err != nil {
		return "", errors.ErrInvalidArgument(ctx, err)
	}
	return name, nil
}

// reserve retires id before its acquisition is sent.
func (c *fakeStore) reserve(ctx context.Context, id blob.LeaseID, name string, duration time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.leases[id] != nil:
		return errors.ErrInvalidArgument(ctx, errors.New("lease ID was already given to this client"))
	case len(c.leases) >= c.limit:
		err := errors.Join(errors.New("client has used all of its LeaseAcquisitions"), errors.ErrPermanent)
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, err)
	}
	c.leases[id] = &fakeLease{name: name, duration: duration, state: fakeLeasePending}
	return nil
}

func (c *fakeStore) settle(id blob.LeaseID, state fakeLeaseState, deadline time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leases[id].state, c.leases[id].deadline = state, deadline
}

func (c *fakeStore) lookup(ctx context.Context, id blob.LeaseID, name string) (*fakeLease, error) {
	rec := c.leases[id]
	switch {
	case rec == nil:
		return nil, errors.ErrInvalidArgument(ctx, errors.New("lease ID was never acquired by this client"))
	case rec.name != name:
		return nil, errors.ErrInvalidArgument(ctx, errors.New("lease ID was acquired for another location"))
	}
	return rec, nil
}

func (rec *fakeLease) expire(now time.Time) {
	if rec.state == fakeLeaseHeld && !now.Before(rec.deadline) {
		rec.state = fakeLeaseExpired
	}
}

// usable permits a request relying on id at name at time now. The caller holds c.mu.
func (c *fakeStore) usable(ctx context.Context, id blob.LeaseID, name string, now time.Time) error {
	rec, err := c.lookup(ctx, id, name)
	if err != nil {
		return err
	}
	rec.expire(now)
	if rec.state != fakeLeaseHeld || rec.busy == fakeRelease {
		return fakeRefused(ctx, "lease is not held within its conservative expiry")
	}
	return nil
}

func (c *fakeStore) check(ctx context.Context, id blob.LeaseID, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.usable(ctx, id, name, c.svc.clock.Now())
}

func (c *fakeStore) gate(ctx context.Context, id blob.LeaseID, name string) func(time.Time) error {
	return func(now time.Time) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.usable(ctx, id, name, now)
	}
}

func (c *fakeStore) beginLease(ctx context.Context, id blob.LeaseID, name string, op fakeOp) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec, err := c.lookup(ctx, id, name)
	if err != nil {
		return err
	}
	rec.expire(c.svc.clock.Now())
	switch {
	case rec.busy != 0:
		return fakeRefused(ctx, "lease already has a renewal or release in flight")
	case op == fakeRenew && rec.state != fakeLeaseHeld:
		return fakeRefused(ctx, "lease is not held within its conservative expiry")
	case op == fakeRelease && rec.state != fakeLeaseHeld && rec.state != fakeLeaseUncertain && rec.state != fakeLeaseExpired:
		return fakeRefused(ctx, "lease is not held, expired or uncertain")
	}
	rec.busy = op
	return nil
}

func (c *fakeStore) idle(id blob.LeaseID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leases[id].busy = 0
}

func (c *fakeStore) end(id blob.LeaseID, state fakeLeaseState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.leases[id]
	rec.state, rec.deadline, rec.busy = state, time.Time{}, 0
}

// renewed applies a confirmed renewal only if it was answered, and is accepted now, before the deadline it replaces.
func (c *fakeStore) renewed(id blob.LeaseID, sentAt, receivedAt time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec := c.leases[id]
	rec.busy = 0
	rec.expire(c.svc.clock.Now())
	rec.expire(receivedAt)
	if rec.state != fakeLeaseHeld {
		return false
	}
	rec.deadline = sentAt.Add(rec.duration)
	return true
}

func fakeLostLease(status int) bool {
	return status == http.StatusNotFound || status == http.StatusConflict || status == http.StatusPreconditionFailed
}

// fakeBody streams a stored version and verifies its SHA-256 on the read that delivers its last byte, as the
// adapter's verifier does; Close never verifies. It returns at most fakeReadChunk bytes per read and, by default,
// io.EOF with the last bytes. A body fault parks or fails the read that reaches its offset.
type fakeBody struct {
	ctx      context.Context
	svc      *fakeBlob
	state    *fakeBodyState
	data     []byte
	hash     hash.Hash
	want     model.Digest
	shape    fakeEOFShape
	fault    *fakeArmed
	off      int
	tripped  bool
	parked   bool
	verified bool
	err      error
}

func (b *fakeBody) Read(p []byte) (int, error) {
	n, err := b.read(p)
	b.svc.mu.Lock()
	defer b.svc.mu.Unlock()
	b.state.Read += int64(n)
	b.state.Verified = b.verified
	b.state.EOF = err == io.EOF
	if err != nil && err != io.EOF {
		b.state.Err = err
	}
	if b.parked {
		b.parked = false
		b.fault.bodyLeft = true
		b.svc.notifyLocked()
	}
	return n, err
}

func (b *fakeBody) read(p []byte) (int, error) {
	b.svc.mu.Lock()
	closed := b.state.Closed
	b.svc.mu.Unlock()
	switch {
	case b.err != nil:
		return 0, b.err
	case closed:
		b.err = fakeClassify(b.ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("read on a closed body"))
		return 0, b.err
	}
	if b.err = fakeAlive(b.ctx); b.err != nil {
		return 0, b.err
	}
	end := len(b.data)
	if h := b.fault; h != nil && !b.tripped {
		switch at := int(h.fault.BodyAt); {
		case b.off < at:
			end = at
		case b.off == at && len(p) > 0:
			b.tripped = true
			if b.err = b.trip(); b.err != nil {
				return 0, b.err
			}
		}
	}
	n := min(len(p), fakeReadChunk, end-b.off)
	copy(p, b.data[b.off:b.off+n])
	b.hash.Write(p[:n])
	b.off += n
	if b.off == len(b.data) && !b.verified {
		if model.Digest(b.hash.Sum(nil)) != b.want {
			err := errors.Join(errors.New("blob body does not match its recorded SHA-256"), errors.ErrPermanent)
			b.err = fakeClassify(b.ctx, errors.CatStorage, errors.TypeObjectUnavailable, err)
			return 0, b.err
		}
		b.verified = true
	}
	if ce, ok := fakeContextError(b.ctx, nil); ok {
		b.err = ce
		return 0, b.err
	}
	if b.off == len(b.data) && len(p) > 0 && (n == 0 || b.shape == fakeEOFWithData) {
		b.err = io.EOF
	}
	return n, b.err
}

// trip applies the body fault at its offset. A stall parks the read until Resume, Close, the end of the read's
// context or the end of the test.
func (b *fakeBody) trip() error {
	h, s := b.fault, b.svc
	s.mu.Lock()
	h.bodyReached = true
	next := h.fault.Body
	if next == fakeBodyStall {
		h.bodyParked, b.parked = true, true
		s.notifyLocked()
	}
	s.mu.Unlock()
	if next == fakeBodyStall {
		err := s.await(b.ctx, func() bool { return h.bodyResumed || b.state.Closed })
		s.mu.Lock()
		resumed := h.bodyResumed
		next = h.bodyNext
		s.mu.Unlock()
		switch {
		case err != nil:
			if ce, ok := fakeContextError(b.ctx, err); ok {
				return ce
			}
			return fakeClassify(b.ctx, errors.CatInternal, errors.TypeInternal, err)
		case !resumed:
			return fakeClassify(b.ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("body closed during a read"))
		}
	}
	var err error
	switch next {
	case fakeBodyShort:
		err = errors.Join(errors.New("blob body ended before its length"), io.ErrUnexpectedEOF)
		err = fakeClassify(b.ctx, errors.CatStorage, errors.TypeObjectUnavailable, err)
	case fakeBodyReset:
		err = fakeClassify(b.ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errFakeBodyReset)
	}
	if ce, ok := fakeContextError(b.ctx, err); ok {
		return ce
	}
	return err
}

// Close closes the body without reading or verifying the rest. A read parked at a body stall then fails.
func (b *fakeBody) Close() error {
	b.svc.mu.Lock()
	defer b.svc.mu.Unlock()
	b.state.Closed = true
	b.svc.notifyLocked()
	return nil
}

// fakeReadBody reads a Put body as the adapter's source does: exactly Size bytes, then to EOF, never closing it, and
// checks the digest before anything is sent.
func fakeReadBody(ctx context.Context, args blob.PutArgs) ([]byte, error) {
	var data []byte
	scratch := make([]byte, min(int64(fakeScratch), max(args.Size, 1)))
	eof := false
	for int64(len(data)) < args.Size {
		p := scratch[:min(int64(len(scratch)), args.Size-int64(len(data)))]
		m, ended, err := fakeNext(ctx, args.Body, p)
		if err != nil {
			return nil, err
		}
		data = append(data, p[:m]...)
		if ended && int64(len(data)) < args.Size {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("Body is shorter than Size"))
		}
		eof = ended
	}
	for !eof {
		m, ended, err := fakeNext(ctx, args.Body, scratch[:1])
		switch {
		case err != nil:
			return nil, err
		case m > 0:
			return nil, errors.ErrInvalidArgument(ctx, errors.New("Body is longer than Size"))
		}
		eof = ended
	}
	if model.Digest(sha256.Sum256(data)) != args.SHA256 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("Body does not match SHA256"))
	}
	if data == nil {
		data = []byte{}
	}
	return data, nil
}

func fakeNext(ctx context.Context, r blob.Reader, p []byte) (int, bool, error) {
	if err := fakeAlive(ctx); err != nil {
		return 0, false, err
	}
	m, err := r.ReadContext(ctx, p)
	switch {
	case m < 0 || m > len(p):
		err = errors.Join(fmt.Errorf("Put Body read returned count %d", m), err, ctx.Err())
		return 0, false, fakeClassify(ctx, errors.CatInternal, errors.TypeInternal, err)
	case ctx.Err() != nil:
		if err == io.EOF {
			err = nil
		}
		ce, _ := fakeContextError(ctx, err)
		return 0, false, ce
	case err == io.EOF:
		return m, true, nil
	case err != nil:
		if ce, ok := fakeContextError(ctx, err); ok {
			return 0, false, ce
		}
		return 0, false, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("reading Put Body: %w", err))
	}
	return m, false, nil
}

func fakeValidPut(a blob.PutArgs) error {
	switch {
	case a.Location == "":
		return errors.New("Location is required")
	case a.Body == nil:
		return errors.New("Body is required")
	case a.Size < 0:
		return errors.New("Size must not be negative")
	case a.Size > fakeMaxObject:
		return errors.New("Size exceeds the adapter's block-list ceiling")
	case a.SHA256 == model.Digest{}:
		return errors.New("SHA256 is required")
	case a.IfMatch != "" && a.IfNoneMatch:
		return errors.New("IfMatch and IfNoneMatch are mutually exclusive")
	case a.IfMatch == "" && !a.IfNoneMatch:
		return errors.New("one of IfMatch or IfNoneMatch is required")
	case a.IfMatch != "" && !fakeValidETag(a.IfMatch):
		return errors.New("IfMatch is not a strong entity tag")
	}
	return nil
}

func fakeValidLease(a blob.LeaseArgs) error {
	switch {
	case a.Location == "":
		return errors.New("Location is required")
	case a.ID == blob.LeaseID(uuid.Nil()):
		return errors.New("ID must not be the nil UUID")
	case a.Duration < fakeLeaseMin || a.Duration > fakeLeaseMax || a.Duration%time.Second != 0:
		return errors.New("Duration must be a whole number of seconds from 15 to 60")
	}
	return nil
}

func fakeValidETag(e blob.ETag) bool {
	s := string(e)
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return false
	}
	for _, c := range []byte(s[1 : len(s)-1]) {
		if c <= ' ' || c == '"' || c >= 0x7f {
			return false
		}
	}
	return true
}

// fakeOutcome classifies a failed request as the adapter's outcome does; unapplied reports a request that certainly
// had no effect.
func fakeOutcome(ctx context.Context, k fakeKind, res fakeResult) (error, bool) {
	if res.unsent != nil {
		return res.unsent, true
	}
	cause := res.cause
	status, code := res.status(), ""
	if res.ans != nil {
		code = res.ans.code
	}
	if status != 0 {
		response := &blob.ResponseError{StatusCode: status, Code: code, RequestID: res.requestID}
		if cause == nil {
			cause = response
		} else {
			cause = errors.Join(response, cause)
		}
	}
	if status >= 400 && status < 500 && status != http.StatusRequestTimeout {
		return fakeRejection(ctx, status, code, cause), true
	}
	switch k {
	case fakeKindWrite:
		return fakeClassify(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, cause), false
	case fakeKindAcquire:
		return fakeClassify(ctx, errors.CatConflict, errors.TypeAmbiguousAcquisition, cause), false
	}
	if ce, ok := fakeContextError(ctx, cause); ok {
		return ce, false
	}
	if status >= 200 && status < 300 {
		return fakeClassify(ctx, errors.CatInternal, errors.TypeInternal, cause), false
	}
	return fakeClassify(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause), false
}

func fakeRejection(ctx context.Context, status int, code string, cause error) error {
	switch {
	case status == http.StatusNotFound:
		return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, cause)
	case status == http.StatusConflict || status == http.StatusPreconditionFailed:
		return errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, cause)
	case status == http.StatusUnauthorized || status == http.StatusForbidden && code == "AuthenticationFailed":
		return errors.E(ctx, errors.CatAuthentication, errors.TypeUnauthenticated, errors.Join(cause, errors.ErrPermanent))
	case status == http.StatusForbidden:
		return errors.ErrUnauthorized(ctx, cause)
	case status == http.StatusTooManyRequests:
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause)
	}
	return errors.ErrInvalidArgument(ctx, cause)
}

// fakeUnsentError classifies a request that ended before it left: by its context, or by the test ending.
func fakeUnsentError(ctx context.Context, err error) error {
	if ce, ok := fakeContextError(ctx, err); ok {
		return ce
	}
	return fakeClassify(ctx, errors.CatInternal, errors.TypeInternal, err)
}

func fakeContextError(ctx context.Context, err error) (error, bool) {
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		if ctx.Err() == nil {
			return nil, false
		}
		err = errors.Join(err, ctx.Err())
	}
	if errors.Is(err, context.Canceled) {
		return fakeClassify(ctx, errors.CatRequest, errors.TypeCanceled, err), true
	}
	return fakeClassify(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err), true
}

func fakeAlive(ctx context.Context) error {
	if ctx.Err() == nil {
		return nil
	}
	ce, _ := fakeContextError(ctx, nil)
	return ce
}

func fakeClassify(ctx context.Context, c errors.Category, t errors.Type, cause error) error {
	if _, ok := cause.(errors.Error); ok {
		cause = errors.Join(cause)
	}
	return errors.E(ctx, c, t, cause)
}

func fakeRefused(ctx context.Context, msg string) error {
	return errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, errors.New(msg))
}

func fakeProtocol(ctx context.Context, what string) error {
	return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("Azure Blob response "+what))
}

func fakeCorrupt(ctx context.Context, err error) error {
	return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata, errors.Join(err, errors.ErrPermanent))
}
