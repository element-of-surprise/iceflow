//go:build iceflow_azure_probe

package blob

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// liveFenceBody reads a probe-owned payload.
type liveFenceBody struct{ *bytes.Reader }

// ReadContext checks cancellation before copying the remaining bytes.
func (b liveFenceBody) ReadContext(ctx context.Context, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return b.Read(p)
}

// liveFenceClients restricts both clients' names to a fresh prefix, not the operator's underlying permissions.
func liveFenceClients(t *testing.T, ctx context.Context, experiment string) (*Azure, *Azure) {
	t.Helper()
	account, container := os.Getenv("ICEFLOW_PROBE_ACCOUNT"), os.Getenv("ICEFLOW_PROBE_CONTAINER")
	if !regexp.MustCompile(`^[a-z0-9]{3,24}$`).MatchString(account) || !strings.HasPrefix(container, "iceflow-probe-") {
		t.Fatal("supply the approved public Azure account and disposable iceflow-probe-* container")
	}
	if os.Getenv("ICEFLOW_APPROVED_PROBE_SCOPE") != account+"/"+container {
		t.Fatal("ICEFLOW_APPROVED_PROBE_SCOPE must explicitly approve ACCOUNT/CONTAINER")
	}
	cred, err := azidentity.NewAzureCLICredential(nil)
	if err != nil {
		t.Fatal(err)
	}
	prefix := experiment + "/" + uuid.New().String()
	t.Logf("both clients use the signed-in CLI operator: https://%s.blob.core.windows.net/%s/%s/", account, container, prefix)
	client := func() *Azure {
		t.Helper()
		s, err := New(ctx, NewArgs{AccountURL: "https://" + account + ".blob.core.windows.net", Container: container, Prefix: prefix,
			CredentialMode: CredentialDefaultChain, UploadTimeout: 2 * time.Minute, LeaseAcquisitions: 1}, WithCredentials(credential{cred}))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	return client(), client()
}

// liveArgs prepares a conditional create with the digest of the supplied payload.
func liveArgs(name string, value []byte) PutArgs {
	return PutArgs{Location: name, Body: liveFenceBody{bytes.NewReader(value)}, Size: int64(len(value)), SHA256: sha256.Sum256(value), IfNoneMatch: true}
}

// livePut requires an acknowledged write; the caller must not replay an uncertain write.
func livePut(t *testing.T, ctx context.Context, s *Azure, a PutArgs) ETag {
	t.Helper()
	r, err := s.Put(ctx, a)
	if err != nil || !r.ETag.Valid() || !r.Timing.Dispatched || r.Timing.Server.IsZero() {
		t.Fatalf("unconfirmed %s write (do not replay): %+v %v", a.Location, r, err)
	}
	return r.ETag
}

// liveCheck reads the small committed marker through the adapter and verifies its bytes and version.
func liveCheck(t *testing.T, ctx context.Context, s *Azure, name, value string, tag ETag) {
	t.Helper()
	o, err := s.Get(ctx, name)
	if err != nil {
		t.Fatal(err)
	}

	// Read one byte past the small expected marker; the adapter verifies its digest and exact EOF.
	b, readErr := io.ReadAll(io.LimitReader(o.Body, int64(len(value))+1))
	closeErr := o.Body.Close()
	if readErr != nil || closeErr != nil || o.Ref.Size != int64(len(value)) || o.Ref.Digest != sha256.Sum256([]byte(value)) || string(b) != value || o.ETag != tag {
		t.Fatalf("%s readback did not confirm the expected version: read %v, close %v", name, readErr, closeErr)
	}
}

// TestAzureDisposableStagedFence contests a spent ETag under one fresh name. The same operator acknowledges the
// winner before staging either block: no lease, overlapping request or lost reply is exercised. The block list
// observes logical bytes, not retention time, physical allocation, billing or cleanup.
func TestAzureDisposableStagedFence(t *testing.T) {
	const stageBytes = 4 * sizes.MiB
	if chunkBytes != stageBytes {
		t.Fatal("adapter chunk no longer matches approved live payload")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	owner, peer := liveFenceClients(t, ctx, "staged-check")
	first := livePut(t, ctx, owner, liveArgs("target", []byte("original")))
	next := liveArgs("target", []byte("winner"))
	next.IfNoneMatch, next.IfMatch = false, first
	second := livePut(t, ctx, peer, next)
	stale := liveArgs("target", bytes.Repeat([]byte{0x75}, stageBytes+1))
	stale.IfNoneMatch, stale.IfMatch = false, first
	refused, err := owner.Put(ctx, stale)
	if !ConditionNotMet(err) || refused.ETag != "" || !refused.Timing.Dispatched || refused.Timing.Server.IsZero() {
		t.Fatalf("expected a direct spent-version refusal: %+v %v", refused, err)
	}
	blocks := liveBlocks(t, ctx, peer, second)
	if len(blocks) != 2 || blocks[0] == nil || blocks[1] == nil {
		t.Fatal("expected both uncommitted blocks after the refused upload")
	}
	liveCheck(t, ctx, peer, "target", "winner", second)
	t.Logf("visible winner %s; stale commit refused; uncommitted blocks of %d and 1 bytes", second, chunkBytes)
}

// TestAzureDisposableStagedCreate checks a create-only staged upload after another client's small create succeeded.
// It uses one fresh exact name and neither lists the container nor deletes blocks. The clients share one operator.
func TestAzureDisposableStagedCreate(t *testing.T) {
	const stageBytes = 4 * sizes.MiB
	if chunkBytes != stageBytes {
		t.Fatal("adapter chunk no longer matches approved live payload")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	owner, peer := liveFenceClients(t, ctx, "staged-create")
	tag := livePut(t, ctx, peer, liveArgs("target", []byte("winner")))
	if len(liveBlocks(t, ctx, peer, tag)) != 0 {
		t.Fatal("new winner already has uncommitted blocks")
	}
	liveReject(t, ctx, owner, liveArgs("target", bytes.Repeat([]byte{0x75}, stageBytes+1)), 409, "BlobAlreadyExists")
	blocks := liveBlocks(t, ctx, peer, tag)
	if len(blocks) != 2 || blocks[0] == nil || blocks[1] == nil {
		t.Fatal("expected both uncommitted blocks after refused create")
	}
	liveCheck(t, ctx, peer, "target", "winner", tag)
	t.Logf("winner %s; staged duplicate create: 409 BlobAlreadyExists; uncommitted blocks of %d and 1 bytes", tag, stageBytes)
}

// liveReject requires a direct Azure refusal of the specified status and code, with dispatched and dated
// final-request timing and no ETag. A stage failure cannot supply that timing.
func liveReject(t *testing.T, ctx context.Context, s *Azure, a PutArgs, status int, code string) {
	t.Helper()
	got, err := s.Put(ctx, a)
	e, ok := err.(errors.Error)
	r, rok := e.Msg.(*ResponseError)
	if !ok || e.Category != errors.CatStorage || e.Type != errors.TypePreconditionFailed || !rok || r == nil || r.StatusCode != status || r.Code != code || got.ETag != "" || !got.Timing.Dispatched || got.Timing.Server.IsZero() {
		t.Fatalf("%s: expected %d %s; got %+v %v", a.Location, status, code, got, err)
	}
	t.Logf("%s: final request %s, server time %s: %d %s", a.Location, r.RequestID, got.Timing.Server.UTC().Format(time.RFC3339), status, code)
}

// liveBlocks reads this probe's target at the expected version and returns its uncommitted blocks by adapter index.
// An empty version expects an uncommitted-only list with no committed blocks or ETag. Present uncommitted blocks
// must have the expected size for their index and share one upload prefix.
func liveBlocks(t *testing.T, ctx context.Context, peer *Azure, version ETag) map[uint32][]byte {
	t.Helper()
	name, _, err := peer.scope.resolve("target")
	if err != nil {
		t.Fatal(err)
	}
	rctx, ex := attach(ctx)
	list, err := peer.client.NewBlockBlobClient(name).GetBlockList(rctx, blockblob.BlockListTypeAll, nil)
	if err := errors.Join(err, ex.closeBody()); err != nil {
		t.Fatalf("read target's blocks: %v", err)
	}
	if ex.status() != http.StatusOK {
		t.Fatalf("expected block list 200, got %d", ex.status())
	}
	if version == "" {
		if list.ETag != nil || len(ex.resp.Header.Values("ETag")) != 0 || len(list.CommittedBlocks) != 0 {
			t.Fatalf("uncommitted-only target returned tags %q or committed blocks %d", ex.resp.Header.Values("ETag"), len(list.CommittedBlocks))
		}
	} else if !ex.singleETag(list.ETag) || ETag(*list.ETag) != version {
		t.Fatalf("expected block list at %s; tags %q", version, ex.resp.Header.Values("ETag"))
	}
	var prefix []byte
	blocks := map[uint32][]byte{}
	for _, b := range list.UncommittedBlocks {
		if b == nil || b.Size == nil || b.Name == nil {
			t.Fatal("incomplete block observation")
		}
		id, err := base64.StdEncoding.DecodeString(*b.Name)
		if err != nil || len(id) != 20 {
			t.Fatal("invalid adapter block ID")
		}
		if prefix == nil {
			prefix = id[:16]
		}
		index := binary.BigEndian.Uint32(id[16:])
		if !bytes.Equal(prefix, id[:16]) || index >= 2 || blocks[index] != nil || *b.Size != [2]int64{4 * sizes.MiB, 1}[index] {
			t.Fatalf("unexpected upload prefix, index or size at index %d (%d bytes)", index, *b.Size)
		}
		blocks[index] = id
	}
	return blocks
}

// liveSplitBody invokes between once before returning the final payload byte, after the first stage was acknowledged.
type liveSplitBody struct {
	liveFenceBody
	between func()
}

// ReadContext runs the synchronous interstage observation when the last byte is requested.
func (b *liveSplitBody) ReadContext(ctx context.Context, p []byte) (int, error) {
	if b.Len() == 1 && b.between != nil {
		f := b.between
		b.between = nil
		f()
	}
	return b.liveFenceBody.ReadContext(ctx, p)
}

// TestAzureDisposableInterstageFence replaces a fresh target after its first stage and before its second stage.
// Exact-name block lists measure logical visibility only. Both clients use the same operator without a lease.
// The live probes run serially to bound simultaneous operator requests and staged bytes.
func TestAzureDisposableInterstageFence(t *testing.T) {
	const stageBytes = 4 * sizes.MiB
	if chunkBytes != stageBytes {
		t.Fatal("adapter chunk no longer matches approved live payload")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	owner, peer := liveFenceClients(t, ctx, "interstage-check")
	first := livePut(t, ctx, owner, liveArgs("target", []byte("original")))
	data := bytes.Repeat([]byte{0x75}, stageBytes+1)
	stale := liveArgs("target", data)
	var firstID []byte
	var second ETag
	stale.Body = &liveSplitBody{liveFenceBody: liveFenceBody{bytes.NewReader(data)}, between: func() {
		before := liveBlocks(t, ctx, peer, first)
		if len(before) != 1 || before[0] == nil {
			t.Fatal("expected the first stage before replacement")
		}
		firstID = before[0]
		next := liveArgs("target", []byte("winner"))
		next.IfNoneMatch, next.IfMatch = false, first
		second = livePut(t, ctx, peer, next)
		if len(liveBlocks(t, ctx, peer, second)) != 0 {
			t.Fatal("successful Put Blob did not discard the first uncommitted block")
		}
	}}
	stale.IfNoneMatch, stale.IfMatch = false, first
	refused, err := owner.Put(ctx, stale)
	if second == "" || !ConditionNotMet(err) || refused.ETag != "" || !refused.Timing.Dispatched || refused.Timing.Server.IsZero() {
		t.Fatalf("expected refused commit after replacement: %+v %v", refused, err)
	}
	after := liveBlocks(t, ctx, peer, second)
	if len(after) != 1 || after[1] == nil || !bytes.Equal(firstID[:16], after[1][:16]) {
		t.Fatal("expected only the second block of the original upload")
	}
	liveCheck(t, ctx, peer, "target", "winner", second)
	t.Logf("winner %s; observed first stage, empty list after replacement, then one uncommitted byte", second)
}

// TestAzureDisposableInterstageCreate uses a fresh target and inserts a small create-only winner after the
// uploader's first acknowledged block but before its last byte. Exact-name reads separately observe committed
// content and listed uncommitted blocks; neither measures physical allocation. Both clients use the same operator.
func TestAzureDisposableInterstageCreate(t *testing.T) {
	const stageBytes = 4 * sizes.MiB
	if chunkBytes != stageBytes {
		t.Fatal("adapter chunk no longer matches approved live payload")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	owner, peer := liveFenceClients(t, ctx, "interstage-create")
	missing := func() {
		t.Helper()
		o, err := peer.Get(ctx, "target")
		if o.Body != nil {
			closeErr := o.Body.Close()
			t.Fatalf("unexpected body before committed create: %v (close %v)", err, closeErr)
		}
		if !MissingObject(err) {
			t.Fatalf("expected exact-name committed read to report missing: %v", err)
		}
	}
	missing()
	data := bytes.Repeat([]byte{0x75}, stageBytes+1)
	a := liveArgs("target", data)
	var winner ETag
	var firstID []byte
	a.Body = &liveSplitBody{liveFenceBody: liveFenceBody{bytes.NewReader(data)}, between: func() {
		missing()
		before := liveBlocks(t, ctx, peer, "")
		if len(before) != 1 || before[0] == nil {
			t.Fatal("expected precisely the first uncommitted block before the winner")
		}
		firstID = before[0]
		winner = livePut(t, ctx, peer, liveArgs("target", []byte("winner")))
		if len(liveBlocks(t, ctx, peer, winner)) != 0 {
			t.Fatal("the small winner retained an uncommitted block")
		}
	}}
	liveReject(t, ctx, owner, a, 409, "BlobAlreadyExists")
	if !winner.Valid() {
		t.Fatal("interstage winner not acknowledged")
	}
	blocks := liveBlocks(t, ctx, peer, winner)
	if len(blocks) != 1 || blocks[1] == nil || !bytes.Equal(blocks[1][:16], firstID[:16]) {
		t.Fatal("expected only the one-byte final stage at the winner's version")
	}
	liveCheck(t, ctx, peer, "target", "winner", winner)
	t.Logf("winner %s created between stages; only the one-byte block remains listed", winner)
}

// TestAzureDisposableFence uses the signed-in CLI operator on two fresh marker names. It is intentionally
// sequential: after the root's lease and replacement, a create sent to a different name must still succeed.
// No catalog, interrupted sender, dispatcher identity, or exclusive scope is exercised.
func TestAzureDisposableFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	owner, peer := liveFenceClients(t, ctx, "fence-check")
	args := func(name, value string) PutArgs { return liveArgs(name, []byte(value)) }
	put := func(s *Azure, a PutArgs) ETag { return livePut(t, ctx, s, a) }
	check := func(s *Azure, name, value string, tag ETag) { liveCheck(t, ctx, s, name, value, tag) }
	first := put(owner, args("root", "initial"))
	id := LeaseID(uuid.New())
	lease, err := peer.AcquireLease(ctx, LeaseArgs{Location: "root", ID: id, Duration: 60 * time.Second})
	if lease.Dispatched {
		defer func() {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer stop()
			if err := peer.ReleaseLease(cleanup, "root", id); err != nil {
				t.Errorf("release probe lease: %v", err)
			}
		}()
	}
	if err != nil || !lease.Dispatched {
		t.Fatalf("unconfirmed root lease: %v", err)
	}
	next := args("root", "replaced")
	next.IfNoneMatch, next.IfMatch, next.LeaseID = false, first, id
	second := put(peer, next)
	if second == first {
		t.Fatal("replacement reused the predecessor version")
	}
	target := put(owner, args("target", "created after root replacement"))
	check(peer, "target", "created after root replacement", target)
	stale := args("root", "stale edit")
	stale.IfNoneMatch, stale.IfMatch, stale.LeaseID = false, first, id
	refused, err := peer.Put(ctx, stale)
	if !ConditionNotMet(err) || !refused.Timing.Dispatched || refused.ETag != "" {
		t.Fatalf("expected the root's own spent condition to refuse replacement: %+v %v", refused, err)
	}
	noLease := args("root", "missing lease")
	noLease.IfNoneMatch, noLease.IfMatch = false, second
	liveReject(t, ctx, owner, noLease, 412, "LeaseIdMissing")
	both := args("root", "missing lease and spent version")
	both.IfNoneMatch, both.IfMatch = false, first
	liveReject(t, ctx, owner, both, 412, "ConditionNotMet")
	liveReject(t, ctx, peer, args("target", "other create"), 409, "BlobAlreadyExists")
	check(owner, "root", "replaced", second)
	check(owner, "target", "created after root replacement", target)
	t.Logf("root %s -> %s; target %s; duplicate create: 409 BlobAlreadyExists", first, second, target)
}
