package registry_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/vanishedbydefa/obelix/internal/registry"
)

var store *registry.Store
var dsnForTest string

func TestMain(m *testing.M) {
	code, err := runMain(m)
	if err != nil {
		fmt.Println(err)
		panic(err)
	}
	panicIfNonZero(code)
}

func panicIfNonZero(code int) {
	if code != 0 {
		panic(fmt.Sprintf("tests failed with code %d", code))
	}
}

func runMain(m *testing.M) (int, error) {
	ctx := context.Background()

	req := testcontainers.ContainerRequest{
		Image:        "postgres:16-alpine",
		ExposedPorts: []string{"5432/tcp"},
		Env: map[string]string{
			"POSTGRES_USER":     "obelix",
			"POSTGRES_PASSWORD": "obelix",
			"POSTGRES_DB":       "obelix",
		},
		WaitingFor: wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(60 * time.Second),
	}
	pg, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		return 0, fmt.Errorf("start postgres container: %w", err)
	}
	defer pg.Terminate(ctx)

	host, err := pg.Host(ctx)
	if err != nil {
		return 0, err
	}
	port, err := pg.MappedPort(ctx, "5432")
	if err != nil {
		return 0, err
	}
	dsn := fmt.Sprintf("postgres://obelix:obelix@%s:%s/obelix?sslmode=disable", host, port.Port())
	dsnForTest = dsn

	if err := registry.Migrate(dsn); err != nil {
		return 0, fmt.Errorf("migrate: %w", err)
	}

	store, err = registry.New(ctx, dsn)
	if err != nil {
		return 0, fmt.Errorf("connect registry: %w", err)
	}
	defer store.Close()

	return m.Run(), nil
}

func randHex(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return hex.EncodeToString(b)
}

func TestPutObject_DedupOnRepeatUpload(t *testing.T) {
	ctx := context.Background()
	ns := "test-" + uuid.NewString()
	hash := randHex(t)

	dedup, err := store.PutObject(ctx, ns, "obj-1", hash, 100, "local", hash)
	if err != nil {
		t.Fatalf("first put: %v", err)
	}
	if dedup {
		t.Fatal("first upload of new content should not be reported as dedup")
	}

	dedup, err = store.PutObject(ctx, ns, "obj-2", hash, 100, "local", hash)
	if err != nil {
		t.Fatalf("second put: %v", err)
	}
	if !dedup {
		t.Fatal("second upload of identical content should be reported as dedup")
	}

	usage, err := store.GetNamespaceUsage(ctx, ns)
	if err != nil {
		t.Fatalf("get usage: %v", err)
	}
	if usage.BytesUsed != 200 || usage.BlobCount != 2 {
		t.Fatalf("expected usage {200,2}, got {%d,%d} - dedup must not affect per-namespace quota accounting",
			usage.BytesUsed, usage.BlobCount)
	}
}

func TestPutObject_ReplacesRefOnContentChange(t *testing.T) {
	ctx := context.Background()
	ns := "test-" + uuid.NewString()
	hashA := randHex(t)
	hashB := randHex(t)

	if _, err := store.PutObject(ctx, ns, "obj", hashA, 50, "local", hashA); err != nil {
		t.Fatalf("put A: %v", err)
	}
	if _, err := store.PutObject(ctx, ns, "obj", hashB, 80, "local", hashB); err != nil {
		t.Fatalf("put B: %v", err)
	}

	blob, err := store.ResolveRef(ctx, ns, "obj")
	if err != nil {
		t.Fatalf("resolve ref: %v", err)
	}
	if blob.Hash != hashB {
		t.Fatalf("expected obj to now point at hashB, got %s", blob.Hash)
	}

	usage, err := store.GetNamespaceUsage(ctx, ns)
	if err != nil {
		t.Fatalf("get usage: %v", err)
	}
	if usage.BytesUsed != 80 || usage.BlobCount != 1 {
		t.Fatalf("expected usage {80,1} after replacing the ref, got {%d,%d}", usage.BytesUsed, usage.BlobCount)
	}

	// hashA must now be orphaned (0 refs) since obj no longer points to it.
	candidates, err := store.GCCandidates(ctx, time.Now().Add(time.Hour), 100)
	if err != nil {
		t.Fatalf("gc candidates: %v", err)
	}
	if !containsHash(candidates, hashA) {
		t.Fatalf("expected hashA %s to be a GC candidate after being replaced, candidates=%v", hashA, candidates)
	}
	if containsHash(candidates, hashB) {
		t.Fatalf("hashB %s is still referenced and must not be a GC candidate", hashB)
	}
}

func TestDeleteRef_ThenGCReclaimsAfterGracePeriod(t *testing.T) {
	ctx := context.Background()
	ns := "test-" + uuid.NewString()
	hash := randHex(t)

	if _, err := store.PutObject(ctx, ns, "obj", hash, 10, "local", hash); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := store.DeleteRef(ctx, ns, "obj"); err != nil {
		t.Fatalf("delete ref: %v", err)
	}

	// Grace period hasn't elapsed yet (cutoff in the future would normally
	// exclude it) - use a cutoff in the past relative to "now" to simulate
	// "not enough time has passed".
	notYetCandidates, err := store.GCCandidates(ctx, time.Now().Add(-time.Hour), 100)
	if err != nil {
		t.Fatalf("gc candidates (not yet): %v", err)
	}
	if containsHash(notYetCandidates, hash) {
		t.Fatalf("blob should not be GC-eligible before its grace period elapses")
	}

	// Cutoff in the future simulates "grace period has elapsed".
	nowCandidates, err := store.GCCandidates(ctx, time.Now().Add(time.Hour), 100)
	if err != nil {
		t.Fatalf("gc candidates (now): %v", err)
	}
	if !containsHash(nowCandidates, hash) {
		t.Fatalf("blob should be GC-eligible once its grace period has elapsed")
	}

	deleted, err := store.TryDeleteBlob(ctx, hash, func(backend, location string) error { return nil })
	if err != nil {
		t.Fatalf("try delete blob: %v", err)
	}
	if !deleted {
		t.Fatal("expected blob to be deleted")
	}

	if _, err := store.ResolveRef(ctx, ns, "obj"); err == nil {
		t.Fatal("expected ref to be gone after delete")
	}
}

func TestGC_RacesSafelyWithNewRef(t *testing.T) {
	ctx := context.Background()
	ns1 := "test-" + uuid.NewString()
	ns2 := "test-" + uuid.NewString()
	hash := randHex(t)

	if _, err := store.PutObject(ctx, ns1, "obj", hash, 10, "local", hash); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := store.DeleteRef(ctx, ns1, "obj"); err != nil {
		t.Fatalf("delete ref: %v", err)
	}

	// Simulate a concurrent upload attaching a fresh ref to the same
	// (now momentarily orphaned) blob before GC gets to it.
	if _, err := store.PutObject(ctx, ns2, "obj", hash, 10, "local", hash); err != nil {
		t.Fatalf("re-put: %v", err)
	}

	deleted, err := store.TryDeleteBlob(ctx, hash, func(backend, location string) error {
		t.Fatal("backend delete must not be called for a blob that is referenced again")
		return nil
	})
	if err != nil {
		t.Fatalf("try delete blob: %v", err)
	}
	if deleted {
		t.Fatal("blob was re-referenced and must not have been deleted")
	}
}

func TestPresignedUploadFlow_SuccessResolvesAllWaiters(t *testing.T) {
	ctx := context.Background()
	hash := randHex(t)
	ns1, ns2 := "test-"+uuid.NewString(), "test-"+uuid.NewString()

	up1 := uuid.New()
	up2 := uuid.New()
	for _, u := range []struct {
		id uuid.UUID
		ns string
	}{{up1, ns1}, {up2, ns2}} {
		err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
			UploadID:    u.id,
			Namespace:   u.ns,
			ObjectID:    "obj",
			Backend:     "local",
			StagingKey:  "staging/" + u.id.String(),
			ClaimedSize: 42,
			ExpiresAt:   time.Now().Add(time.Hour),
		})
		if err != nil {
			t.Fatalf("create pending upload: %v", err)
		}
	}

	if _, _, err := store.FinalizeUpload(ctx, up1, hash); err != nil {
		t.Fatalf("finalize up1: %v", err)
	}
	if _, _, err := store.FinalizeUpload(ctx, up2, hash); err != nil {
		t.Fatalf("finalize up2 (second claimant, same hash): %v", err)
	}

	claimed, err := store.ClaimBlobsForVerification(ctx, time.Minute, 10)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Hash != hash {
		t.Fatalf("expected exactly one claimed blob for the shared hash, got %+v", claimed)
	}

	cleanups, err := store.CompleteVerification(ctx, hash, hash, "local")
	if err != nil {
		t.Fatalf("complete verification: %v", err)
	}
	if len(cleanups) != 2 {
		t.Fatalf("expected cleanup entries for both waiters, got %d", len(cleanups))
	}

	for _, u := range []struct {
		id uuid.UUID
		ns string
	}{{up1, ns1}, {up2, ns2}} {
		blob, err := store.ResolveRef(ctx, u.ns, "obj")
		if err != nil {
			t.Fatalf("resolve ref for %s: %v", u.ns, err)
		}
		if blob.Hash != hash || blob.Status != "verified" {
			t.Fatalf("namespace %s: expected verified ref to %s, got %+v", u.ns, hash, blob)
		}

		pu, err := store.GetPendingUpload(ctx, u.id)
		if err != nil {
			t.Fatalf("get pending upload %s: %v", u.id, err)
		}
		if pu.Status != "verified" {
			t.Fatalf("expected pending upload %s to be marked verified, got %s", u.id, pu.Status)
		}
	}
}

// TestFinalizeUpload_AlreadyVerifiedHashResolvesImmediately guards against a
// deadlock: if claimedHash is already 'verified' (identical content proven
// trustworthy by a completely different, already-finished upload),
// ClaimBlobsForVerification would never pick it up again (it only ever
// claims 'pending' or stuck-'verifying' blobs) - so without this fix this
// upload would stay at 'verifying' forever, and its staging object would
// leak. FinalizeUpload must instead resolve it to 'verified' right away.
func TestFinalizeUpload_AlreadyVerifiedHashResolvesImmediately(t *testing.T) {
	ctx := context.Background()
	hash := randHex(t)

	// First upload: goes through the full real flow to reach 'verified'.
	firstNS := "test-" + uuid.NewString()
	firstUp := uuid.New()
	if err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID: firstUp, Namespace: firstNS, ObjectID: "obj-first",
		Backend: "local", StagingKey: "staging/" + firstUp.String(),
		ClaimedSize: 42, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("create first pending upload: %v", err)
	}
	if _, _, err := store.FinalizeUpload(ctx, firstUp, hash); err != nil {
		t.Fatalf("finalize first: %v", err)
	}
	if _, err := store.ClaimBlobsForVerification(ctx, time.Minute, 10); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if _, err := store.CompleteVerification(ctx, hash, hash, "local"); err != nil {
		t.Fatalf("complete verification: %v", err)
	}

	// Second upload, unrelated namespace/object, claims the same hash after
	// it's already verified - this is the case that used to deadlock.
	secondNS := "test-" + uuid.NewString()
	secondUp := uuid.New()
	if err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID: secondUp, Namespace: secondNS, ObjectID: "obj-second",
		Backend: "local", StagingKey: "staging/" + secondUp.String(),
		ClaimedSize: 42, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("create second pending upload: %v", err)
	}

	pu, cleanup, err := store.FinalizeUpload(ctx, secondUp, hash)
	if err != nil {
		t.Fatalf("finalize second: %v", err)
	}
	if pu.Status != "verified" {
		t.Fatalf("expected the second upload to resolve immediately to verified, got %q", pu.Status)
	}
	if cleanup == nil || cleanup.StagingKey != "staging/"+secondUp.String() {
		t.Fatalf("expected a cleanup entry for the second upload's own (now redundant) staging object, got %+v", cleanup)
	}

	// Never left at 'verifying' - ClaimBlobsForVerification must have
	// nothing left to do for this hash.
	claimed, err := store.ClaimBlobsForVerification(ctx, time.Minute, 10)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("expected nothing left to claim, got %+v", claimed)
	}

	blob, err := store.ResolveRef(ctx, secondNS, "obj-second")
	if err != nil {
		t.Fatalf("resolve ref for second namespace: %v", err)
	}
	if blob.Hash != hash || blob.Status != "verified" {
		t.Fatalf("expected the second namespace's ref to resolve to the verified hash, got %+v", blob)
	}
}

func TestPresignedUploadFlow_FailureResolvesNoWaiters(t *testing.T) {
	ctx := context.Background()
	hash := randHex(t)
	ns := "test-" + uuid.NewString()
	up := uuid.New()

	err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID:    up,
		Namespace:   ns,
		ObjectID:    "obj",
		Backend:     "local",
		StagingKey:  "staging/" + up.String(),
		ClaimedSize: 42,
		ExpiresAt:   time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("create pending upload: %v", err)
	}
	if _, _, err := store.FinalizeUpload(ctx, up, hash); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if _, err := store.ClaimBlobsForVerification(ctx, time.Minute, 10); err != nil {
		t.Fatalf("claim: %v", err)
	}

	cleanups, err := store.FailVerification(ctx, hash)
	if err != nil {
		t.Fatalf("fail verification: %v", err)
	}
	if len(cleanups) != 1 {
		t.Fatalf("expected one cleanup entry, got %d", len(cleanups))
	}

	if _, err := store.ResolveRef(ctx, ns, "obj"); err == nil {
		t.Fatal("no ref should have been created for content that failed verification")
	}
	pu, err := store.GetPendingUpload(ctx, up)
	if err != nil {
		t.Fatalf("get pending upload: %v", err)
	}
	if pu.Status != "failed" {
		t.Fatalf("expected status failed, got %s", pu.Status)
	}
}

func TestWithAdvisoryLock_MutualExclusion(t *testing.T) {
	ctx := context.Background()
	key := time.Now().UnixNano() // unique-ish lock key per test run

	holding := make(chan struct{})
	release := make(chan struct{})
	done := make(chan bool, 1)

	go func() {
		ran, err := store.WithAdvisoryLock(ctx, key, func(ctx context.Context) error {
			close(holding)
			<-release
			return nil
		})
		if err != nil {
			t.Errorf("first WithAdvisoryLock: %v", err)
		}
		done <- ran
	}()

	<-holding
	ran, err := store.WithAdvisoryLock(ctx, key, func(ctx context.Context) error {
		t.Fatal("second caller must not run while the first holds the lock")
		return nil
	})
	if err != nil {
		t.Fatalf("second WithAdvisoryLock: %v", err)
	}
	if ran {
		t.Fatal("expected the second WithAdvisoryLock call to lose the race")
	}
	close(release)

	if firstRan := <-done; !firstRan {
		t.Fatal("expected the first WithAdvisoryLock call to have won the lock")
	}
}

func containsHash(hashes []string, target string) bool {
	for _, h := range hashes {
		if h == target {
			return true
		}
	}
	return false
}

func TestPutObject_IdempotentReuploadSameObjectSameContent(t *testing.T) {
	ctx := context.Background()
	ns := "test-" + uuid.NewString()
	hash := randHex(t)

	if _, err := store.PutObject(ctx, ns, "obj", hash, 10, "local", hash); err != nil {
		t.Fatalf("first put: %v", err)
	}
	// Re-uploading identical content under the *same* object_id must be a
	// true no-op for the ref/usage accounting - not treated as replacing
	// the ref with itself.
	if _, err := store.PutObject(ctx, ns, "obj", hash, 10, "local", hash); err != nil {
		t.Fatalf("second put: %v", err)
	}

	usage, err := store.GetNamespaceUsage(ctx, ns)
	if err != nil {
		t.Fatalf("get usage: %v", err)
	}
	if usage.BytesUsed != 10 || usage.BlobCount != 1 {
		t.Fatalf("expected usage {10,1} after an idempotent re-upload, got {%d,%d}", usage.BytesUsed, usage.BlobCount)
	}
}

func TestDeleteRef_NotFound(t *testing.T) {
	ctx := context.Background()
	if err := store.DeleteRef(ctx, "test-"+uuid.NewString(), "never-existed"); !errors.Is(err, registry.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestResolveRef_NotFound(t *testing.T) {
	ctx := context.Background()
	if _, err := store.ResolveRef(ctx, "test-"+uuid.NewString(), "never-existed"); !errors.Is(err, registry.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestGetPendingUpload_NotFound(t *testing.T) {
	ctx := context.Background()
	if _, err := store.GetPendingUpload(ctx, uuid.New()); !errors.Is(err, registry.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestFinalizeUpload_NotFound(t *testing.T) {
	ctx := context.Background()
	if _, _, err := store.FinalizeUpload(ctx, uuid.New(), randHex(t)); !errors.Is(err, registry.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestFinalizeUpload_AlreadyFinalized(t *testing.T) {
	ctx := context.Background()
	up := uuid.New()
	if err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID: up, Namespace: "test-" + uuid.NewString(), ObjectID: "obj",
		Backend: "local", StagingKey: "staging/" + up.String(), ClaimedSize: 10, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	hash := randHex(t)
	if _, _, err := store.FinalizeUpload(ctx, up, hash); err != nil {
		t.Fatalf("first finalize: %v", err)
	}
	if _, _, err := store.FinalizeUpload(ctx, up, hash); !errors.Is(err, registry.ErrInvalidState) {
		t.Fatalf("expected ErrInvalidState finalizing an already-verifying upload, got %v", err)
	}
}

func TestClaimBlobsForVerification_ReclaimsStuckVerifying(t *testing.T) {
	ctx := context.Background()
	up := uuid.New()
	if err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID: up, Namespace: "test-" + uuid.NewString(), ObjectID: "obj",
		Backend: "local", StagingKey: "staging/" + up.String(), ClaimedSize: 10, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	hash := randHex(t)
	if _, _, err := store.FinalizeUpload(ctx, up, hash); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if _, err := store.ClaimBlobsForVerification(ctx, time.Hour, 10); err != nil {
		t.Fatalf("first claim: %v", err)
	}

	// A negative stuckThreshold makes the cutoff "now + |threshold|", so
	// the row just claimed above (claimed_at ~ now) already looks stuck -
	// simulating a verifier that crashed mid-run, without needing to wait
	// out a real threshold.
	reclaimed, err := store.ClaimBlobsForVerification(ctx, -time.Hour, 10)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if !func() bool {
		for _, b := range reclaimed {
			if b.Hash == hash {
				return true
			}
		}
		return false
	}() {
		t.Fatalf("expected the stuck 'verifying' blob to be reclaimed, got %+v", reclaimed)
	}
}

func TestCompleteVerification_AlreadyVerifiedIsNoop(t *testing.T) {
	ctx := context.Background()
	ns := "test-" + uuid.NewString()
	hash := randHex(t)
	if _, err := store.PutObject(ctx, ns, "obj", hash, 10, "local", hash); err != nil {
		t.Fatalf("put: %v", err)
	}
	cleanups, err := store.CompleteVerification(ctx, hash, hash, "local")
	if err != nil {
		t.Fatalf("complete verification on an already-verified blob should be a no-op, not an error: %v", err)
	}
	if cleanups != nil {
		t.Fatalf("expected no cleanups for an already-verified blob, got %v", cleanups)
	}
}

func TestFailVerification_UnknownHashIsNoop(t *testing.T) {
	ctx := context.Background()
	cleanups, err := store.FailVerification(ctx, randHex(t))
	if err != nil {
		t.Fatalf("fail verification on an unknown hash should be a no-op, not an error: %v", err)
	}
	if cleanups != nil {
		t.Fatalf("expected no cleanups for an unknown hash, got %v", cleanups)
	}
}

func TestFailVerification_AlreadyVerifiedIsNoop(t *testing.T) {
	ctx := context.Background()
	ns := "test-" + uuid.NewString()
	hash := randHex(t)
	if _, err := store.PutObject(ctx, ns, "obj", hash, 10, "local", hash); err != nil {
		t.Fatalf("put: %v", err)
	}
	cleanups, err := store.FailVerification(ctx, hash)
	if err != nil {
		t.Fatalf("fail verification on an already-verified blob should be a no-op, not an error: %v", err)
	}
	if cleanups != nil {
		t.Fatalf("expected no cleanups for an already-verified blob, got %v", cleanups)
	}
}

func TestListExpiredPendingUploads_FindsExpiredStaged(t *testing.T) {
	ctx := context.Background()
	up := uuid.New()
	if err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID: up, Namespace: "test-" + uuid.NewString(), ObjectID: "obj",
		Backend: "local", StagingKey: "staging/" + up.String(), ClaimedSize: 10,
		ExpiresAt: time.Now().Add(-time.Hour), // already expired
	}); err != nil {
		t.Fatalf("create: %v", err)
	}

	expired, err := store.ListExpiredPendingUploads(ctx, time.Hour, 100)
	if err != nil {
		t.Fatalf("list expired: %v", err)
	}
	found := false
	for _, pu := range expired {
		if pu.UploadID == up {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected upload %s (past its expiry) to be listed, got %+v", up, expired)
	}
}

func TestDeletePendingUpload(t *testing.T) {
	ctx := context.Background()
	up := uuid.New()
	if err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID: up, Namespace: "test-" + uuid.NewString(), ObjectID: "obj",
		Backend: "local", StagingKey: "staging/" + up.String(), ClaimedSize: 10, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := store.DeletePendingUpload(ctx, up); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := store.GetPendingUpload(ctx, up); !errors.Is(err, registry.ErrNotFound) {
		t.Fatalf("expected the pending upload to be gone, got %v", err)
	}
	// Deleting an already-gone upload is a no-op, not an error.
	if err := store.DeletePendingUpload(ctx, up); err != nil {
		t.Fatalf("expected deleting an already-deleted upload to be a no-op: %v", err)
	}
}

func TestCountActivePendingUploads(t *testing.T) {
	ctx := context.Background()
	before, err := store.CountActivePendingUploads(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	up := uuid.New()
	if err := store.CreatePendingUpload(ctx, registry.NewPendingUpload{
		UploadID: up, Namespace: "test-" + uuid.NewString(), ObjectID: "obj",
		Backend: "local", StagingKey: "staging/" + up.String(), ClaimedSize: 10, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	after, err := store.CountActivePendingUploads(ctx)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if after != before+1 {
		t.Fatalf("expected the active count to increase by 1, got before=%d after=%d", before, after)
	}
}

func TestTryDeleteBlob_NotFound(t *testing.T) {
	ctx := context.Background()
	deleted, err := store.TryDeleteBlob(ctx, randHex(t), func(backend, location string) error { return nil })
	if err != nil {
		t.Fatalf("try delete blob: %v", err)
	}
	if deleted {
		t.Fatal("expected deleted=false for a hash that was never created")
	}
}

func TestTryDeleteBlob_BackendDeleteError(t *testing.T) {
	ctx := context.Background()
	ns := "test-" + uuid.NewString()
	hash := randHex(t)
	if _, err := store.PutObject(ctx, ns, "obj", hash, 10, "local", hash); err != nil {
		t.Fatalf("put: %v", err)
	}
	if err := store.DeleteRef(ctx, ns, "obj"); err != nil {
		t.Fatalf("delete ref: %v", err)
	}

	backendErr := errors.New("backend delete failed")
	_, err := store.TryDeleteBlob(ctx, hash, func(backend, location string) error { return backendErr })
	if !errors.Is(err, backendErr) {
		t.Fatalf("expected the backend delete error to propagate, got %v", err)
	}
}

func TestPing(t *testing.T) {
	if err := store.Ping(context.Background()); err != nil {
		t.Fatalf("expected a healthy store to ping successfully: %v", err)
	}
}

func TestStore_Close(t *testing.T) {
	closingStore, err := registry.New(context.Background(), dsnForTest)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	closingStore.Close()
	if err := closingStore.Ping(context.Background()); err == nil {
		t.Fatal("expected Ping to fail against a closed store")
	}
}

func TestNew_BadDSN(t *testing.T) {
	if _, err := registry.New(context.Background(), "not a valid dsn at all"); err == nil {
		t.Fatal("expected an error connecting with a malformed DSN")
	}
}

func TestNew_UnreachableDSN(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := registry.New(ctx, "postgres://bad:bad@127.0.0.1:1/nope?sslmode=disable&connect_timeout=1"); err == nil {
		t.Fatal("expected an error connecting to an unreachable DSN")
	}
}

func TestMigrate_UnreachableDSN(t *testing.T) {
	if err := registry.Migrate("postgres://bad:bad@127.0.0.1:1/nope?sslmode=disable&connect_timeout=1"); err == nil {
		t.Fatal("expected an error migrating against an unreachable DSN")
	}
}

// cancelledContext returns a context that's already done - a real, if
// unusual, condition (e.g. a caller that disconnected mid-request) that
// makes any subsequent query on it fail immediately. Used below to reach
// the generic "the query itself failed" branches that a healthy Postgres
// connection won't otherwise exercise.
func cancelledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestPutObject_CancelledContext(t *testing.T) {
	if _, err := store.PutObject(cancelledContext(), "ns", "obj", randHex(t), 1, "local", "loc"); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestResolveRef_CancelledContext(t *testing.T) {
	if _, err := store.ResolveRef(cancelledContext(), "ns", "obj"); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestDeleteRef_CancelledContext(t *testing.T) {
	if err := store.DeleteRef(cancelledContext(), "ns", "obj"); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestGetNamespaceUsage_CancelledContext(t *testing.T) {
	if _, err := store.GetNamespaceUsage(cancelledContext(), "ns"); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestGCCandidates_CancelledContext(t *testing.T) {
	if _, err := store.GCCandidates(cancelledContext(), time.Now(), 10); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestTryDeleteBlob_CancelledContext(t *testing.T) {
	if _, err := store.TryDeleteBlob(cancelledContext(), randHex(t), func(string, string) error { return nil }); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestWithAdvisoryLock_CancelledContext(t *testing.T) {
	if _, err := store.WithAdvisoryLock(cancelledContext(), time.Now().UnixNano(), func(context.Context) error { return nil }); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestClaimBlobsForVerification_CancelledContext(t *testing.T) {
	if _, err := store.ClaimBlobsForVerification(cancelledContext(), time.Hour, 10); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestCompleteVerification_CancelledContext(t *testing.T) {
	if _, err := store.CompleteVerification(cancelledContext(), randHex(t), "loc", "b"); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestFailVerification_CancelledContext(t *testing.T) {
	if _, err := store.FailVerification(cancelledContext(), randHex(t)); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestListExpiredPendingUploads_CancelledContext(t *testing.T) {
	if _, err := store.ListExpiredPendingUploads(cancelledContext(), time.Hour, 10); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func TestFinalizeUpload_CancelledContext(t *testing.T) {
	if _, _, err := store.FinalizeUpload(cancelledContext(), uuid.New(), randHex(t)); err == nil {
		t.Fatal("expected an error with an already-cancelled context")
	}
}

func createPending(t *testing.T, ns string, size int64, expiresAt time.Time) uuid.UUID {
	t.Helper()
	up := uuid.New()
	if err := store.CreatePendingUpload(context.Background(), registry.NewPendingUpload{
		UploadID: up, Namespace: ns, ObjectID: "obj",
		Backend: "local", StagingKey: "staging/" + up.String(),
		ClaimedSize: size, ExpiresAt: expiresAt,
	}); err != nil {
		t.Fatalf("create pending upload: %v", err)
	}
	return up
}

// A streaming PUT of content whose hash a presigned upload has only claimed
// must not hang its ref on the unproven row: the streamed bytes are proof,
// so the blob becomes verified at once and the waiting upload resolves.
// A later failed verification of the claim must then be a no-op rather
// than trying to delete a row that refs point at.
func TestPutObject_TakesOverUnverifiedClaim(t *testing.T) {
	ctx := context.Background()
	hash := randHex(t)
	presignNS, streamNS := "test-"+uuid.NewString(), "test-"+uuid.NewString()

	up := createPending(t, presignNS, 42, time.Now().Add(time.Hour))
	if _, _, err := store.FinalizeUpload(ctx, up, hash); err != nil {
		t.Fatalf("finalize: %v", err)
	}

	dedup, err := store.PutObject(ctx, streamNS, "obj", hash, 42, "local", hash)
	if err != nil {
		t.Fatalf("put object: %v", err)
	}
	if dedup {
		t.Fatal("taking over an unverified claim must not report dedup")
	}

	for _, ns := range []string{streamNS, presignNS} {
		blob, err := store.ResolveRef(ctx, ns, "obj")
		if err != nil {
			t.Fatalf("resolve ref for %s: %v", ns, err)
		}
		if blob.Status != "verified" || blob.Location != hash {
			t.Fatalf("namespace %s: expected verified blob at %s, got %+v", ns, hash, blob)
		}
	}
	pu, err := store.GetPendingUpload(ctx, up)
	if err != nil {
		t.Fatalf("get pending upload: %v", err)
	}
	if pu.Status != "verified" {
		t.Fatalf("expected the waiting upload to resolve to verified, got %s", pu.Status)
	}

	if _, err := store.FailVerification(ctx, hash); err != nil {
		t.Fatalf("fail verification after takeover should be a no-op, got %v", err)
	}
}

func TestPutObject_TakeoverFailsWaiterWithWrongSize(t *testing.T) {
	ctx := context.Background()
	hash := randHex(t)

	up := createPending(t, "test-"+uuid.NewString(), 41, time.Now().Add(time.Hour))
	if _, _, err := store.FinalizeUpload(ctx, up, hash); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if _, err := store.PutObject(ctx, "test-"+uuid.NewString(), "obj", hash, 42, "local", hash); err != nil {
		t.Fatalf("put object: %v", err)
	}
	pu, err := store.GetPendingUpload(ctx, up)
	if err != nil {
		t.Fatalf("get pending upload: %v", err)
	}
	if pu.Status != "failed" {
		t.Fatalf("a claim whose size differs from the real content must fail, got %s", pu.Status)
	}
}

func TestFinalizeUpload_Expired(t *testing.T) {
	up := createPending(t, "test-"+uuid.NewString(), 10, time.Now().Add(-time.Minute))
	if _, _, err := store.FinalizeUpload(context.Background(), up, randHex(t)); !errors.Is(err, registry.ErrExpired) {
		t.Fatalf("expected ErrExpired, got %v", err)
	}
}

// Claiming a hash that's already stored with a different size is provably
// false - it must not yield a ref, nor charge quota with the wrong size.
func TestFinalizeUpload_KnownHashWithDifferentSize(t *testing.T) {
	ctx := context.Background()
	hash := randHex(t)
	if _, err := store.PutObject(ctx, "test-"+uuid.NewString(), "obj", hash, 1000, "local", hash); err != nil {
		t.Fatalf("put object: %v", err)
	}

	ns := "test-" + uuid.NewString()
	up := createPending(t, ns, 1, time.Now().Add(time.Hour))
	if _, _, err := store.FinalizeUpload(ctx, up, hash); !errors.Is(err, registry.ErrSizeMismatch) {
		t.Fatalf("expected ErrSizeMismatch, got %v", err)
	}
	if _, err := store.ResolveRef(ctx, ns, "obj"); !errors.Is(err, registry.ErrNotFound) {
		t.Fatalf("a rejected claim must not attach a ref, got %v", err)
	}
}
