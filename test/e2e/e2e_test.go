// Package e2e_test drives the whole obelixd stack - real Postgres, real
// RustFS standing in for R2, real mTLS, the real HTTP API - the way an
// actual caller would, rather than exercising internal packages directly.
package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/vanishedbydefa/obelix/internal/api"
	"github.com/vanishedbydefa/obelix/internal/auth"
	"github.com/vanishedbydefa/obelix/internal/backend"
	"github.com/vanishedbydefa/obelix/internal/config"
	"github.com/vanishedbydefa/obelix/internal/gc"
	"github.com/vanishedbydefa/obelix/internal/registry"
	"github.com/vanishedbydefa/obelix/internal/verify"
)

const testBucket = "obelix-test"

type stack struct {
	baseURL string
	clients map[string]*http.Client // namespace -> mTLS client
}

var st *stack

func TestMain(m *testing.M) {
	code, err := runMain(m)
	if err != nil {
		fmt.Println(err)
		panic(err)
	}
	if code != 0 {
		panic(fmt.Sprintf("tests failed with code %d", code))
	}
}

func runMain(m *testing.M) (int, error) {
	ctx := context.Background()

	pg, dsn, err := startPostgres(ctx)
	if err != nil {
		return 0, err
	}
	defer pg.Terminate(ctx)

	rustfs, s3Endpoint, err := startRustFS(ctx)
	if err != nil {
		return 0, err
	}
	defer rustfs.Terminate(ctx)

	if err := createBucket(ctx, s3Endpoint); err != nil {
		return 0, fmt.Errorf("create bucket: %w", err)
	}

	if err := registry.Migrate(dsn); err != nil {
		return 0, fmt.Errorf("migrate: %w", err)
	}
	reg, err := registry.New(ctx, dsn)
	if err != nil {
		return 0, fmt.Errorf("connect registry: %w", err)
	}
	defer reg.Close()

	s3Backend, err := backend.NewS3Backend(ctx, backend.S3Config{
		Endpoint:        s3Endpoint,
		Region:          "us-east-1",
		Bucket:          testBucket,
		AccessKeyID:     "obelix",
		SecretAccessKey: "obelix12345",
		UsePathStyle:    true,
		// S3's minimum non-final multipart part size, so
		// TestStreamingUpload_Multipart can force a genuine multipart PUT
		// with a small payload instead of needing a multi-hundred-MiB one.
		PartSize: 5 * 1024 * 1024,
		// Same non-default value deploy/config.rustfs.yaml ships with, so
		// the multipart test also covers a bounded number of parts in
		// flight rather than only the SDK's default.
		Concurrency: 2,
	})
	if err != nil {
		return 0, fmt.Errorf("build s3 backend: %w", err)
	}

	backends := backend.Set{"rustfs": s3Backend}
	placement := backend.PlacementConfig{Default: "rustfs"}

	spoolDir, err := os.MkdirTemp("", "obelix-e2e-spool-")
	if err != nil {
		return 0, fmt.Errorf("create spool dir: %w", err)
	}
	defer os.RemoveAll(spoolDir)
	if err := api.ProbeTempDir(spoolDir); err != nil {
		return 0, err
	}

	uploadCfg := config.UploadConfig{
		PresignTTL:       config.Duration(time.Minute),
		DownloadTTL:      config.Duration(time.Minute),
		MaxDirectPutSize: 100 * 1024 * 1024,
		// An explicit spool dir, as a real deployment configures, rather
		// than the OS default - so the streaming tests exercise the
		// configured-path branch against a real backend.
		TempDir: spoolDir,
	}
	rateCfg := config.RateLimitConfig{RequestsPerSecond: 1000, Burst: 1000}

	server := api.NewServer(reg, backends, placement, uploadCfg, nil, rateCfg, nil)

	pkiDir, err := os.MkdirTemp("", "obelix-e2e-pki-")
	if err != nil {
		return 0, fmt.Errorf("create pki dir: %w", err)
	}
	defer os.RemoveAll(pkiDir)

	pki, err := newDevPKI(pkiDir)
	if err != nil {
		return 0, fmt.Errorf("generate dev pki: %w", err)
	}
	tlsCfg, err := auth.LoadServerTLSConfig(pki.serverCertFile(), pki.serverKeyFile(), pki.caCertFile())
	if err != nil {
		return 0, fmt.Errorf("load server tls config: %w", err)
	}

	httpSrv := httptest.NewUnstartedServer(server.Router())
	httpSrv.TLS = tlsCfg
	httpSrv.StartTLS()
	defer httpSrv.Close()

	// Fast tick so tests don't wait long for async verification/GC.
	gcRunner := gc.NewRunner(reg, backends, 200*time.Millisecond, 300*time.Millisecond, time.Minute, 100, nil)
	verifyRunner := verify.NewRunner(reg, backends, 200*time.Millisecond, time.Minute, 100, nil)
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	go gcRunner.Run(runCtx)
	go verifyRunner.Run(runCtx)

	clients := map[string]*http.Client{}
	for _, ns := range []string{"ns-a", "ns-b"} {
		cert, err := pki.clientCert(ns)
		if err != nil {
			return 0, fmt.Errorf("issue client cert for %s: %w", ns, err)
		}
		clients[ns] = &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					Certificates: []tls.Certificate{cert},
					RootCAs:      pki.caCertPool(),
				},
			},
			// Downloads redirect to RustFS with a presigned URL - the test
			// client has no client cert for RustFS itself (it doesn't need
			// one), but Go's default redirect handling drops the client
			// cert on cross-host redirects anyway, which is what we want.
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	st = &stack{baseURL: httpSrv.URL, clients: clients}
	return m.Run(), nil
}

func startPostgres(ctx context.Context) (testcontainers.Container, string, error) {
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
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{ContainerRequest: req, Started: true})
	if err != nil {
		return nil, "", fmt.Errorf("start postgres: %w", err)
	}
	host, err := c.Host(ctx)
	if err != nil {
		return nil, "", err
	}
	port, err := c.MappedPort(ctx, "5432")
	if err != nil {
		return nil, "", err
	}
	dsn := fmt.Sprintf("postgres://obelix:obelix@%s:%s/obelix?sslmode=disable", host, port.Port())
	return c, dsn, nil
}

func startRustFS(ctx context.Context) (testcontainers.Container, string, error) {
	req := testcontainers.ContainerRequest{
		Image:        "rustfs/rustfs:latest",
		ExposedPorts: []string{"9000/tcp"},
		Env: map[string]string{
			"RUSTFS_ACCESS_KEY": "obelix",
			"RUSTFS_SECRET_KEY": "obelix12345",
			"RUSTFS_ADDRESS":    "0.0.0.0:9000",
			"RUSTFS_VOLUMES":    "/data",
		},
		WaitingFor: wait.ForHTTP("/health").WithPort("9000/tcp").WithStartupTimeout(60 * time.Second),
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{ContainerRequest: req, Started: true})
	if err != nil {
		return nil, "", fmt.Errorf("start rustfs: %w", err)
	}
	host, err := c.Host(ctx)
	if err != nil {
		return nil, "", err
	}
	port, err := c.MappedPort(ctx, "9000")
	if err != nil {
		return nil, "", err
	}
	return c, fmt.Sprintf("http://%s:%s", host, port.Port()), nil
}

func createBucket(ctx context.Context, endpoint string) error {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("obelix", "obelix12345", "")),
	)
	if err != nil {
		return err
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = awsv2.String(endpoint)
		o.UsePathStyle = true
	})
	_, err = client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: awsv2.String(testBucket)})
	return err
}

// --- tests ---

func TestStreamingUpload_DedupDownloadDelete(t *testing.T) {
	ctx := context.Background()
	client := st.clients["ns-a"]
	objectID := "video-" + uuid.NewString()
	payload := []byte("hello obelix, this is a test video payload")

	hash1, dedup1 := putObject(t, client, objectID, payload)
	if dedup1 {
		t.Fatal("first upload of new content must not be dedup")
	}

	hash2, dedup2 := putObject(t, client, "video-"+uuid.NewString(), payload)
	if !dedup2 || hash2 != hash1 {
		t.Fatalf("second upload of identical bytes should dedup to the same hash, got dedup=%v hash=%s", dedup2, hash2)
	}

	got := getObjectBytes(t, ctx, client, objectID)
	if !bytes.Equal(got, payload) {
		t.Fatalf("downloaded bytes do not match uploaded bytes")
	}

	req, _ := http.NewRequest(http.MethodDelete, st.baseURL+"/v1/objects/"+objectID, nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 on delete, got %d", resp.StatusCode)
	}

	resp2, err := client.Get(st.baseURL + "/v1/objects/" + objectID)
	if err != nil {
		t.Fatalf("get after delete: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", resp2.StatusCode)
	}
}

// TestStreamingUpload_Multipart proves the streaming PUT path isn't bound by
// S3's ~5GiB single-PUT limit: S3Backend.Put now uses the SDK's
// multipart-capable uploader, and the e2e stack forces a 5MiB (S3's
// minimum) part size, so a 6MiB upload here genuinely exercises a two-part
// multipart PUT against real RustFS, not just a single PutObject call.
func TestStreamingUpload_Multipart(t *testing.T) {
	ctx := context.Background()
	client := st.clients["ns-a"]
	objectID := "multipart-" + uuid.NewString()

	payload := make([]byte, 6*1024*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("generate payload: %v", err)
	}
	wantHash := sha256.Sum256(payload)

	hash, dedup := putObject(t, client, objectID, payload)
	if dedup {
		t.Fatal("first upload of new content must not be dedup")
	}
	if hash != hex.EncodeToString(wantHash[:]) {
		t.Fatal("returned hash does not match sha256 of payload")
	}

	got := getObjectBytes(t, ctx, client, objectID)
	if !bytes.Equal(got, payload) {
		t.Fatal("downloaded bytes do not match the multipart-uploaded payload")
	}
}

func TestPresignedUpload_CorrectHashBecomesDownloadable(t *testing.T) {
	ctx := context.Background()
	client := st.clients["ns-a"]
	objectID := "presigned-ok-" + uuid.NewString()
	payload := []byte("bytes uploaded directly to the backend, bypassing the handler")

	hash := presignUploadFinalizeAndWait(t, ctx, client, objectID, payload, true)
	if hash == "" {
		t.Fatal("expected a hash")
	}

	got := getObjectBytes(t, ctx, client, objectID)
	if !bytes.Equal(got, payload) {
		t.Fatalf("downloaded bytes do not match what was uploaded via presigned PUT")
	}
}

func TestPresignedUpload_WrongHashClaimIsRejected(t *testing.T) {
	ctx := context.Background()
	client := st.clients["ns-a"]
	objectID := "presigned-bad-" + uuid.NewString()
	payload := []byte("this is definitely not the content the client will claim")

	presignUploadFinalizeAndWait(t, ctx, client, objectID, payload, false)

	resp, err := client.Get(st.baseURL + "/v1/objects/" + objectID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("object claimed under a false hash must never become downloadable, got status %d", resp.StatusCode)
	}
}

func TestNamespaceIsolation(t *testing.T) {
	clientA := st.clients["ns-a"]
	clientB := st.clients["ns-b"]
	objectID := "private-" + uuid.NewString()
	putObject(t, clientA, objectID, []byte("namespace a's private object"))

	resp, err := clientB.Get(st.baseURL + "/v1/objects/" + objectID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("namespace b must not be able to read namespace a's object, got status %d", resp.StatusCode)
	}

	req, _ := http.NewRequest(http.MethodDelete, st.baseURL+"/v1/objects/"+objectID, nil)
	resp2, err := clientB.Do(req)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Fatalf("namespace b must not be able to delete namespace a's object, got status %d", resp2.StatusCode)
	}

	// Namespace a can still read its own object - proves the 404 above was
	// isolation, not the object being broken.
	got := getObjectBytes(t, context.Background(), clientA, objectID)
	if string(got) != "namespace a's private object" {
		t.Fatalf("namespace a should still be able to read its own object")
	}
}

// --- helpers ---

func putObject(t *testing.T, client *http.Client, objectID string, payload []byte) (hash string, dedup bool) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, st.baseURL+"/v1/objects/"+objectID, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.ContentLength = int64(len(payload))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("put object: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("put object: expected 200, got %d: %s", resp.StatusCode, body)
	}
	var out struct {
		Hash  string `json:"hash"`
		Dedup bool   `json:"dedup"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return out.Hash, out.Dedup
}

func getObjectBytes(t *testing.T, ctx context.Context, client *http.Client, objectID string) []byte {
	t.Helper()
	resp, err := client.Get(st.baseURL + "/v1/objects/" + objectID)
	if err != nil {
		t.Fatalf("get object: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("get object: expected 302 redirect, got %d: %s", resp.StatusCode, body)
	}
	location := resp.Header.Get("Location")
	if location == "" {
		t.Fatal("expected a Location header with the presigned download URL")
	}
	dlReq, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		t.Fatalf("build download request: %v", err)
	}
	dlResp, err := http.DefaultClient.Do(dlReq)
	if err != nil {
		t.Fatalf("follow presigned download url: %v", err)
	}
	defer dlResp.Body.Close()
	if dlResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(dlResp.Body)
		t.Fatalf("presigned download: expected 200, got %d: %s", dlResp.StatusCode, body)
	}
	data, err := io.ReadAll(dlResp.Body)
	if err != nil {
		t.Fatalf("read downloaded body: %v", err)
	}
	return data
}

type presignedUpload struct {
	UploadID  string `json:"upload_id"`
	UploadURL string `json:"upload_url"`
}

func mintPresignedUpload(t *testing.T, client *http.Client, objectID string, size int) presignedUpload {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"size_bytes": size})
	resp, err := client.Post(st.baseURL+"/v1/objects/"+objectID+"/presign-upload", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("presign-upload: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("presign-upload: expected 200, got %d: %s", resp.StatusCode, b)
	}
	var presigned presignedUpload
	if err := json.NewDecoder(resp.Body).Decode(&presigned); err != nil {
		t.Fatalf("decode presign response: %v", err)
	}
	return presigned
}

func uploadToPresignedURL(t *testing.T, ctx context.Context, uploadURL string, payload []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, uploadURL, bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("build presigned put: %v", err)
	}
	req.ContentLength = int64(len(payload))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("upload to presigned url: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		t.Fatalf("presigned PUT failed with status %d", resp.StatusCode)
	}
}

func finalizeUpload(t *testing.T, client *http.Client, uploadID, claimedHash string) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"hash": claimedHash})
	resp, err := client.Post(st.baseURL+"/v1/uploads/"+uploadID+"/finalize", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("finalize: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		b, _ := io.ReadAll(resp.Body)
		t.Fatalf("finalize: expected 202, got %d: %s", resp.StatusCode, b)
	}
}

// waitForUploadTerminalStatus polls until the async verifier records
// "verified" or "failed", failing the test if that doesn't happen in time.
func waitForUploadTerminalStatus(t *testing.T, client *http.Client, uploadID string) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(st.baseURL + "/v1/uploads/" + uploadID)
		if err != nil {
			t.Fatalf("get upload status: %v", err)
		}
		var status struct {
			Status string `json:"status"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&status)
		resp.Body.Close()

		if status.Status == "verified" || status.Status == "failed" {
			return status.Status
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("upload %s did not reach a terminal status in time", uploadID)
	return ""
}

// presignUploadFinalizeAndWait drives the full presigned-upload flow: mint,
// PUT bytes straight to the backend, finalize with either the real hash or
// a deliberately wrong one, then wait for the async verifier's outcome.
// Returns the claimed hash on success, "" on an expected failure.
func presignUploadFinalizeAndWait(t *testing.T, ctx context.Context, client *http.Client, objectID string, payload []byte, claimCorrectHash bool) string {
	t.Helper()

	presigned := mintPresignedUpload(t, client, objectID, len(payload))
	uploadToPresignedURL(t, ctx, presigned.UploadURL, payload)

	claimedHash := realSHA256(payload)
	if !claimCorrectHash {
		claimedHash = realSHA256([]byte("something else entirely, not what was uploaded"))
	}
	finalizeUpload(t, client, presigned.UploadID, claimedHash)

	status := waitForUploadTerminalStatus(t, client, presigned.UploadID)
	switch {
	case claimCorrectHash && status == "verified":
		return claimedHash
	case !claimCorrectHash && status == "failed":
		return ""
	default:
		t.Fatalf("upload %s: expected terminal status for claimCorrectHash=%v, got %q", presigned.UploadID, claimCorrectHash, status)
		return ""
	}
}

func realSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
