package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithy "github.com/aws/smithy-go"
)

// uploadPartSize is the multipart chunk size Put uses for objects too large
// for a single PutObject call. 128MiB * the SDK's 10,000-part cap allows
// objects up to ~1.25TiB - comfortably past any realistic upload without
// making individual parts unreasonably large.
const uploadPartSize = 128 * 1024 * 1024

// S3Config targets any S3-compatible store. The same code path serves
// Cloudflare R2 in production and self-hosted RustFS in local dev/tests -
// only the endpoint/credentials/path-style setting differ.
type S3Config struct {
	Endpoint        string // custom endpoint (R2 account URL, or RustFS); empty = real AWS
	Region          string // R2 wants "auto"; any non-empty value satisfies RustFS/the SDK
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	UsePathStyle    bool // RustFS typically needs this; R2 works either way
	// PresignEndpoint, if set, is used as the base URL for presigned URLs
	// instead of Endpoint - for a self-hosted store (RustFS) whose internal
	// address (Endpoint, e.g. "http://rustfs:9000") isn't reachable by the
	// callers those URLs are actually handed to. Empty means presigned URLs
	// use Endpoint too, same as before this field existed.
	PresignEndpoint string
	// PartSize overrides Put's multipart upload chunk size (see
	// uploadPartSize); zero means use the default. Mainly exists so tests
	// can force multipart with a small payload (S3's minimum non-final part
	// size is 5MiB) instead of needing a multi-hundred-MiB upload to
	// exercise it.
	PartSize int64
	// Concurrency overrides how many multipart parts Put keeps in flight at
	// once; zero means the AWS SDK's default (5). Lower it for a backend on
	// a memory-constrained host that has to buffer each in-flight part.
	Concurrency int
}

type S3Backend struct {
	client   *s3.Client
	uploader *manager.Uploader
	presign  *s3.PresignClient
	bucket   string
}

func NewS3Backend(ctx context.Context, cfg S3Config) (*S3Backend, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(cfg.Region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, "")),
	)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
		o.UsePathStyle = cfg.UsePathStyle
		// Obelix already verifies every object's own SHA-256 (that's the
		// whole point of content-addressing); the SDK's opportunistic
		// response-checksum validation on top of that is redundant, and
		// at least one S3-compatible backend (Garage) reports a composite
		// checksum for multipart-uploaded objects that doesn't match what
		// the SDK independently computes, which would otherwise fail a
		// perfectly valid GetObject.
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})

	// Presigning needs its own client only when the presign-facing endpoint
	// actually differs from the one obelixd itself uses - the common case
	// (R2, or a RustFS only ever reached from inside the same Docker
	// network) just reuses client, unchanged from before this field existed.
	presignClient := client
	if cfg.PresignEndpoint != "" && cfg.PresignEndpoint != cfg.Endpoint {
		presignClient = s3.NewFromConfig(awsCfg, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(cfg.PresignEndpoint)
			o.UsePathStyle = cfg.UsePathStyle
		})
	}

	partSize := cfg.PartSize
	if partSize <= 0 {
		partSize = uploadPartSize
	}
	uploader := manager.NewUploader(client, func(u *manager.Uploader) {
		u.PartSize = partSize
		if cfg.Concurrency > 0 {
			u.Concurrency = cfg.Concurrency
		}
	})

	return &S3Backend{
		client:   client,
		uploader: uploader,
		presign:  s3.NewPresignClient(presignClient),
		bucket:   cfg.Bucket,
	}, nil
}

func isNotFound(err error) bool {
	var nsk *types.NoSuchKey
	if errors.As(err, &nsk) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return true
		}
	}
	return false
}

// Put uploads via the SDK's multipart-capable uploader rather than a single
// PutObject call, so it isn't bound by S3's ~5GiB single-PUT object size
// limit - a large stream transparently chunks into multipart parts instead
// of failing above that ceiling once it does.
func (b *S3Backend) Put(ctx context.Context, key string, r io.Reader, size int64, contentType string) error {
	input := &s3.PutObjectInput{
		Bucket:        aws.String(b.bucket),
		Key:           aws.String(key),
		Body:          r,
		ContentLength: aws.Int64(size),
	}
	if contentType != "" {
		input.ContentType = aws.String(contentType)
	}
	_, err := b.uploader.Upload(ctx, input)
	return err
}

func (b *S3Backend) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	out, err := b.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(key)})
	if isNotFound(err) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return out.Body, nil
}

func (b *S3Backend) Stat(ctx context.Context, key string) (int64, error) {
	out, err := b.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(key)})
	if isNotFound(err) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	if out.ContentLength == nil {
		return 0, nil
	}
	return *out.ContentLength, nil
}

func (b *S3Backend) Exists(ctx context.Context, key string) (bool, error) {
	_, err := b.Stat(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

func (b *S3Backend) Delete(ctx context.Context, key string) error {
	_, err := b.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b.bucket), Key: aws.String(key)})
	return err
}

func (b *S3Backend) Copy(ctx context.Context, srcKey, dstKey string) error {
	source := url.PathEscape(b.bucket) + "/" + escapeKeyForCopySource(srcKey)
	_, err := b.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     aws.String(b.bucket),
		Key:        aws.String(dstKey),
		CopySource: aws.String(source),
	})
	return err
}

// escapeKeyForCopySource percent-encodes each path segment of an object key
// for use in CopyObject's CopySource, per AWS's documented requirement that
// it be URL-encoded, while preserving the literal "/" separators.
func escapeKeyForCopySource(key string) string {
	parts := strings.Split(key, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

func (b *S3Backend) PresignGet(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	req, err := b.presign.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(key),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", false, err
	}
	return req.URL, true, nil
}

func (b *S3Backend) PresignPut(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	req, err := b.presign.PresignPutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(b.bucket),
		Key:    aws.String(key),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", false, err
	}
	return req.URL, true, nil
}
