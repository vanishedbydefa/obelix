# Obelix

Content-addressed storage handler: deduplicates and manages binary data
(mostly video) for multiple independent services (a file-sharing app, a
video-streaming app, a Discord bot, ...) behind a single, versioned mTLS API. Stateless and
horizontally scalable - any number of `obelixd` instances can run against
the same Postgres registry and storage backend, with no in-memory state that
needs to be shared or pinned to one instance.

**Status**: a single `docker-compose.yml` (self-hosted Postgres with
automated backups, self-hosted RustFS or real R2 for storage) and a
TypeScript client SDK (`sdk/typescript/`) are both live-tested.
One of these services is wired up as a real consumer via the SDK. See
[`TODO.md`](TODO.md) for known feature gaps and deliberately out-of-scope
limitations.

## Quick start

Requires Docker (Go 1.26+ and `openssl` too, if you want to run `go build`/
`go test` outside a container).

```sh
scripts/dev-certs.sh                 # throwaway CA + server + client certs
cp deploy/.env.example deploy/.env
PG_PASS=$(openssl rand -hex 24); RUSTFS_PASS=$(openssl rand -hex 24)
sed -i "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$PG_PASS/" deploy/.env
sed -i "s#^OBELIX_POSTGRES_DSN=.*#OBELIX_POSTGRES_DSN=postgres://obelix:$PG_PASS@postgres:5432/obelix?sslmode=disable#" deploy/.env
sed -i "s/^RUSTFS_ROOT_USER=.*/RUSTFS_ROOT_USER=obelix/" deploy/.env
sed -i "s/^RUSTFS_ROOT_PASSWORD=.*/RUSTFS_ROOT_PASSWORD=$RUSTFS_PASS/" deploy/.env

# docker-compose.expose.yml publishes obelixd's port to localhost so the
# curl below can reach it - see deploy/PRODUCTION.md if you're setting this
# up for real (nothing is published by default there).
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.expose.yml --env-file deploy/.env up -d --build
docker compose -f deploy/docker-compose.yml --env-file deploy/.env run --rm obelixd migrate

curl --cacert certs/ca.crt --cert certs/clients/fileshare.crt --key certs/clients/fileshare.key \
  -X PUT --data-binary "hello" https://localhost:8443/v1/objects/hello.txt
```

That's the whole setup. For a real server deployment (real certs, choosing
a storage backend, backups, connecting other services, keeping the API off
the host entirely), see [`deploy/PRODUCTION.md`](deploy/PRODUCTION.md).

## How it works, in short

- Content is addressed by its SHA-256 hash, not a filename - identical bytes
  always land at the same storage location, so re-uploading the same file is
  a no-op (the server reports `dedup: true` and does no extra work).
- A Postgres registry (`internal/registry`) tracks which blobs exist, where
  they physically live, and which callers ("namespaces", e.g. `fileshare`)
  reference them. A blob's bytes and a namespace's *reference* to those bytes
  are tracked separately, which is what makes dedup possible: two namespaces
  can each reference the same physical blob without knowing about each other.
- Blob bytes live in a pluggable backend (`internal/backend`) - any
  S3-compatible object store (Cloudflare R2 in production, self-hosted RustFS
  for local dev/tests; same `backend.S3Backend` code path either way, only
  the endpoint/credentials differ). A deployment can mix multiple such
  backends by size via `placement` rules - see
  `internal/backend/placement.go`.
- Callers authenticate via mTLS; their namespace comes from their client
  certificate's Subject CN, never from anything they send in a request body
  (`internal/auth`) - namespace spoofing would require a mis-issued
  certificate, not just an API call.
- Downloads avoid proxying bytes through the handler where possible: the
  handler redirects the caller straight to a short-lived presigned URL, so
  it stays in the *control* path (deciding whether a request is allowed)
  without becoming a bandwidth bottleneck in the *data* path.
- A background GC (`internal/gc`) reclaims a blob's bytes once no namespace
  references it anymore, after a grace period (so a delete-then-immediately-
  reupload-something-else pattern can't race a still-in-flight download).
- Large uploads can bypass the handler entirely via a presigned direct
  upload straight to the backend. Since those bytes never pass through the
  handler to be hashed, a background verifier (`internal/verify`) re-hashes
  them afterward and only makes an object downloadable once its claimed
  hash is actually confirmed correct - a client can't just assert a hash
  and have it trusted. Presigned direct upload is capped at `upload.
  max_direct_put_size_bytes` (default ~5 GiB, the technical limit on a
  single-request presigned PUT against an S3-compatible store); the
  streaming `PUT /v1/objects/{id}` endpoint has no size cap of its own, and
  the SDK's `uploadViaPresign` falls back to it automatically for anything
  bigger, so no upload is actually size-limited unless an operator opts a
  namespace into one via `quotas.<namespace>.max_object_bytes`. The
  streaming endpoint spools each upload to `upload.temp_dir` while hashing
  it (refusing up front with 507 if it won't fit there), then pushes it to
  the backend in multipart chunks sized by the backend's
  `part_size_bytes`/`upload_concurrency` - see `deploy/PRODUCTION.md`'s
  "Storage on a separate disk" for why both matter on a small host.

## Repo layout

```
cmd/obelixd/        entry point: `obelixd serve` / `obelixd migrate`
internal/
  api/               HTTP handlers, routing, middleware
  auth/              mTLS verification, namespace derivation
  backend/           Backend interface + S3 implementation, placement
  config/            config file + env loading
  gc/                garbage collection + staging sweep
  metrics/           Prometheus collectors
  registry/          Postgres-backed metadata store
  verify/            async presigned-upload hash verification
migrations/          goose SQL migrations (embedded in the binary)
sdk/typescript/      TypeScript client SDK (mTLS, both upload paths, downloads)
scripts/
  dev-certs.sh        throwaway CA + certs for local dev - not for production
  pki/                longer-lived CA generation + cert issuance
  backup-postgres.sh, restore-postgres.sh, backup-loop.sh
                      Postgres backup/restore (see deploy/PRODUCTION.md)
deploy/
  docker-compose.yml   the whole stack: Postgres + storage (RustFS by
                        default) + obelixd, toggled via .env
  config.rustfs.yaml, config.r2.yaml
                        the two storage backend options - pick one via
                        OBELIX_CONFIG_FILE in .env
  PRODUCTION.md         full deployment walkthrough
test/e2e/            full-stack tests against real Postgres+RustFS+mTLS
```

## Testing

```sh
go build ./... && go vet ./...
go test ./...          # spins up real Postgres/RustFS via testcontainers-go (needs Docker)
```

`internal/registry`'s tests exercise the concurrency-sensitive logic directly
(dedup, GC-vs-upload races, presigned-upload verification states, advisory
locking). `test/e2e` drives the whole stack - real Postgres, real RustFS,
real mTLS - the way an actual caller would.

## Production

See [`deploy/PRODUCTION.md`](deploy/PRODUCTION.md) for the deployment
walkthrough, and [`TODO.md`](TODO.md) for known feature gaps and
deliberately out-of-scope limitations.
