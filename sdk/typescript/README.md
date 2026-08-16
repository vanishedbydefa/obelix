# @vanishedbydefa/obelix-client

Thin TypeScript client for obelixd's `/v1` API - written in TypeScript
rather than Go because the actual caller services in this ecosystem are
TypeScript, so a Go SDK wouldn't have been usable by any of them. Handles mTLS, JSON (de)serialization, and both
upload paths, so a calling service never hand-rolls HTTP+mTLS+JSON against
obelixd directly.

Zero-config beyond your mTLS identity: one dependency (`undici`, for a
custom per-request TLS client certificate), no other runtime dependencies.

## Install

Not published to npm. Until/unless that changes, pick whichever fits your
setup:

- **Same monorepo**: an npm/pnpm workspace reference.
- **Sibling checkout**: `"@vanishedbydefa/obelix-client": "file:../obelix/sdk/typescript"`
  (run `npm run build` here first - `file:` deps use the built `dist/`, not
  `src/`).
- **Separate repo, no local checkout**: since this is a public GitHub repo,
  a git dependency works directly - e.g.
  `"@vanishedbydefa/obelix-client": "github:vanishedbydefa/obelix"` plus a
  `postinstall` step to build it (npm has no native "subdirectory" support
  the way pip does). Publishing to npm proper is simpler once you're ready
  for that.

```sh
npm install
npm run build   # emits dist/
```

## Quickstart

```ts
import { readFileSync } from "node:fs";
import { ObelixClient } from "@vanishedbydefa/obelix-client";

const client = new ObelixClient({
  baseUrl: "https://obelixd:8443", // same Docker network alias, or the host's private address - see ../../deploy/PRODUCTION.md's "Connecting client services" section
  cert: readFileSync("/secrets/fileshare.crt"),
  key: readFileSync("/secrets/fileshare.key"),
  ca: readFileSync("/secrets/ca.crt"), // validates obelixd's own server cert
});

// Small/medium uploads: streams straight through obelixd, which hashes the
// bytes itself as they pass through - trustworthy by construction, no
// separate verification step.
const { hash, dedup } = await client.putObject("video-123", fileBuffer, {
  contentType: "video/mp4",
});

// Download - follows obelixd's redirect to a presigned URL on the
// configured S3-compatible backend (R2/RustFS).
const bytes = await client.getObjectBuffer("video-123");
// or, for large files, stream it instead of buffering:
const res = await client.getObject("video-123");
await pipeline(Readable.fromWeb(res.body!), fs.createWriteStream("out.mp4"));

// Or, if some other tool just needs a URL rather than the bytes (e.g.
// handing a video to ffmpeg/ffprobe, which can read a URL directly).
const url = await client.getObjectUrl("video-123");

await client.deleteObject("video-123");
```

### Large uploads: presigned path

For uploads too large or too frequent to stream through obelixd itself, use
the presigned path - PUT goes straight to the backend (R2 or other
S3-compatible store), obelixd only issues the URL and later verifies what
actually landed there. If the configured backend or request ever can't be
presigned (`uploadViaPresign` detects a `501`/`413` response),
it transparently falls back to a streaming upload instead - the call below
works the same way either way, without your code needing to know or care:

```ts
import { createReadStream } from "node:fs";
import { statSync } from "node:fs";

const { hash } = await client.uploadViaPresign(
  "video-456",
  createReadStream("/tmp/big-upload.mp4"),
  { size: statSync("/tmp/big-upload.mp4").size, contentType: "video/mp4" },
);
```

This drives the whole flow in one call: presign, PUT to the backend,
finalize with the real SHA-256 of what was actually sent (computed while
streaming, never buffered twice), then poll `getUploadStatus` until the
async verifier reaches `verified` or `failed`. If your bytes are already in
memory, pass a `Buffer`/`Uint8Array` instead and omit `size` - it's
computed for you.

Prefer `putObject` unless you have a specific reason not to - it has no
verification lag (the object is downloadable immediately) and no extra
round trips.

### Errors

```ts
import { ObelixError, ObelixNotFoundError } from "@vanishedbydefa/obelix-client";

try {
  await client.getObjectBuffer("nope");
} catch (err) {
  if (err instanceof ObelixNotFoundError) {
    // doesn't exist, or belongs to another namespace - deliberately
    // indistinguishable server-side, so a caller can never probe for the
    // existence of another namespace's object
  } else if (err instanceof ObelixError) {
    console.error(err.status, err.message, err.requestId);
  }
}
```

`ObelixVerificationFailedError` / `ObelixVerificationTimeoutError` are
thrown by `uploadViaPresign` specifically - see its jsdoc.

## What this SDK does NOT do

- **Retries/backoff.** obelixd's uploads are content-addressed - the same
  bytes always hash to the same object, so a `putObject` call is safe to
  retry yourself on failure without risking a duplicate. This SDK doesn't
  retry automatically, to keep behavior predictable and avoid hiding a real
  outage behind silent retries.
- **Namespace selection.** Your namespace is whatever CN your client
  certificate carries (issued via `scripts/pki/issue-cert.sh --cn <namespace>
  --usage client`) - there's no parameter for it, by design: a caller's
  identity comes only from its verified client certificate, never from
  anything it claims about itself in a request.
- **Connection pool tuning / HTTP/2 / custom proxies.** The one `undici`
  `Agent` created per `ObelixClient` uses undici's defaults beyond the mTLS
  connect options. Construct your own `undici.Agent` and adapt `client.ts`
  if you need more control - deliberately not parameterized until an actual
  caller needs it, rather than guessing at knobs nobody's asked for yet.

## Testing this SDK itself

`examples/smoke-test.ts` is a manual end-to-end check against a running
dev stack (`../../deploy/docker-compose.yml`), not part of the build. It
exercises every method against real obelixd/Postgres/RustFS containers:
streaming upload + dedup, download, delete, both presigned-upload paths
(buffer and streamed-while-hashed), a wrong-hash-claim rejection, and a
plain 404. Run it after bringing that stack up and migrating:

```sh
cp ../../deploy/.env.example ../../deploy/.env
PG_PASS=$(openssl rand -hex 24); RUSTFS_PASS=$(openssl rand -hex 24)
sed -i "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$PG_PASS/" ../../deploy/.env
sed -i "s#^OBELIX_POSTGRES_DSN=.*#OBELIX_POSTGRES_DSN=postgres://obelix:$PG_PASS@postgres:5432/obelix?sslmode=disable#" ../../deploy/.env
sed -i "s/^RUSTFS_ROOT_USER=.*/RUSTFS_ROOT_USER=obelix/" ../../deploy/.env
sed -i "s/^RUSTFS_ROOT_PASSWORD=.*/RUSTFS_ROOT_PASSWORD=$RUSTFS_PASS/" ../../deploy/.env

# docker-compose.expose.yml publishes both obelixd's and RustFS's ports to
# localhost - the smoke test runs from the host, so it needs both.
docker compose -f ../../deploy/docker-compose.yml -f ../../deploy/docker-compose.expose.yml --env-file ../../deploy/.env up -d --build
docker compose -f ../../deploy/docker-compose.yml --env-file ../../deploy/.env run --rm obelixd migrate
docker compose -f ../../deploy/docker-compose.yml --env-file ../../deploy/.env restart obelixd

OBELIX_SMOKE_TEST_RUSTFS_HOST=127.0.0.1 npx tsx examples/smoke-test.ts
```

`OBELIX_SMOKE_TEST_RUSTFS_HOST` works around RustFS's presigned URLs
pointing at the internal Docker hostname `rustfs`, which doesn't resolve
from the host even with its port published (see the comment at the top of
the script - it's a test-harness-only shim, not something the shipped SDK
needs, since real R2 presigned URLs use a real public hostname).
