# Obelix — Storage Handler (Design Document)

**Status:** Concept / Outline · **Codename:** Obelix (internal) · **Language:** Go · **Object storage:** Cloudflare R2 · **Target shape:** stateless, horizontally scalable, reusable service

This document describes the behavior, structure, features, and security of a
central storage handler (internally **Obelix** — it hauls heavy, uniform
blocks and delivers them) that deduplicates and manages the data of several
independent callers. It is deliberately designed to be **generic**, so it can
be reused without modification in future setups. It's the foundation for the
later implementation — code isn't pinned down here yet.

---

## 1. Goal

Several services (a file-sharing app, a video-streaming app, a Discord bot,
more in the future) store large amounts of binary data, mostly video.
Without a shared layer, the same content ends up stored multiple times —
e.g. when two users upload the same video, or the same clip shows up in two
services.

The handler solves this with the following goals:

- **Deduplication:** identical content is physically stored only once.
- **Unified management:** a single place decides *where* and *how* data lives.
- **Independent services:** each service stays functionally self-contained and only knows the handler's API.
- **Swappable backend:** data can live on local disk or in a remote object store — invisible to the service.
- **Scalable & distributable from day one:** multiple handler instances, load balancing, no single point of bottleneck in the data path.
- **Reusable & multi-tenant:** nothing about specific callers is hardwired — the core only knows bytes, callers are opaque namespaces. New setups plug in via configuration.
- **Secure:** access control, integrity, and correct behavior under concurrency.

### 1.1 Design principles (generic & reusable)

Reusability doesn't come from extra features, but from assumptions that are
deliberately *not* built in. Guardrails:

- **Opaque namespaces instead of services.** The handler treats every caller
  as an opaque `namespace` value; no caller gets special treatment. A new
  setup simply defines new namespaces — no code change needed.
- **The core only knows bytes.** Hash, size, content type — nothing more. No
  domain logic (video, transcoding, thumbnails, playlists) lives in the
  handler; that belongs in the calling service. This keeps it equally usable
  for images, backups, or documents.
- **Setup-specific things are configuration, not code.** Backends including
  credentials, placement rules, auth mode, DB connection, GC schedule, quotas
  — all via config. R2 is then just *one* configured S3 backend, not
  hardwired.
- **Interfaces instead of speculation.** Clean interfaces (`Backend`,
  placement, metadata store, auth); behind them only what's needed right now.
  No plugin zoo built on spec — maximum genericity would only bloat and slow
  things down.
- **Zero-config default, progressive complexity.** Without configuration it
  runs minimally (local backend, no auth, no GC); features get switched on
  incrementally via config.
- **Stable API contract (`/v1`) + a thin client SDK.** Foreign services dock
  onto the versioned API without knowing internals; a small client SDK makes
  integration trivial. (Implemented in TypeScript, not Go -
  `sdk/typescript/` - because the actual callers are TypeScript.)
- **Observability built in.** Prometheus metrics, structured logs, health
  endpoints as standard — fits into *any* monitoring stack, not just one
  particular one.

---

## 2. Core principle: Content-Addressable Storage (CAS)

The core idea is to address content not by filename, but by its
**cryptographic hash** (SHA-256). Three properties follow for free:

- **Deduplication** — identical content produces the same hash and therefore
  the same storage location. The second upload of the same video is
  automatically a no-op.
- **Integrity** — on read, the hash can be recomputed and compared; silent
  corruption or tampering is caught immediately.
- **Idempotency** — repeatedly writing the same content has no side effect.
  This makes retries over a network uncritical and is the basis for safe
  distribution.

Blobs are **immutable**: once written, never changed. A change produces a
new blob under a new hash.

---

## 3. Architecture / Structure

Two cleanly separated layers of responsibility:

```
   Service 1        Service 2        Service N
  (own DB)         (own DB)         (own DB)
       \               |               /
        \              |              /            HTTP API (auth)
         \             |             /
        ┌──────────────────────────────┐
        │      Handler (stateless)      │   ← N instances behind a load balancer
        │  API · Placement · Reference  │
        │        & GC logic             │
        └──────────────────────────────┘
              |                    |
       ┌─────────────┐     ┌───────────────────┐
       │ Registry DB │     │  Backends          │
       │ (Postgres)  │     │  local · S3/MinIO  │
       │ blobs, refs │     │  (blob bytes)      │
       └─────────────┘     └───────────────────┘
```

**Service DBs (each service owns its own).** They know the business domain:
which user has which file, title, permissions, upload date. The only link to
the handler is a `blob_hash` column. The handler knows no users.

**Registry DB (owned by the handler).** Knows only the physical world: which
blobs exist, where they live, and who references them. This separation lets
garbage collection work autonomously, without looking into the service DBs.

**Backends.** The actual bytes. Swappable behind a uniform interface: local
disk or an S3-compatible object store.

Why this is inherently distributable: the handler itself holds **no
relevant local state** — everything lives in the registry DB and the blob
store. That means any number of identical handler instances can sit behind a
load balancer. Because the hash alone determines where a blob lives, *any*
instance can answer *any* request.

---

## 4. Data model

### 4.1 Registry DB (handler)

```
blobs(
  hash        text primary key,     -- SHA-256, hex
  size        bigint not null,
  backend     text not null,        -- 's3' | ...
  location    text not null,        -- backend-specific locator (key/path)
  created_at  timestamptz not null default now()
)

refs(
  id          bigserial primary key,
  namespace   text not null,        -- opaque caller identifier, e.g. 'app-a', 'app-b'
  object_id   text not null,        -- the caller's own internal object ID
  blob_hash   text not null references blobs(hash),
  created_at  timestamptz not null default now(),
  unique(namespace, object_id)
)
-- Index on refs(blob_hash) for the "are there still references?" check
```

The `refs` table is the source of truth for usage: "a blob is in use" means
`EXISTS(SELECT 1 FROM refs WHERE blob_hash = X)`. Deliberately **no integer
counter** — one row per reference avoids lost updates under concurrency and
gives an audit log for free.

The `namespace` is deliberately **opaque**: the handler knows no concrete
services, only namespaces. New setups or additional callers arise purely
from new namespace values (issued via configuration), without any change to
the handler. The `unique(namespace, object_id)` constraint also makes
reference creation idempotent — a repeated upload of the same object doesn't
create a duplicate.

The `backend` + `location` columns are the key to backend swappability: a
`get(hash)` knows from these where to look, and blobs can be moved between
tiers by rewriting only these columns.

### 4.2 Caller DB (example namespace "app-a")

```
files(
  id          ...,
  user_id     ...,
  title       ...,
  blob_hash   text not null,        -- link to the handler
  permissions ...,
  created_at  ...
)
```

---

## 5. Backend abstraction & placement

The handler defines *one* interface; every backend implements it:

```
Backend {
  Put(hash, reader, size)              // idempotent: if the key exists, no-op
  Get(hash) -> reader                  // fallback pass-through
  PresignGet(hash, ttl) -> (url, ok)   // direct data path; ok=false if impossible
  Delete(hash)
  Exists(hash) -> bool
}
```

Implementation: `S3Backend` (S3-compatible: R2 in production, self-hosted
MinIO for local development/testing) — no separate local-disk backend, to
avoid maintaining two storage paths.

**Placement policy.** For new blobs, the handler decides which backend to
write to — by size (small local, large remote), age (hot local, cold
remote), service, or cost. Because blobs are immutable, a background job can
later migrate them between tiers and only needs to adjust the
`backend`/`location` columns — without any service noticing.

**Note on distribution:** a local-disk backend would be tied to one node and
therefore not freely distributable — which is exactly why there isn't one:
the **object store is the single, canonical source**, and every obelixd
instance is stateless and freely horizontally scalable.

**Chosen object store: Cloudflare R2.** S3-compatible — `S3Backend` runs
unchanged, only the endpoint changes. R2 is distributed globally over
Cloudflare's edge and has **zero egress fees**; for bandwidth-heavy video
streaming that's the decisive advantage, because delivered bytes cost
nothing and go straight from the edge to the client anyway. R2 can
optionally later sit behind a custom domain with Cloudflare caching, so
frequently requested files get cached at the edge.

---

## 6. Core flows (behavior)

### 6.1 Upload

1. Authenticate the calling service.
2. Stream the body to a temporary location while computing SHA-256 along the way (never load it fully into RAM).
3. Once the hash is known → the placement policy picks the target backend.
4. `Exists(hash)`? If not: `Put` into the backend (atomic/idempotent).
5. In a DB transaction: `INSERT INTO blobs ... ON CONFLICT DO NOTHING` **and** `INSERT INTO refs`.
6. Response: `{ hash, dedup: true|false }`.

**Invariant:** a `refs` row never exists before the blob physically exists —
so no reference ever points into thin air.

**Asymmetry with reads:** upload is the *only* path where the bytes pass
through the handler — necessary so it can determine the hash. That's a
single, streamed pass-through (`service → handler → R2`), bounded by the
slower leg. If upload throughput ever becomes a concern, that goes away too,
via presigned PUT (see §7).

### 6.2 Download (via redirect)

1. Authenticate the service (the handler trusts that the service already checked user permissions).
2. Read `backend`/`location` from the registry.
3. If the backend can sign (S3): return a short-lived **signed URL**.
   Otherwise (local): set an `X-Accel-Redirect` header so the reverse proxy
   delivers the file directly.
4. The video bytes flow **directly from storage to the client** — bypassing the handler.

This keeps the handler in the **control path** (deciding *whether* and
*where*) without being in the **data path**. Instances therefore never
become a bandwidth bottleneck and scale independently of storage
throughput.

Only a **dataless control request** goes through the handler (a DB lookup +
signing, a few milliseconds); the actual bytes flow, e.g., from R2 directly
to the client. During **sequential streaming** (file 1, then 2, ...) exactly
one such minting request happens per file — and the URL for the next file
can be fetched ahead of time while the current one is playing, so no gap
appears. "Traveling over the network" for a read therefore means
`R2 → client`, not `R2 → handler → service → client`.

### 6.3 Delete

1. Authenticate the service.
2. `DELETE FROM refs WHERE namespace = ? AND object_id = ?`.
3. The blob itself remains until nothing references it anymore.

### 6.4 Garbage collection (singleton job)

1. Take a Postgres advisory lock, so only **one** GC run happens at a time.
2. Find blobs with 0 references **and** whose last reference was removed more than the grace period ago (e.g. 24h).
3. Per candidate: `SELECT ... FOR UPDATE` on the `blobs` row, recount references; if still 0 → delete from the backend, then delete the blob row; commit.

The upload path takes the **same** row lock when attaching a reference to an
existing blob. This serializes upload and GC over the blob row so they can't
interleave (see Security → Concurrency).

---

## 7. Scaling & distribution

Distributability comes from a handful of deliberate decisions:

- **Stateless handler instances.** No local state → any number of instances behind a load balancer.
- **Shared state only in Postgres + object store.** Both are designed for concurrent access by many clients.
- **Locking in the database, not the process.** `FOR UPDATE` and advisory locks work across all instances — precisely why an in-memory refcount was deliberately not chosen.
- **Content addressing makes requests location-independent and idempotent** — ideal for retries and at-least-once semantics in distributed systems.
- **Object store as the canonical, replicated source.** Local disk only as an optional tier.
- **GC as a coordinated single runner** (advisory lock or leader election), so runs don't overlap.
- **Data path via redirect** — storage throughput scales independently of handler compute load.

Optional scaling stage: **direct upload via presigned PUT.** For very large
files, the client uploads directly to the object store; the handler is only
notified of the hash afterward. This removes the data path from the handler
for uploads too — but requires the client to supply the hash, or for it to
be verified server-side.

---

## 8. Security

### 8.1 Authentication & authorization

- **Service ↔ handler:** over the network via **mTLS** or signed service tokens; the wire is always over **TLS**. If everything runs on the same private network, the handler port can stay internal.
- **Separation of roles:** the **user**-level permission check is done by the respective service (it has the DB for that). The handler only checks whether the **service** is authorized. That keeps the boundary clean.
- **No direct backend access by services.** Only the handler (or the reverse proxy, on redirect) ever touches storage.

### 8.2 Access to the data path

- **Signed URLs with expiry** (e.g. 15 min) for remote blobs — short-lived, unguessable capabilities.
- **Internal redirect** (`X-Accel-Redirect` / `X-Sendfile`) for local blobs, so delivery never bypasses the handler's own access checks.
- Hashes are practically unguessable at 256 bits; an endpoint is nonetheless never exposed publicly.

### 8.3 Concurrency (parallel use)

- **Duplicate uploads of the same new content:** uncritical, since the content is identical — atomic/idempotent writes produce exactly one blob, no locking needed.
- **Reference counting:** via the `refs` table instead of a counter → no lost updates.
- **GC race (the common case):** row lock (`FOR UPDATE`) plus grace period. If upload wins, GC sees the new reference and skips it; if GC wins, the upload's blob-existence check fails and it re-uploads (kept in temp storage until commit).

### 8.4 Integrity & confidentiality

- **Integrity check on read:** recompute the hash and compare — catches corruption/tampering.
- **Immutability:** blobs are never overwritten; that rules out a whole class of attacks.
- **Encryption** in transit (TLS) and at rest (from the backend, e.g. S3 SSE).
- **Secrets management** for backend credentials (never in code, via environment/vault instead).
- **Rate limiting & quotas** against abuse.
- **Audit log:** the `refs` table gives the origin and usage of every blob.

### 8.5 Known edge: dedup privacy

Deduplication can reveal that content already exists (an "instant" upload is
an existence oracle). As long as you're the only uploader, or content is
non-sensitive, this is irrelevant. If it ever becomes sensitive: scope dedup
per trust boundary, or use convergent encryption — deliberately kept as a
later option, not part of the first cut.

---

## 9. Feature overview

- Content-addressed, deduplicated storage (SHA-256).
- Uniform HTTP API: `put`, `get`, `delete`, metadata.
- Swappable backends (local, S3/MinIO) behind one interface.
- Placement policy + background tier migration.
- Cross-service reference tracking + grace-period GC.
- Redirect-based data path (signed URLs / `X-Accel-Redirect`) for large-scale video streaming.
- Stateless, horizontally scalable instances; DB-based locking.
- Idempotent, integrity-checked operations.
- Auth (mTLS/tokens), TLS, encryption, audit log.

---

## 10. Staged rollout

Recommendation: create value early, tackle expensive parts deliberately
later. Order:

1. **Phase 0 — dedup works.** MinIO + hash-as-key + a thin `put`/`get` API, one instance, no GC.
2. **Phase 1 — a real handler.** Registry DB, `refs`, `delete`, backend abstraction (local + S3), placement.
3. **Phase 2 — data path.** Signed URLs / internal redirect for streaming.
4. **Phase 3 — GC.** Grace period + `FOR UPDATE` locking, carefully tested.
5. **Phase 4 — distribution.** Multiple stateless instances, load balancer, mTLS/tokens, TLS, observability.
6. **Phase 5 — optional.** Presigned direct upload, chunk-level dedup, read replicas.

The entire core stays in the range of a few thousand lines; the effort is in
GC correctness (phase 3) and operational hardening (phase 4), not feature
volume.

---

## 11. Open decisions

- **Object store:** decided — **Cloudflare R2** (S3-compatible, zero egress, edge distribution).
- **Hashing:** server-side streaming (simpler) vs. client-side + presigned direct upload (scales better).
- **Dedup granularity:** whole files (simple, usually sufficient for video) vs. chunk-level (better overlap, more expensive).
- **Auth mechanism:** mTLS vs. signed tokens/JWT.
- **Dedup privacy:** global vs. per trust boundary; convergent encryption yes/no.

---

## 12. Decided architecture (implementation without MVP intermediate stages)

The implementation does **not** follow the staged phase model from §10 —
instead, the target shape is built directly, with security and stability
from the start. The open points from §11 are decided as follows:

- **Auth mechanism:** **mTLS.** The namespace is derived from the verified
  client certificate (CN), never taken from the request body/query — that
  turns namespace spoofing into a certificate problem, not an API-call
  problem.
- **Hashing/upload:** **both paths from the start.** Server-side, streaming
  hashing (the handler determines the hash itself, making it trustworthy by
  construction) *and* client-side direct upload via presigned PUT for large
  files.
- **Known security gap with presigned direct upload:** since the bytes never
  pass through the handler on a direct upload, it can't verify the hash
  itself. Cloudflare R2 doesn't reliably enforce full SHA-256 checksums on
  presigned uploads (only `Content-MD5`; `x-amz-checksum-sha256` is
  unreliable/a feature request). A client could therefore store arbitrary
  bytes under a false (someone else's) hash, poisoning dedup/downloads for
  other namespaces. Solution: direct uploads land at a **staging key**, get
  **re-hashed asynchronously** server-side, and only after confirmation
  (`status: pending -> verified`) get copied to the canonical hash key,
  becoming dedup-eligible and downloadable.
- **Dedup granularity:** **whole files**, not chunk-level. Chunk-level would
  require a different data model (manifests + two-tier reference counting)
  and structurally conflicts with the redirect-only download path (§6.2),
  which is central for video streaming. Remains a documented, later
  extension.
- **Dedup privacy:** unchanged from §8.5 — global, no convergent encryption
  in this implementation; kept as a later option in case content ever
  becomes cross-tenant sensitive.

Details on data-model extensions (`status`, `namespace_usage`,
`pending_uploads`), the API contract, backend interface, GC, and
verification flow: see the implementation plan.

---

*Next step: build the target shape from §12 as a running service based on
this document (`Backend` interface, `S3Backend`, registry schema,
upload/download handlers, mTLS, GC, observability).*
