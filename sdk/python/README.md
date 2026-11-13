# obelix-client (Python)

Thin async Python client for obelixd's `/v1` API — a port of `sdk/typescript`
for services whose caller is Python rather than TypeScript. Handles mTLS,
JSON (de)serialization, and both upload paths, so a calling service never
hand-rolls HTTP+mTLS+JSON against obelixd directly.

Zero-config beyond your mTLS identity: one dependency (`httpx`), no other
runtime dependencies.

## Install

Not published to PyPI. Until/unless that changes, pick whichever fits your
setup:

- **Sibling checkout** (editable install, picks up local edits without
  reinstalling): `pip install -e ../obelix/sdk/python`, or in
  `requirements.txt`: `-e ../../obelix/sdk/python`.
- **Separate repo, no local checkout**: pip can install straight from
  GitHub —
  `pip install "git+https://github.com/vanishedbydefa/obelix.git#subdirectory=sdk/python"`
  (add `@<ref>` before the `#` to pin a branch/tag/commit). No extra
  registry setup needed.

```sh
cd sdk/python
pip install -e .
```

## Quickstart

```python
import asyncio
from obelix_client import ObelixClient

async def main():
    client = ObelixClient(
        base_url="https://obelixd:8443",  # same Docker network alias, or the host's private address - see ../../deploy/PRODUCTION.md §3
        cert_file="/secrets/fileshare.crt",
        key_file="/secrets/fileshare.key",
        ca_file="/secrets/ca.crt",  # validates obelixd's own server cert
    )

    # Small/medium uploads: streams straight through obelixd, which hashes
    # the bytes itself as they pass through - trustworthy by construction,
    # no separate verification step.
    result = await client.put_object("video-123", file_bytes, content_type="video/mp4")
    print(result.hash, result.dedup)

    # Download - works the same way regardless of which storage backend the
    # server is configured with: follows obelixd's redirect to a presigned
    # URL for an S3-compatible backend, or reads the bytes obelixd streams
    # itself for a local-disk backend.
    data = await client.get_object_bytes("video-123")
    # or, for large files, stream it instead of buffering:
    async for chunk in client.get_object_stream("video-123"):
        out_file.write(chunk)

    # Or, if some other tool just needs a URL rather than the bytes (e.g.
    # handing a video to ffmpeg/ffprobe, which can read a URL directly).
    # Only meaningful for an S3-compatible backend - raises for local disk,
    # which has no separate object store to hand out a standalone URL for;
    # use get_object_bytes/get_object_stream instead if you need to support
    # both.
    url = await client.get_object_url("video-123")

    await client.delete_object("video-123")
    await client.aclose()

asyncio.run(main())
```

`ObelixClient` also works as an async context manager (`async with
ObelixClient(...) as client:`), which calls `aclose()` for you.

### Large uploads: presigned path

For uploads too large or too frequent to stream through obelixd itself, use
the presigned path — PUT goes straight to the backend (R2 or other
S3-compatible store), obelixd only issues the URL and later verifies what
actually landed there. A local-disk-backed deployment has no separate object
store to presign a URL to, so `upload_via_presign` detects that case (the
server responds `501 Not Implemented`) and transparently falls back to a
streaming upload instead — the call below works the same way either way,
without your code needing to know which backend the server is configured
with:

```python
from pathlib import Path

result = await client.upload_via_presign(
    "video-456",
    Path("/tmp/big-upload.mp4"),
    content_type="video/mp4",
)
print(result["hash"])
```

This drives the whole flow in one call: presign, PUT to the backend,
finalize with the real SHA-256 of what was actually sent (computed while
streaming, never buffered twice), then poll `get_upload_status` until the
async verifier reaches `verified` or `failed`. Pass a `Path` (streamed off
disk in a background thread so it never blocks the event loop), raw
`bytes`, or your own async iterator of `bytes` (in which case pass `size=`
explicitly — the server needs it up front for its quota check).

Prefer `put_object` unless you have a specific reason not to — it has no
verification lag (the object is downloadable immediately) and no extra
round trips.

### Errors

```python
from obelix_client import ObelixError, ObelixNotFoundError

try:
    await client.get_object_bytes("nope")
except ObelixNotFoundError:
    # doesn't exist, or belongs to another namespace - deliberately
    # indistinguishable server-side, so a caller can never probe for the
    # existence of another namespace's object
    ...
except ObelixError as exc:
    print(exc.status_code, exc, exc.request_id)
```

Every `ObelixError` message ends in `(request_id=...)` when obelixd sent
one — the server deliberately answers its own failures with an opaque
`internal error` body, so that ID is the only way to find the matching
line (with the real cause) in obelixd's log. Grep for it there.

A connection that fails outright (refused, reset, TLS error) is also an
`ObelixError`, with status 503; a timeout is one with status 504 — a
caller only ever has to catch one exception type for "talking to obelixd
failed".

`ObelixVerificationFailedError` / `ObelixVerificationTimeoutError` are
raised by `upload_via_presign` specifically — see its docstring.

### Upload retries

The one place the SDK retries on its own is the upload of the object
bytes themselves — `put_object`'s PUT through obelixd, and the PUT to the
backend inside `upload_via_presign` — because that's the call where a
failure costs the most to repeat by hand (minutes of transfer for a large
video). A 500/502/503/504 or a transport failure gets `upload_retries`
extra attempts (default 2, with 2s/4s/... backoff; pass `upload_retries=0`
to turn it off). 4xx responses are never retried, and neither is a body
given as an arbitrary async iterator, since it can only be read once —
pass `bytes` or a `Path` to make an upload retryable.

## What this SDK does NOT do

Same list as `sdk/typescript` — see that README for the full rationale
behind each:

- **Retries/backoff for anything other than the upload PUTs above.**
  obelixd's operations are idempotent, so any call is safe to retry
  yourself on failure.
- **Namespace selection.** Comes only from your client certificate's CN,
  never a constructor parameter.
- **Connection pool tuning / HTTP/2 / custom proxies.** Uses `httpx`'s
  defaults beyond the mTLS `ssl.SSLContext`. Construct your own
  `httpx.AsyncClient` and adapt `client.py` if you need more control.

## Testing this SDK itself

`tests/` holds unit tests that run against an `httpx.MockTransport` — no
obelixd, no certificates — covering the failure-path behavior above
(request IDs in messages, upload retries, transport errors, the
presign-to-streaming fallback):

```sh
cd sdk/python
pip install -e ".[dev]"
python -m pytest
```

`examples/smoke_test.py` is a manual end-to-end check against a running dev
stack (`../../deploy/docker-compose.yml`), not part of any build. It
exercises every method against real obelixd/Postgres/RustFS containers:
streaming upload + dedup, download, delete, both presigned-upload paths
(bytes and streamed-from-disk-while-hashed), a wrong-hash-claim rejection,
and a plain 404 — the same scenarios as the TS SDK's own smoke test, so
either one failing while the other passes points at a Python-specific (or
TS-specific) bug rather than a server-side one.

Run it after bringing the dev stack up and migrating (see the root
[`README.md`](../../README.md)'s Quick start), from inside `obelix-net` so
the backend's Docker-network hostname resolves — see the comment at the top
of `examples/smoke_test.py` for exact invocations, including one that needs
no local Python install at all (runs `pip install httpx` inside a throwaway
`python:3.12-slim` container on the network).
