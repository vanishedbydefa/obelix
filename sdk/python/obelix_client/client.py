"""
Thin async client for obelixd's /v1 API. Handles mTLS, JSON (de)serialization,
and both upload paths - streaming PUT through obelixd, and presign + PUT-to-
backend + finalize + poll for anything too big or frequent for that to scale.
Downloads and presigned uploads talk to the backend (R2/S3) directly, with no
client certificate, mirroring obelixd's own redirect-based design.

Mirrors sdk/typescript/src/client.ts - same methods, same semantics. See that
file's docstrings for the full rationale behind each design choice; this
port keeps them rather than re-deriving them.
"""

from __future__ import annotations

import asyncio
import hashlib
import ssl
from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx

from .errors import (
    ObelixError,
    ObelixNotFoundError,
    ObelixVerificationFailedError,
    ObelixVerificationTimeoutError,
)
from .types import FinalizeResult, PresignedUpload, PutObjectResult, UploadStatus

_DEFAULT_REQUEST_TIMEOUT = 30.0
_DEFAULT_POLL_INTERVAL = 0.25
_DEFAULT_POLL_TIMEOUT = 30.0
_UPLOAD_CHUNK_SIZE = 1024 * 1024  # 1 MiB, for streaming file uploads

# Upload retries: how many extra attempts a failed PUT of the object bytes
# gets (put_object, and upload_via_presign's PUT to the backend) before the
# error propagates. Only statuses that signal a server-side or transport
# hiccup qualify — 500 included, since obelixd answers "internal error" for
# a backend write that failed (e.g. the store behind it restarting), which
# a second attempt minutes later routinely survives. A 4xx is the caller's
# problem and never retried. Only a re-readable body (bytes / Path) can be
# retried at all; an arbitrary async iterator is consumed on the first try.
_DEFAULT_UPLOAD_RETRIES = 2
_RETRYABLE_STATUSES = frozenset({500, 502, 503, 504})
_RETRY_BACKOFF_SECONDS = 2.0
_RETRY_BACKOFF_MAX_SECONDS = 30.0

UploadData = bytes | Path | AsyncIterator[bytes]


def _encode_object_id(object_id: str) -> str:
    return quote(object_id, safe="")


def _is_rereadable(data: UploadData) -> bool:
    return isinstance(data, (bytes, Path))


def _backoff_seconds(attempt: int) -> float:
    """Delay before retry number `attempt` (1-based): 2s, 4s, 8s, ... capped."""
    return min(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)), _RETRY_BACKOFF_MAX_SECONDS)


class ObelixClient:
    """This service's namespace in Obelix is whatever CN its client
    certificate carries - never sent explicitly, never a constructor
    parameter (design.md §1.1/§12: namespace spoofing would require a
    mis-issued certificate, not just an API call)."""

    def __init__(
        self,
        base_url: str,
        cert_file: str,
        key_file: str,
        ca_file: str,
        request_timeout: float = _DEFAULT_REQUEST_TIMEOUT,
        backend_timeout: float | None = None,
        upload_retries: int = _DEFAULT_UPLOAD_RETRIES,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        """upload_retries: extra attempts for a failed upload of the object
        bytes (see _DEFAULT_UPLOAD_RETRIES); 0 disables retrying.

        transport: test hook only — an httpx transport (e.g. MockTransport)
        used for both internal clients in place of real mTLS connections;
        the cert/key/CA files are not read when it's given."""
        self._base_url = base_url.rstrip("/")
        self._request_timeout = request_timeout
        self._backend_timeout = backend_timeout
        self._upload_retries = max(0, int(upload_retries))

        if transport is not None:
            self._client = httpx.AsyncClient(base_url=self._base_url, timeout=request_timeout, transport=transport)
            self._backend_client = httpx.AsyncClient(timeout=backend_timeout, transport=transport)
            return

        # obelixd requires TLS 1.3 minimum (internal/auth.LoadServerTLSConfig).
        ssl_ctx = ssl.create_default_context(cafile=ca_file)
        ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        ssl_ctx.load_cert_chain(certfile=cert_file, keyfile=key_file)

        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            verify=ssl_ctx,
            timeout=request_timeout,
        )
        # No client cert — downloads/presigned uploads talk to the backend
        # (R2/RustFS) directly on the second hop, deliberately without mTLS,
        # mirroring obelixd's own redirect-based design.
        #
        # Deliberately NOT bound by request_timeout: that budget is sized for
        # the small mTLS metadata calls above (presign/finalize/status), but
        # this client also carries the actual object bytes (get_object_bytes/
        # get_object_stream/upload_via_presign's PUT) — a large video can take
        # far longer than a metadata call without anything being wrong.
        # Mirrors sdk/typescript/src/client.ts, where the equivalent raw
        # fetch() calls for this same hop carry no timeout at all unless the
        # caller supplies its own AbortSignal. backend_timeout defaults to
        # None (no timeout, matching that), but callers that want one back —
        # e.g. to fail fast on a truly hung connection — can still set it.
        self._backend_client = httpx.AsyncClient(timeout=backend_timeout)

    async def aclose(self) -> None:
        await self._client.aclose()
        await self._backend_client.aclose()

    async def __aenter__(self) -> ObelixClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()

    # ── Objects ──────────────────────────────────────────────────────────────

    async def put_object(
        self,
        object_id: str,
        data: UploadData,
        content_type: str | None = None,
        size: int | None = None,
    ) -> PutObjectResult:
        """Streams data straight through obelixd, which hashes it in transit
        and only ever tells you the truth about what it stored — no separate
        verification step needed, unlike upload_via_presign. Prefer this
        unless the upload is too large or too frequent to route through
        obelixd itself.

        size is required when data is a stream: obelixd rejects a body
        without a Content-Length (411), since it checks quota and free
        spool space before accepting the bytes.

        Unlike the other _request callers, this PUT carries the actual
        object bytes over the mTLS client — request_timeout (sized for
        small metadata round-trips) would cut off a large body well before
        it finishes. Uses backend_timeout's budget instead, same as the
        presigned-upload path's big PUT to the backend, just over a
        different transport hop."""
        if not _is_rereadable(data) and size is None:
            raise ValueError("size is required when data is a stream")
        attempts = 1 + (self._upload_retries if _is_rereadable(data) else 0)
        for attempt in range(1, attempts + 1):
            headers = {"content-type": content_type} if content_type else {}
            content, known_size = await self._prepare_body(data)
            headers["content-length"] = str(known_size if known_size is not None else size)

            try:
                res = await self._request(
                    "PUT", f"/v1/objects/{_encode_object_id(object_id)}", headers=headers, content=content,
                    timeout=self._backend_timeout,
                )
            except ObelixError as exc:
                # Transport failure or timeout, already mapped to 503/504
                # by _request — retryable like the same statuses from the
                # server, since the handler is idempotent (content-
                # addressed bytes, object_id ref is an upsert).
                if attempt < attempts and exc.status_code in _RETRYABLE_STATUSES:
                    await asyncio.sleep(_backoff_seconds(attempt))
                    continue
                raise
            if attempt < attempts and res.status_code in _RETRYABLE_STATUSES:
                await asyncio.sleep(_backoff_seconds(attempt))
                continue
            body = self._json(res)
            return PutObjectResult(hash=body["hash"], size=body["size"], dedup=body["dedup"])
        raise AssertionError("unreachable: put_object exhausted attempts without returning or raising")

    async def get_object_bytes(self, object_id: str) -> bytes:
        """Convenience wrapper for objects small enough to hold in memory at once."""
        res, location = await self._resolve_download(object_id)
        if location is None:
            return res.content
        download_res = await self._backend_client.get(location)
        if download_res.is_error:
            raise ObelixError(f"download from backend failed with status {download_res.status_code}", download_res.status_code)
        return download_res.content

    async def get_object_stream(self, object_id: str) -> AsyncIterator[bytes]:
        """Streams the object instead of buffering — for large files (video)."""
        res, location = await self._resolve_download(object_id)
        if location is None:
            async for chunk in res.aiter_bytes():
                yield chunk
            return
        async with self._backend_client.stream("GET", location) as download_res:
            if download_res.is_error:
                raise ObelixError(f"download from backend failed with status {download_res.status_code}", download_res.status_code)
            async for chunk in download_res.aiter_bytes():
                yield chunk

    async def get_object_url(self, object_id: str) -> str:
        """Returns the presigned download URL itself without fetching bytes —
        for handing to something else that reads a URL directly (e.g.
        ffmpeg/ffprobe). Throws if the backend has no standalone URL for this
        object (e.g. local-disk backend) — use get_object_bytes/stream
        instead if you need to support that case too."""
        res, location = await self._resolve_download(object_id)
        if location is None:
            raise ObelixError(
                "object has no standalone URL (backend has no presigned URL configured for it)",
                502, _request_id(res),
            )
        return location

    async def delete_object(self, object_id: str) -> None:
        """Removes the caller's reference. The underlying bytes are left
        alone — GC reclaims them once nothing references them anymore
        (design.md §7)."""
        res = await self._request("DELETE", f"/v1/objects/{_encode_object_id(object_id)}")
        if res.status_code == 404:
            raise ObelixNotFoundError(_request_id(res))
        if res.status_code != 204:
            raise self._to_error(res)

    # ── Presigned uploads ────────────────────────────────────────────────────

    async def presign_upload(
        self, object_id: str, size_bytes: int, content_type: str | None = None,
    ) -> PresignedUpload:
        """Mints a presigned PUT to a staging location. Usually called via
        upload_via_presign rather than directly."""
        res = await self._request(
            "POST", f"/v1/objects/{_encode_object_id(object_id)}/presign-upload",
            headers={"content-type": "application/json"},
            json={"size_bytes": size_bytes, "content_type": content_type},
        )
        body = self._json(res)
        return PresignedUpload(
            upload_id=body["upload_id"],
            upload_url=body["upload_url"],
            expires_at=datetime.fromisoformat(body["expires_at"]),
        )

    async def finalize_upload(self, upload_id: str, hash_hex: str) -> FinalizeResult:
        """Claims a hash for a completed presigned upload. Triggers async
        verification server-side — the object isn't downloadable until that
        finishes (design.md §12)."""
        res = await self._request(
            "POST", f"/v1/uploads/{quote(upload_id, safe='')}/finalize",
            headers={"content-type": "application/json"},
            json={"hash": hash_hex},
        )
        body = self._json(res)
        return FinalizeResult(status=body["status"], hash=body["hash"])

    async def get_upload_status(self, upload_id: str) -> UploadStatus:
        res = await self._request("GET", f"/v1/uploads/{quote(upload_id, safe='')}")
        if res.status_code == 404:
            raise ObelixNotFoundError(_request_id(res))
        body = self._json(res)
        return UploadStatus(status=body["status"], hash=body.get("hash"))

    async def upload_via_presign(
        self,
        object_id: str,
        data: UploadData,
        size: int | None = None,
        content_type: str | None = None,
        poll_interval: float = _DEFAULT_POLL_INTERVAL,
        poll_timeout: float = _DEFAULT_POLL_TIMEOUT,
    ) -> dict[str, str]:
        """Drives the full presigned-upload path in one call: presign, PUT the
        bytes straight to the backend, finalize with the real SHA-256 of what
        was sent, then poll until the async verifier reaches a terminal state.
        Raises ObelixVerificationFailedError if rejected, or
        ObelixVerificationTimeoutError if it never settles.

        Falls back to put_object (streaming through obelixd) on 501 (backend
        can't presign) or 413 (file bigger than the presign size cap) —
        callers don't need to know or care which case applies.
        """
        resolved_size = size
        if resolved_size is None:
            if isinstance(data, bytes):
                resolved_size = len(data)
            elif isinstance(data, Path):
                resolved_size = data.stat().st_size
            else:
                raise ValueError("size is required when data is a stream")

        try:
            presigned = await self.presign_upload(object_id, resolved_size, content_type)
        except ObelixError as exc:
            if exc.status_code in (501, 413):
                result = await self.put_object(object_id, data, content_type, size=resolved_size)
                return {"hash": result.hash}
            raise

        put_headers = {"content-length": str(resolved_size)}
        if content_type:
            put_headers["content-type"] = content_type

        # The PUT to the backend gets the same retry budget as put_object:
        # the presigned URL stays valid for the server's presign TTL, so a
        # second attempt within it is just another PUT to the same staging
        # key. The hash is recomputed per attempt — a half-sent first try
        # must not contaminate it.
        attempts = 1 + (self._upload_retries if _is_rereadable(data) else 0)
        for attempt in range(1, attempts + 1):
            hasher = hashlib.sha256()

            async def _hashing_body() -> AsyncIterator[bytes]:
                async for chunk in self._iter_body(data):
                    hasher.update(chunk)
                    yield chunk

            try:
                put_res = await self._backend_client.put(
                    presigned.upload_url, headers=put_headers, content=_hashing_body(),
                )
            except httpx.TransportError as exc:
                if attempt < attempts:
                    await asyncio.sleep(_backoff_seconds(attempt))
                    continue
                raise ObelixError(f"presigned PUT to backend failed: {exc}", 503) from exc
            if put_res.is_error:
                if attempt < attempts and put_res.status_code in _RETRYABLE_STATUSES:
                    await asyncio.sleep(_backoff_seconds(attempt))
                    continue
                raise ObelixError(f"presigned PUT failed with status {put_res.status_code}", put_res.status_code)
            break
        hash_hex = hasher.hexdigest()

        loop = asyncio.get_running_loop()
        deadline = loop.time() + poll_timeout

        finalize_retried = False
        while True:
            try:
                await self.finalize_upload(presigned.upload_id, hash_hex)
                break
            except ObelixError as exc:
                # A retried finalize answered 409: the timed-out attempt
                # did reach the server and finalized the upload. Polling
                # below reports how that ended.
                if finalize_retried and exc.status_code == 409:
                    break
                # Same rationale as the status-poll retry below: a busy
                # server can be slow to even ACK the finalize call (it's
                # the trigger for async verification, not a blocking wait
                # on it, but the mTLS round-trip itself can still stall
                # under load right after a multi-GB PUT). Retry on 504
                # instead of aborting an otherwise-healthy upload.
                if exc.status_code != 504:
                    raise
                finalize_retried = True
                if loop.time() >= deadline:
                    raise ObelixVerificationTimeoutError(presigned.upload_id) from exc
                await asyncio.sleep(poll_interval)

        while True:
            try:
                status = await self.get_upload_status(presigned.upload_id)
            except ObelixError as exc:
                # A single status check timing out (504, from _request's own
                # httpx.TimeoutException handling) shouldn't abort an
                # otherwise-healthy upload — the server can be genuinely
                # busy re-hashing a large object on modest hardware. Treat
                # it like "not verified yet" and keep polling until
                # poll_timeout's own deadline. Any other ObelixError (e.g.
                # 404 — the upload record itself is gone) is a real
                # problem, not a transient one, so it still propagates.
                if exc.status_code != 504:
                    raise
                if loop.time() >= deadline:
                    raise ObelixVerificationTimeoutError(presigned.upload_id) from exc
                await asyncio.sleep(poll_interval)
                continue
            if status.status == "verified":
                return {"hash": hash_hex}
            if status.status == "failed":
                raise ObelixVerificationFailedError(presigned.upload_id)
            if loop.time() >= deadline:
                raise ObelixVerificationTimeoutError(presigned.upload_id)
            await asyncio.sleep(poll_interval)

    # ── Internals ────────────────────────────────────────────────────────────

    async def _resolve_download(self, object_id: str) -> tuple[httpx.Response, str | None]:
        """GETs the object without following obelixd's redirect. Returns the
        response plus the presigned backend URL it redirects to, or None as
        the URL when obelixd answered with the bytes itself."""
        res = await self._request(
            "GET", f"/v1/objects/{_encode_object_id(object_id)}", follow_redirects=False,
        )
        if res.status_code == 404:
            raise ObelixNotFoundError(_request_id(res))
        if res.is_error:
            raise self._to_error(res)
        if res.status_code != 302:
            return res, None
        location = res.headers.get("location")
        if not location:
            raise ObelixError("redirect response had no Location header", 502, _request_id(res))
        return res, location

    async def _iter_body(self, data: UploadData) -> AsyncIterator[bytes]:
        if isinstance(data, bytes):
            yield data
        elif isinstance(data, Path):
            # Blocking file I/O offloaded to a thread so a large video read
            # doesn't stall the event loop for the whole process.
            f = await asyncio.to_thread(data.open, "rb")
            try:
                while chunk := await asyncio.to_thread(f.read, _UPLOAD_CHUNK_SIZE):
                    yield chunk
            finally:
                await asyncio.to_thread(f.close)
        else:
            async for chunk in data:
                yield chunk

    async def _prepare_body(self, data: UploadData) -> tuple[bytes | AsyncIterator[bytes], int | None]:
        """Returns (content, known_size). Only plain bytes are buffered as-is;
        a Path or async iterator is always streamed (size is known upfront
        for a Path via stat(), unknown for an arbitrary iterator)."""
        if isinstance(data, bytes):
            return data, len(data)
        if isinstance(data, Path):
            return self._iter_body(data), data.stat().st_size
        return self._iter_body(data), None

    async def _request(
        self,
        method: str,
        path: str,
        *,
        headers: dict[str, str] | None = None,
        content: Any = None,
        json: dict[str, Any] | None = None,
        follow_redirects: bool = True,
        timeout: float | None = None,
    ) -> httpx.Response:
        # timeout overrides request_timeout for this one call — needed for
        # put_object, which (unlike the other _request callers) carries the
        # actual object bytes over the same mTLS client and can't be bound
        # by the short budget sized for metadata round-trips. None means
        # "use the client's own default", not "no timeout" — omit the kwarg
        # entirely rather than passing None through to httpx, whose own
        # default for an unset override is a distinct sentinel.
        kwargs: dict[str, Any] = {"timeout": timeout} if timeout is not None else {}
        try:
            return await self._client.request(
                method, path, headers=headers, content=content, json=json,
                follow_redirects=follow_redirects, **kwargs,
            )
        except httpx.TimeoutException as exc:
            raise ObelixError("obelix request timed out", 504) from exc
        except httpx.TransportError as exc:
            # Connection refused/reset, TLS handshake failure, protocol
            # error mid-body, ... — obelixd never answered, so there's no
            # status to report; 503 is the closest honest summary, and it
            # keeps callers to one exception type for "talking to obelixd
            # failed" instead of a mix of ObelixError and raw httpx errors.
            raise ObelixError(f"obelix request failed: {exc.__class__.__name__}: {exc}", 503) from exc

    def _json(self, res: httpx.Response) -> dict[str, Any]:
        if res.is_error:
            raise self._to_error(res)
        return res.json()

    def _to_error(self, res: httpx.Response) -> ObelixError:
        message = f"obelix request failed with status {res.status_code}"
        try:
            body = res.json()
            if isinstance(body, dict) and body.get("error"):
                message = body["error"]
        except Exception:
            pass
        return ObelixError(message, res.status_code, _request_id(res))


def _request_id(res: httpx.Response) -> str | None:
    return res.headers.get("x-request-id")
