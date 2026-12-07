"""Unit tests for the Python SDK against an httpx MockTransport - no obelixd,
no certificates. Covers the behavior a calling service relies on when
things go wrong: request IDs in error text, retries of the big upload
PUTs, and transport failures surfacing as ObelixError."""

from __future__ import annotations

import asyncio
from pathlib import Path

import httpx
import pytest

from obelix_client import ObelixClient, ObelixError, ObelixNotFoundError
from obelix_client import client as client_module


@pytest.fixture(autouse=True)
def no_backoff(monkeypatch):
    monkeypatch.setattr(client_module, "_backoff_seconds", lambda attempt: 0.0)


def make_client(handler, **kwargs) -> ObelixClient:
    return ObelixClient(
        base_url="https://obelixd:8443",
        cert_file="unused.crt", key_file="unused.key", ca_file="unused-ca.crt",
        transport=httpx.MockTransport(handler), **kwargs,
    )


def ok_put(hash_hex: str = "ab" * 32) -> httpx.Response:
    return httpx.Response(200, json={"hash": hash_hex, "size": 5, "dedup": False})


@pytest.mark.asyncio
async def test_error_message_carries_request_id():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"error": "internal error"}, headers={"x-request-id": "req-123"})

    client = make_client(handler, upload_retries=0)
    with pytest.raises(ObelixError) as info:
        await client.put_object("obj", b"hello")
    assert info.value.status_code == 500
    assert info.value.request_id == "req-123"
    assert "req-123" in str(info.value)
    assert "internal error" in str(info.value)


@pytest.mark.asyncio
async def test_not_found_error_carries_request_id():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, json={"error": "object not found"}, headers={"x-request-id": "req-404"})

    client = make_client(handler)
    with pytest.raises(ObelixNotFoundError) as info:
        await client.delete_object("obj")
    assert "req-404" in str(info.value)


@pytest.mark.asyncio
async def test_put_object_retries_transient_5xx_then_succeeds():
    calls: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.read())
        if len(calls) < 3:
            return httpx.Response(500, json={"error": "internal error"})
        return ok_put()

    client = make_client(handler, upload_retries=2)
    result = await client.put_object("obj", b"hello")
    assert result.hash == "ab" * 32
    assert len(calls) == 3
    assert all(body == b"hello" for body in calls), "every attempt must resend the full body"


@pytest.mark.asyncio
async def test_put_object_retries_path_body_by_rereading_file(tmp_path: Path):
    src = tmp_path / "video.bin"
    src.write_bytes(b"x" * (3 * 1024 * 1024 + 17))
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(len(request.read()))
        if len(calls) == 1:
            return httpx.Response(503, json={"error": "backend unavailable"})
        return ok_put()

    client = make_client(handler, upload_retries=1)
    await client.put_object("obj", src)
    assert calls == [src.stat().st_size, src.stat().st_size]


@pytest.mark.asyncio
async def test_put_object_gives_up_after_retry_budget():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(502, json={"error": "bad gateway"})

    client = make_client(handler, upload_retries=2)
    with pytest.raises(ObelixError) as info:
        await client.put_object("obj", b"hello")
    assert info.value.status_code == 502
    assert calls == 3


@pytest.mark.asyncio
async def test_put_object_does_not_retry_4xx():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(413, json={"error": "too large"})

    client = make_client(handler, upload_retries=2)
    with pytest.raises(ObelixError) as info:
        await client.put_object("obj", b"hello")
    assert info.value.status_code == 413
    assert calls == 1


@pytest.mark.asyncio
async def test_put_object_does_not_retry_unreplayable_stream():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        request.read()
        return httpx.Response(500, json={"error": "internal error"})

    async def chunks():
        yield b"hel"
        yield b"lo"

    client = make_client(handler, upload_retries=2)
    with pytest.raises(ObelixError):
        await client.put_object("obj", chunks(), size=5)
    assert calls == 1


@pytest.mark.asyncio
async def test_put_object_stream_sends_content_length():
    seen: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("content-length"))
        request.read()
        return ok_put()

    async def chunks():
        yield b"hel"
        yield b"lo"

    client = make_client(handler)
    await client.put_object("obj", chunks(), size=5)
    assert seen == ["5"]


@pytest.mark.asyncio
async def test_put_object_stream_without_size_is_rejected_locally():
    async def chunks():
        yield b"x"

    client = make_client(lambda request: ok_put())
    with pytest.raises(ValueError):
        await client.put_object("obj", chunks())


@pytest.mark.asyncio
async def test_upload_via_presign_stream_fallback_passes_size():
    seen: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/presign-upload"):
            return httpx.Response(501, json={"error": "cannot presign"})
        seen.append(request.headers.get("content-length"))
        request.read()
        return ok_put()

    async def chunks():
        yield b"hello"

    client = make_client(handler)
    await client.upload_via_presign("obj", chunks(), size=5)
    assert seen == ["5"]


@pytest.mark.asyncio
async def test_upload_via_presign_retried_finalize_409_continues_polling():
    finalize_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal finalize_calls
        path = request.url.path
        if path.endswith("/presign-upload"):
            return httpx.Response(200, json={
                "upload_id": "11111111-1111-1111-1111-111111111111",
                "upload_url": "https://backend.example/staging/x",
                "expires_at": "2030-01-01T00:00:00Z",
            })
        if request.url.host == "backend.example":
            request.read()
            return httpx.Response(200)
        if path.endswith("/finalize"):
            finalize_calls += 1
            if finalize_calls == 1:
                raise httpx.ReadTimeout("server slow to answer")
            return httpx.Response(409, json={"error": "upload has already been finalized"})
        return httpx.Response(200, json={"status": "verified", "hash": "ab" * 32})

    client = make_client(handler)
    result = await client.upload_via_presign("obj", b"payload", poll_interval=0.0, poll_timeout=5.0)
    assert finalize_calls == 2
    assert "hash" in result


@pytest.mark.asyncio
async def test_put_object_retries_connection_errors():
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("connection refused")
        return ok_put()

    client = make_client(handler, upload_retries=1)
    await client.put_object("obj", b"hello")
    assert calls == 2


@pytest.mark.asyncio
async def test_transport_error_surfaces_as_obelix_error():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    client = make_client(handler)
    with pytest.raises(ObelixError) as info:
        await client.delete_object("obj")
    assert info.value.status_code == 503
    assert "ConnectError" in str(info.value)


@pytest.mark.asyncio
async def test_timeout_surfaces_as_504():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow")

    client = make_client(handler)
    with pytest.raises(ObelixError) as info:
        await client.delete_object("obj")
    assert info.value.status_code == 504


@pytest.mark.asyncio
async def test_upload_via_presign_retries_backend_put_and_rehashes():
    import hashlib

    payload = b"presigned payload"
    backend_puts: list[bytes] = []
    finalized: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/presign-upload"):
            return httpx.Response(200, json={
                "upload_id": "11111111-1111-1111-1111-111111111111",
                "upload_url": "https://backend.example/staging/x",
                "expires_at": "2030-01-01T00:00:00Z",
            })
        if request.url.host == "backend.example":
            backend_puts.append(request.read())
            if len(backend_puts) == 1:
                return httpx.Response(500, text="<Error>backend hiccup</Error>")
            return httpx.Response(200)
        if path.endswith("/finalize"):
            import json
            finalized.append(json.loads(request.read()))
            return httpx.Response(200, json={"status": "pending", "hash": finalized[-1]["hash"]})
        if path.startswith("/v1/uploads/"):
            return httpx.Response(200, json={"status": "verified", "hash": finalized[-1]["hash"]})
        return httpx.Response(404, json={"error": "unexpected route " + path})

    client = make_client(handler, upload_retries=1)
    result = await client.upload_via_presign("obj", payload, poll_timeout=5.0)
    assert len(backend_puts) == 2
    assert backend_puts == [payload, payload]
    assert result["hash"] == hashlib.sha256(payload).hexdigest()
    assert finalized[0]["hash"] == result["hash"]


@pytest.mark.asyncio
async def test_upload_via_presign_falls_back_to_put_object_on_413():
    routes: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        routes.append(f"{request.method} {request.url.path}")
        if request.url.path.endswith("/presign-upload"):
            return httpx.Response(413, json={"error": "too big for presign"})
        return ok_put()

    client = make_client(handler)
    result = await client.upload_via_presign("obj", b"hello")
    assert result == {"hash": "ab" * 32}
    assert routes == ["POST /v1/objects/obj/presign-upload", "PUT /v1/objects/obj"]
