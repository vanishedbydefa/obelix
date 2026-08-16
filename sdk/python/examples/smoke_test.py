"""
Manual end-to-end smoke test against a running dev stack
(deploy/docker-compose.yml). Not part of any build; mirrors
sdk/typescript/examples/smoke-test.ts scenario-for-scenario.

Unlike the TS version, this doesn't attempt a host-side DNS shim for the
backend's Docker-network hostname ("rustfs") - simplest to just run this
from inside obelix-net, the same way PRODUCTION.md's own curl verify step
does:

    docker run --rm --network obelix-net \
      -v "$(pwd)/../../../certs:/certs:ro" \
      -v "$(pwd)/..:/sdk:ro" \
      -w /sdk python:3.12-slim sh -c \
      "pip install -q httpx && OBELIX_BASE_URL=https://obelixd:8443 \
       OBELIX_CERTS_DIR=/certs python examples/smoke_test.py"

Or, from a machine already on obelix-net (any of this repo's own service
containers), just: python examples/smoke_test.py
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from obelix_client import ObelixClient, ObelixNotFoundError  # noqa: E402


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def assert_(cond: object, msg: str) -> None:
    if not cond:
        raise AssertionError(f"FAIL: {msg}")


async def main() -> None:
    base_url = os.environ.get("OBELIX_BASE_URL", "https://localhost:8443")
    certs_dir = Path(os.environ.get("OBELIX_CERTS_DIR", "../../certs"))

    client = ObelixClient(
        base_url=base_url,
        cert_file=str(certs_dir / "clients" / "fileshare.crt"),
        key_file=str(certs_dir / "clients" / "fileshare.key"),
        ca_file=str(certs_dir / "ca.crt"),
    )

    try:
        # 1. streaming PUT + dedup
        object_id = f"smoke-{uuid.uuid4()}"
        payload = f"hello from the python sdk smoke test - {uuid.uuid4()}".encode()
        put1 = await client.put_object(object_id, payload, content_type="text/plain")
        assert_(not put1.dedup, "first upload should not be a dedup")
        assert_(put1.hash == sha256_hex(payload), "returned hash should match sha256 of payload")
        print("OK  put_object (new content):", put1)

        object_id2 = f"smoke-{uuid.uuid4()}"
        put2 = await client.put_object(object_id2, payload)
        assert_(put2.dedup, "second upload of identical bytes should dedup")
        assert_(put2.hash == put1.hash, "dedup hash should match")
        print("OK  put_object (dedup):", put2)

        # 2. download + verify bytes round-trip
        downloaded = await client.get_object_bytes(object_id)
        assert_(downloaded == payload, "downloaded bytes should match uploaded bytes")
        print("OK  get_object_bytes round-trip")

        # 3. delete + 404 afterwards
        await client.delete_object(object_id)
        saw_not_found = False
        try:
            await client.get_object_bytes(object_id)
        except ObelixNotFoundError:
            saw_not_found = True
        assert_(saw_not_found, "object should 404 after delete")
        print("OK  delete_object + 404 after delete")

        # 4. presigned upload path (bytes)
        presign_object_id = f"smoke-presign-{uuid.uuid4()}"
        presign_payload = f"bytes uploaded directly to the backend, bypassing obelixd - {uuid.uuid4()}".encode()
        presign_result = await client.upload_via_presign(
            presign_object_id, presign_payload, content_type="text/plain",
            # the dev stack's gc.interval (deploy/config.rustfs.yaml) ticks the
            # async verifier once a minute - give it two full ticks of headroom.
            poll_timeout=90.0,
        )
        assert_(presign_result["hash"] == sha256_hex(presign_payload), "presigned upload hash should match sha256 of payload")
        presign_downloaded = await client.get_object_bytes(presign_object_id)
        assert_(presign_downloaded == presign_payload, "presigned-uploaded bytes should round-trip")
        print("OK  upload_via_presign (bytes) + download:", presign_result["hash"])

        # 5. presigned upload path (streamed from a file), proving the hash is
        # computed on the fly while piping through the request body.
        stream_payload = f"streamed bytes, hashed on the fly while uploading - {uuid.uuid4()}".encode()
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp.write(stream_payload)
            tmp_path = Path(tmp.name)
        try:
            stream_object_id = f"smoke-presign-stream-{uuid.uuid4()}"
            stream_result = await client.upload_via_presign(
                stream_object_id, tmp_path, content_type="application/octet-stream", poll_timeout=90.0,
            )
            assert_(stream_result["hash"] == sha256_hex(stream_payload), "streamed presigned upload hash should match sha256 of payload")
            stream_downloaded = await client.get_object_bytes(stream_object_id)
            assert_(stream_downloaded == stream_payload, "streamed presigned-uploaded bytes should round-trip")
            print("OK  upload_via_presign (stream) + download:", stream_result["hash"])
        finally:
            tmp_path.unlink(missing_ok=True)

        # 6. wrong-hash claim must fail verification, never become downloadable
        bad_object_id = f"smoke-bad-{uuid.uuid4()}"
        bad_payload = b"this is definitely not what will be claimed"
        presigned = await client.presign_upload(bad_object_id, len(bad_payload))
        import httpx
        async with httpx.AsyncClient() as backend:
            await backend.put(
                presigned.upload_url,
                headers={"content-length": str(len(bad_payload))},
                content=bad_payload,
            )
        await client.finalize_upload(presigned.upload_id, sha256_hex(b"not the actual content"))
        failed_as_expected = False
        deadline = time.monotonic() + 90.0
        while time.monotonic() < deadline:
            status = await client.get_upload_status(presigned.upload_id)
            if status.status == "failed":
                failed_as_expected = True
                break
            if status.status == "verified":
                break
            await asyncio.sleep(0.2)
        assert_(failed_as_expected, "a wrong hash claim must fail verification")
        never_downloadable = False
        try:
            await client.get_object_bytes(bad_object_id)
        except ObelixNotFoundError:
            never_downloadable = True
        assert_(never_downloadable, "an object claimed under a false hash must never become downloadable")
        print("OK  wrong-hash claim rejected, object never downloadable")

        # 7. 404 on an object that never existed
        genuinely_missing = False
        try:
            await client.get_object_bytes(f"smoke-never-existed-{uuid.uuid4()}")
        except ObelixNotFoundError:
            genuinely_missing = True
        assert_(genuinely_missing, "a never-created object should 404")
        print("OK  404 for object that never existed")

        print("\nAll smoke tests passed.")
    finally:
        await client.aclose()


if __name__ == "__main__":
    asyncio.run(main())
