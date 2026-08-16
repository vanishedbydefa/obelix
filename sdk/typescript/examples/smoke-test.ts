// Manual end-to-end smoke test against a running dev stack
// (deploy/docker-compose.yml). Not part of the build; run with:
//   npx tsx examples/smoke-test.ts
import { readFileSync } from "node:fs";
import { createReadStream, writeFileSync, unlinkSync } from "node:fs";
import { randomUUID } from "node:crypto";
import dns from "node:dns";
import { Agent, setGlobalDispatcher } from "undici";

import { ObelixClient, ObelixNotFoundError, sha256Hex } from "../src/index.js";

// Test-only shim: the dev stack's presigned download/upload URLs point at
// RustFS by its Docker-network hostname ("rustfs"), which this script - run
// from the host - can't resolve, even though the port is published. Real
// R2 presigned URLs use a real public hostname, so this has no SDK-side
// equivalent; it only exists to make this script runnable from the host
// without editing the system hosts file. Harmless no-op for every other
// hostname (obelixd's own mTLS calls are unaffected - the SDK uses its own
// dispatcher, not the global one this patches).
if (process.env.OBELIX_SMOKE_TEST_RUSTFS_HOST) {
  const rustfsHost = process.env.OBELIX_SMOKE_TEST_RUSTFS_HOST;
  setGlobalDispatcher(
    new Agent({
      connect: {
        lookup: (hostname, options, callback) => {
          if (hostname === "rustfs") return dns.lookup(rustfsHost, options, callback);
          return dns.lookup(hostname, options, callback);
        },
      },
    }),
  );
}

// Override for running inside the same Docker network as the dev stack
// (deploy/docker-compose.yml), where obelixd/rustfs resolve by service name
// instead of localhost/published ports.
const baseUrl = process.env.OBELIX_BASE_URL ?? "https://localhost:8443";
const certsDir = process.env.OBELIX_CERTS_DIR ?? "../../certs";

function assert(cond: unknown, msg: string): asserts cond {
  if (!cond) {
    throw new Error(`FAIL: ${msg}`);
  }
}

async function main() {
  const client = new ObelixClient({
    baseUrl,
    cert: readFileSync(`${certsDir}/clients/fileshare.crt`),
    key: readFileSync(`${certsDir}/clients/fileshare.key`),
    ca: readFileSync(`${certsDir}/ca.crt`),
  });

  // 1. streaming PUT + dedup
  const objectId = `smoke-${randomUUID()}`;
  const payload = Buffer.from(`hello from the typescript sdk smoke test - ${randomUUID()}`);
  const put1 = await client.putObject(objectId, payload, { contentType: "text/plain" });
  assert(!put1.dedup, "first upload should not be a dedup");
  assert(put1.hash === sha256Hex(payload), "returned hash should match sha256 of payload");
  console.log("OK  putObject (new content):", put1);

  const objectId2 = `smoke-${randomUUID()}`;
  const put2 = await client.putObject(objectId2, payload);
  assert(put2.dedup, "second upload of identical bytes should dedup");
  assert(put2.hash === put1.hash, "dedup hash should match");
  console.log("OK  putObject (dedup):", put2);

  // 2. download + verify bytes round-trip
  const downloaded = await client.getObjectBuffer(objectId);
  assert(downloaded.equals(payload), "downloaded bytes should match uploaded bytes");
  console.log("OK  getObjectBuffer round-trip");

  // 3. delete + 404 afterwards
  await client.deleteObject(objectId);
  let sawNotFound = false;
  try {
    await client.getObjectBuffer(objectId);
  } catch (err) {
    sawNotFound = err instanceof ObelixNotFoundError;
  }
  assert(sawNotFound, "object should 404 after delete");
  console.log("OK  deleteObject + 404 after delete");

  // 4. presigned upload path (buffer)
  const presignObjectId = `smoke-presign-${randomUUID()}`;
  const presignPayload = Buffer.from(`bytes uploaded directly to the backend, bypassing obelixd - ${randomUUID()}`);
  const { hash: presignHash } = await client.uploadViaPresign(presignObjectId, presignPayload, {
    contentType: "text/plain",
    // the dev stack's gc.interval (deploy/config.rustfs.yaml) ticks the async
    // verifier once a minute - give it two full ticks of headroom.
    pollTimeoutMs: 90_000,
  });
  assert(presignHash === sha256Hex(presignPayload), "presigned upload hash should match sha256 of payload");
  const presignDownloaded = await client.getObjectBuffer(presignObjectId);
  assert(presignDownloaded.equals(presignPayload), "presigned-uploaded bytes should round-trip");
  console.log("OK  uploadViaPresign (buffer) + download:", presignHash);

  // 5. presigned upload path (stream), proving HashingTransform computes the
  // right hash while piping through the request body.
  const tmpPath = `${process.cwd()}/smoke-stream-payload.bin`;
  const streamPayload = Buffer.from(`streamed bytes, hashed on the fly while uploading - ${randomUUID()}`);
  writeFileSync(tmpPath, streamPayload);
  try {
    const streamObjectId = `smoke-presign-stream-${randomUUID()}`;
    const { hash: streamHash } = await client.uploadViaPresign(streamObjectId, createReadStream(tmpPath), {
      size: streamPayload.byteLength,
      contentType: "application/octet-stream",
      pollTimeoutMs: 90_000,
    });
    assert(streamHash === sha256Hex(streamPayload), "streamed presigned upload hash should match sha256 of payload");
    const streamDownloaded = await client.getObjectBuffer(streamObjectId);
    assert(streamDownloaded.equals(streamPayload), "streamed presigned-uploaded bytes should round-trip");
    console.log("OK  uploadViaPresign (stream) + download:", streamHash);
  } finally {
    unlinkSync(tmpPath);
  }

  // 6. wrong-hash claim must fail verification, never become downloadable
  const badObjectId = `smoke-bad-${randomUUID()}`;
  const badPayload = Buffer.from("this is definitely not what will be claimed");
  const presigned = await client.presignUpload(badObjectId, badPayload.byteLength);
  await fetch(presigned.uploadUrl, {
    method: "PUT",
    headers: { "content-length": String(badPayload.byteLength) },
    body: badPayload,
  });
  await client.finalizeUpload(presigned.uploadId, sha256Hex(Buffer.from("not the actual content")));
  let failedAsExpected = false;
  const deadline = Date.now() + 90_000;
  while (Date.now() < deadline) {
    const status = await client.getUploadStatus(presigned.uploadId);
    if (status.status === "failed") {
      failedAsExpected = true;
      break;
    }
    if (status.status === "verified") break;
    await new Promise((r) => setTimeout(r, 200));
  }
  assert(failedAsExpected, "a wrong hash claim must fail verification");
  let neverDownloadable = false;
  try {
    await client.getObjectBuffer(badObjectId);
  } catch (err) {
    neverDownloadable = err instanceof ObelixNotFoundError;
  }
  assert(neverDownloadable, "an object claimed under a false hash must never become downloadable");
  console.log("OK  wrong-hash claim rejected, object never downloadable");

  // 7. 404 on an object that never existed
  let genuinelyMissing = false;
  try {
    await client.getObjectBuffer(`smoke-never-existed-${randomUUID()}`);
  } catch (err) {
    genuinelyMissing = err instanceof ObelixNotFoundError;
  }
  assert(genuinelyMissing, "a never-created object should 404");
  console.log("OK  404 for object that never existed");

  console.log("\nAll smoke tests passed.");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
