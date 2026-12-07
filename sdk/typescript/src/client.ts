import { Readable } from "node:stream";
import { setTimeout as delay } from "node:timers/promises";
import { Agent, fetch as undiciFetch, type Dispatcher } from "undici";

import {
  ObelixError,
  ObelixNotFoundError,
  ObelixVerificationFailedError,
  ObelixVerificationTimeoutError,
} from "./errors.js";
import { HashingTransform, sha256Hex } from "./hash.js";
import type { FinalizeResult, PresignedUpload, PutObjectResult, UploadStatus } from "./types.js";

export interface ObelixClientOptions {
  /** e.g. "https://obelixd:8443" on the shared Docker network, or the host's private address from another machine - see PRODUCTION.md's "Connecting client services" section. */
  baseUrl: string;
  /** This service's client certificate (PEM). Its Subject CN becomes the namespace obelixd sees for every request - never sent explicitly (design.md §1.1/§12). */
  cert: string | Buffer;
  key: string | Buffer;
  /** The CA that issued obelixd's own server certificate, so its identity is verified rather than trusted blindly. */
  ca: string | Buffer;
  /** Default per-request timeout, used only for calls that don't pass their own AbortSignal. Default 30s. */
  requestTimeoutMs?: number;
}

export interface RequestOptions {
  signal?: AbortSignal;
}

export interface PutObjectOptions extends RequestOptions {
  contentType?: string;
  /** Required when data is a stream - obelixd rejects a body without a Content-Length (411). Ignored for Buffer/Uint8Array (computed from its length). */
  size?: number;
}

export interface UploadViaPresignOptions extends RequestOptions {
  contentType?: string;
  /** Required when data is a stream - the server needs the size up front for its quota check and the presigned PUT needs a Content-Length. Ignored for Buffer/Uint8Array (computed from its length). */
  size?: number;
  pollIntervalMs?: number;
  pollTimeoutMs?: number;
}

const DEFAULT_POLL_INTERVAL_MS = 250;
const DEFAULT_POLL_TIMEOUT_MS = 30_000;

/**
 * Thin client for obelixd's /v1 API. Handles mTLS, JSON (de)serialization,
 * and both upload paths - streaming PUT through obelixd, and
 * presign+PUT-to-backend+finalize+poll for anything too big or frequent for
 * that to scale. Downloads and presigned uploads talk to the backend (R2/S3)
 * directly, with no client certificate, mirroring obelixd's own
 * redirect-based design.
 */
export class ObelixClient {
  private readonly baseUrl: string;
  private readonly dispatcher: Dispatcher;
  private readonly requestTimeoutMs: number;

  constructor(opts: ObelixClientOptions) {
    this.baseUrl = opts.baseUrl.replace(/\/+$/, "");
    this.requestTimeoutMs = opts.requestTimeoutMs ?? 30_000;
    this.dispatcher = new Agent({
      connect: {
        cert: opts.cert,
        key: opts.key,
        ca: opts.ca,
        // obelixd requires TLS 1.3 minimum (internal/auth.LoadServerTLSConfig).
        minVersion: "TLSv1.3",
      },
    });
  }

  /**
   * Streams data straight through obelixd, which hashes it in transit and
   * only ever tells you the truth about what it stored - no separate
   * verification step needed, unlike uploadViaPresign. Prefer this unless
   * the upload is too large or too frequent to route through obelixd itself.
   *
   * Not bound by requestTimeoutMs (sized for small metadata calls): this
   * request carries the object bytes. Pass opts.signal to bound it.
   */
  async putObject(
    objectId: string,
    data: Buffer | Uint8Array | Readable,
    opts: PutObjectOptions = {},
  ): Promise<PutObjectResult> {
    const headers: Record<string, string> = {};
    if (opts.contentType) headers["content-type"] = opts.contentType;

    let body: Uint8Array | ReadableStream;
    let duplex: "half" | undefined;
    if (data instanceof Readable) {
      if (opts.size === undefined) {
        throw new ObelixError("opts.size is required when data is a stream", 400);
      }
      headers["content-length"] = String(opts.size);
      body = Readable.toWeb(data) as unknown as ReadableStream;
      duplex = "half";
    } else {
      headers["content-length"] = String(data.byteLength);
      body = data;
    }

    const res = await this.request(
      `/v1/objects/${encodeObjectId(objectId)}`,
      { method: "PUT", headers, body, duplex },
      opts.signal,
      false,
    );
    return this.json<PutObjectResult>(res);
  }

  /**
   * Resolves the object's download location and fetches it: follows
   * obelixd's 302 redirect to a presigned URL on the configured
   * S3-compatible backend, deliberately with no client certificate on the
   * second hop (the S3 backend doesn't need one). Returns the raw fetch
   * Response so large objects (e.g. video) can be streamed via `.body`
   * instead of buffered - see getObjectBuffer for the simple case.
   */
  async getObject(objectId: string, opts: RequestOptions = {}): Promise<Response> {
    const { res, location } = await this.resolveDownload(objectId, opts.signal);
    // No redirect target: the backend couldn't presign this request, so
    // obelixd streamed the bytes itself and this response already has a
    // real body - just hand it back as-is.
    if (location === undefined) return res;

    const downloadRes = await fetch(location, opts.signal ? { signal: opts.signal } : {});
    if (!downloadRes.ok) {
      throw new ObelixError(`download from backend failed with status ${downloadRes.status}`, downloadRes.status);
    }
    return downloadRes;
  }

  /** Convenience wrapper around getObject for objects small enough to hold in memory at once. */
  async getObjectBuffer(objectId: string, opts: RequestOptions = {}): Promise<Buffer> {
    const res = await this.getObject(objectId, opts);
    return Buffer.from(await res.arrayBuffer());
  }

  /**
   * Resolves the object's download location and returns the presigned URL
   * itself, without fetching the bytes - for callers that just need a URL
   * to hand to something else (e.g. ffmpeg/ffprobe reading a video by URL)
   * rather than the content. Throws only if the backend truly has no way to
   * produce a standalone URL for this request - use getObject/
   * getObjectBuffer instead if you need to support that case too.
   */
  async getObjectUrl(objectId: string, opts: RequestOptions = {}): Promise<string> {
    const { res, location } = await this.resolveDownload(objectId, opts.signal);
    if (location === undefined) {
      throw new ObelixError(
        "object has no standalone URL (backend has no presigned URL configured for it)",
        502,
        requestId(res),
      );
    }
    return location;
  }

  /** Removes the caller's reference. The underlying bytes are left alone - GC reclaims them once nothing references them anymore (design.md §7). */
  async deleteObject(objectId: string, opts: RequestOptions = {}): Promise<void> {
    const res = await this.request(`/v1/objects/${encodeObjectId(objectId)}`, { method: "DELETE" }, opts.signal);
    if (res.status === 404) throw new ObelixNotFoundError(requestId(res));
    if (res.status !== 204) throw await this.toError(res);
  }

  /** Mints a presigned PUT to a staging location. Usually called via uploadViaPresign rather than directly. */
  async presignUpload(
    objectId: string,
    sizeBytes: number,
    contentType?: string,
    opts: RequestOptions = {},
  ): Promise<PresignedUpload> {
    const res = await this.request(
      `/v1/objects/${encodeObjectId(objectId)}/presign-upload`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ size_bytes: sizeBytes, content_type: contentType }),
      },
      opts.signal,
    );
    const body = await this.json<{ upload_id: string; upload_url: string; expires_at: string }>(res);
    return { uploadId: body.upload_id, uploadUrl: body.upload_url, expiresAt: new Date(body.expires_at) };
  }

  /** Claims a hash for a completed presigned upload. Triggers async verification server-side - the object isn't downloadable until that finishes (design.md §12). */
  async finalizeUpload(uploadId: string, hash: string, opts: RequestOptions = {}): Promise<FinalizeResult> {
    const res = await this.request(
      `/v1/uploads/${encodeURIComponent(uploadId)}/finalize`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ hash }),
      },
      opts.signal,
    );
    return this.json<FinalizeResult>(res);
  }

  async getUploadStatus(uploadId: string, opts: RequestOptions = {}): Promise<UploadStatus> {
    const res = await this.request(`/v1/uploads/${encodeURIComponent(uploadId)}`, { method: "GET" }, opts.signal);
    if (res.status === 404) throw new ObelixNotFoundError(requestId(res));
    return this.json<UploadStatus>(res);
  }

  /**
   * Drives the full presigned-upload path in one call: presign, PUT the
   * bytes straight to the backend, finalize with the real SHA-256 of what
   * was sent, then poll until the async verifier reaches a terminal state.
   * Throws ObelixVerificationFailedError if rejected, or
   * ObelixVerificationTimeoutError if it never settles.
   *
   * Falls back to putObject (streaming through obelixd) on 501 (backend
   * can't presign) or 413 (file bigger than the presign size cap) - callers
   * don't need to know or care which case applies.
   */
  async uploadViaPresign(
    objectId: string,
    data: Buffer | Uint8Array | Readable,
    opts: UploadViaPresignOptions = {},
  ): Promise<{ hash: string }> {
    const isStream = data instanceof Readable;
    const size = isStream ? opts.size : data.byteLength;
    if (size === undefined) {
      throw new ObelixError("opts.size is required when data is a stream", 400);
    }

    let presigned: PresignedUpload;
    try {
      presigned = await this.presignUpload(objectId, size, opts.contentType, { signal: opts.signal });
    } catch (err) {
      if (err instanceof ObelixError && (err.status === 501 || err.status === 413)) {
        const result = await this.putObject(objectId, data, { contentType: opts.contentType, signal: opts.signal, size });
        return { hash: result.hash };
      }
      throw err;
    }

    const putHeaders: Record<string, string> = { "content-length": String(size) };
    if (opts.contentType) putHeaders["content-type"] = opts.contentType;

    let hash: string;
    if (isStream) {
      const hasher = new HashingTransform();
      const hashed = data.pipe(hasher);
      const putRes = await fetch(presigned.uploadUrl, {
        method: "PUT",
        headers: putHeaders,
        body: Readable.toWeb(hashed) as unknown as ReadableStream,
        duplex: "half",
        ...(opts.signal ? { signal: opts.signal } : {}),
      } as RequestInit);
      if (!putRes.ok) {
        throw new ObelixError(`presigned PUT failed with status ${putRes.status}`, putRes.status);
      }
      hash = hasher.digest();
    } else {
      const putRes = await fetch(presigned.uploadUrl, {
        method: "PUT",
        headers: putHeaders,
        body: data,
        ...(opts.signal ? { signal: opts.signal } : {}),
      });
      if (!putRes.ok) {
        throw new ObelixError(`presigned PUT failed with status ${putRes.status}`, putRes.status);
      }
      hash = sha256Hex(data);
    }

    await this.finalizeUpload(presigned.uploadId, hash, { signal: opts.signal });

    const pollIntervalMs = opts.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
    const pollTimeoutMs = opts.pollTimeoutMs ?? DEFAULT_POLL_TIMEOUT_MS;
    const deadline = Date.now() + pollTimeoutMs;
    for (;;) {
      const status = await this.getUploadStatus(presigned.uploadId, { signal: opts.signal });
      if (status.status === "verified") return { hash };
      if (status.status === "failed") throw new ObelixVerificationFailedError(presigned.uploadId);
      if (Date.now() >= deadline) throw new ObelixVerificationTimeoutError(presigned.uploadId);
      await delay(pollIntervalMs);
    }
  }

  /**
   * GETs the object without following obelixd's redirect. Returns the
   * response plus the presigned backend URL it redirects to - undefined
   * when obelixd answered with the bytes itself.
   */
  private async resolveDownload(
    objectId: string,
    signal?: AbortSignal,
  ): Promise<{ res: Response; location?: string }> {
    const res = await this.request(
      `/v1/objects/${encodeObjectId(objectId)}`,
      { method: "GET", redirect: "manual" },
      signal,
    );
    if (res.status === 404) throw new ObelixNotFoundError(requestId(res));
    if (!res.ok && res.status !== 302) throw await this.toError(res);
    if (res.status !== 302) return { res };

    const location = res.headers.get("location");
    if (!location) {
      throw new ObelixError("redirect response had no Location header", 502, requestId(res));
    }
    return { res, location };
  }

  private async request(
    path: string,
    init: {
      method: string;
      headers?: Record<string, string>;
      body?: Uint8Array | ReadableStream | string;
      redirect?: "manual";
      duplex?: "half";
    },
    signal?: AbortSignal,
    applyDefaultTimeout = true,
  ): Promise<Response> {
    const controller = signal || !applyDefaultTimeout ? undefined : new AbortController();
    const timer = controller
      ? setTimeout(() => controller.abort(new Error("obelix request timed out")), this.requestTimeoutMs)
      : undefined;
    try {
      const res = await undiciFetch(this.baseUrl + path, {
        ...init,
        dispatcher: this.dispatcher,
        signal: signal ?? controller?.signal,
      } as Parameters<typeof undiciFetch>[1]);
      return res as unknown as Response;
    } finally {
      if (timer) clearTimeout(timer);
    }
  }

  private async json<T>(res: Response): Promise<T> {
    if (!res.ok) throw await this.toError(res);
    return (await res.json()) as T;
  }

  private async toError(res: Response): Promise<ObelixError> {
    let message = `obelix request failed with status ${res.status}`;
    try {
      const body = (await res.json()) as { error?: string };
      if (body?.error) message = body.error;
    } catch {
      // Body wasn't JSON (or was empty) - fall back to the generic message.
    }
    return new ObelixError(message, res.status, requestId(res));
  }
}

function requestId(res: Response): string | undefined {
  return res.headers.get("x-request-id") ?? undefined;
}

function encodeObjectId(objectId: string): string {
  return encodeURIComponent(objectId);
}
