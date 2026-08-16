import { createHash } from "node:crypto";
import { Transform, type TransformCallback } from "node:stream";

export function sha256Hex(data: Uint8Array | string): string {
  return createHash("sha256").update(data).digest("hex");
}

/**
 * A pass-through Transform that hashes bytes as they flow through
 * unchanged, so a large upload can be piped through this once and yield its
 * SHA-256 afterwards without buffering the whole thing twice just to hash
 * it. Used by ObelixClient.uploadViaPresign for stream inputs.
 */
export class HashingTransform extends Transform {
  private readonly hash = createHash("sha256");
  private hexDigest: string | undefined;

  override _transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback): void {
    this.hash.update(chunk);
    callback(null, chunk);
  }

  override _flush(callback: TransformCallback): void {
    this.hexDigest = this.hash.digest("hex");
    callback();
  }

  /** Only valid after the stream has ended - e.g. after the request body it was piped into has fully sent. */
  digest(): string {
    if (this.hexDigest === undefined) {
      throw new Error("HashingTransform.digest() called before the stream finished");
    }
    return this.hexDigest;
  }
}
