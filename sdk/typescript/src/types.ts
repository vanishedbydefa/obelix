export interface PutObjectResult {
  hash: string;
  size: number;
  dedup: boolean;
}

export interface PresignedUpload {
  uploadId: string;
  uploadUrl: string;
  expiresAt: Date;
}

/** staged -> verifying -> verified | failed (design.md §12). */
export type UploadStatusValue = "staged" | "verifying" | "verified" | "failed";

export interface UploadStatus {
  status: UploadStatusValue;
  hash?: string;
}

export interface FinalizeResult {
  status: UploadStatusValue;
  hash: string;
}
