/** Thrown for any non-2xx response from obelixd itself (not from the backend/R2 on a presigned request/download, which throw plain Error). */
export class ObelixError extends Error {
  readonly status: number;
  readonly requestId?: string;

  constructor(message: string, status: number, requestId?: string) {
    super(message);
    this.name = "ObelixError";
    this.status = status;
    this.requestId = requestId;
  }
}

/**
 * The requested object/upload doesn't exist - or, for GET/DELETE, belongs to
 * a different namespace. Those two cases are deliberately indistinguishable
 * server-side (design.md §12: never reveal that another namespace's object
 * exists), so this error can mean either.
 */
export class ObelixNotFoundError extends ObelixError {
  constructor(requestId?: string) {
    super("not found", 404, requestId);
    this.name = "ObelixNotFoundError";
  }
}

/**
 * A presigned upload's claimed hash didn't match its actual bytes (or
 * verification otherwise failed) - the object was never made downloadable.
 * See design.md §12 on why this check exists at all.
 */
export class ObelixVerificationFailedError extends Error {
  readonly uploadId: string;

  constructor(uploadId: string) {
    super(`upload ${uploadId} failed verification`);
    this.name = "ObelixVerificationFailedError";
    this.uploadId = uploadId;
  }
}

/** getUploadStatus never reached a terminal state within the polling deadline. */
export class ObelixVerificationTimeoutError extends Error {
  readonly uploadId: string;

  constructor(uploadId: string) {
    super(`upload ${uploadId} did not reach a terminal status before the polling deadline`);
    this.name = "ObelixVerificationTimeoutError";
    this.uploadId = uploadId;
  }
}
