"""Mirrors sdk/typescript/src/errors.ts."""

from __future__ import annotations


class ObelixError(Exception):
    """Raised for any non-2xx response from obelixd itself (not from the
    backend/R2 on a presigned request/download, which raise plain httpx
    errors), and for a connection to obelixd that failed outright (status
    503) or timed out (504).

    The server deliberately returns an opaque "internal error" body for its
    own failures (design.md §12: never leak backend/registry details to a
    caller), so the request ID is the only thing that ties a client-side
    failure to the server's own log line. It is appended to the message,
    not just stored on the exception, so it survives str(exc) in whatever
    log or traceback the caller ends up with."""

    def __init__(self, message: str, status_code: int, request_id: str | None = None):
        if request_id and "request_id=" not in message:
            message = f"{message} (request_id={request_id})"
        super().__init__(message)
        self.status_code = status_code
        self.request_id = request_id


class ObelixNotFoundError(ObelixError):
    """The requested object/upload doesn't exist - or, for get/delete,
    belongs to a different namespace. Those two cases are deliberately
    indistinguishable server-side (design.md §12: never reveal that another
    namespace's object exists), so this error can mean either."""

    def __init__(self, request_id: str | None = None):
        super().__init__("not found", 404, request_id)


class ObelixVerificationFailedError(Exception):
    """A presigned upload's claimed hash didn't match its actual bytes (or
    verification otherwise failed) - the object was never made downloadable.
    See design.md §12 on why this check exists at all."""

    def __init__(self, upload_id: str):
        super().__init__(f"upload {upload_id} failed verification")
        self.upload_id = upload_id


class ObelixVerificationTimeoutError(Exception):
    """get_upload_status never reached a terminal state within the polling deadline."""

    def __init__(self, upload_id: str):
        super().__init__(f"upload {upload_id} did not reach a terminal status before the polling deadline")
        self.upload_id = upload_id
