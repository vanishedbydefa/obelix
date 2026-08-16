"""Mirrors sdk/typescript/src/types.ts."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

UploadStatusValue = Literal["staged", "verifying", "verified", "failed"]
"""staged -> verifying -> verified | failed (design.md §12)."""


@dataclass
class PutObjectResult:
    hash: str
    size: int
    dedup: bool


@dataclass
class PresignedUpload:
    upload_id: str
    upload_url: str
    expires_at: datetime


@dataclass
class UploadStatus:
    status: UploadStatusValue
    hash: str | None = None


@dataclass
class FinalizeResult:
    status: UploadStatusValue
    hash: str
