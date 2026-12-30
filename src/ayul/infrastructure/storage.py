"""Object storage abstraction and S3/MinIO implementation."""

from __future__ import annotations

import asyncio
import hashlib
from typing import Protocol

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from ayul.core.config import Settings


class ObjectStorageError(RuntimeError):
    """Raised when object storage operations fail."""


class ObjectStorage(Protocol):
    """Explicit interface for scan payload object storage."""

    async def put_object(
        self,
        key: str,
        data: bytes,
        content_type: str,
        expected_sha256: str,
    ) -> str: ...

    async def get_object(self, key: str) -> bytes: ...

    async def delete_object(self, key: str) -> None: ...


class S3ObjectStorage:
    """S3-compatible (MinIO / AWS S3) object storage adapter using boto3."""

    def __init__(self, settings: Settings) -> None:
        self._bucket = settings.s3_bucket
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            region_name=settings.s3_region,
            config=Config(signature_version="s3v4", retries={"max_attempts": 2}),
        )
        self._bucket_ready = False

    def _ensure_bucket_sync(self) -> None:
        if self._bucket_ready:
            return
        try:
            self._client.head_bucket(Bucket=self._bucket)
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code in {"404", "NoSuchBucket", "NotFound"}:
                self._client.create_bucket(Bucket=self._bucket)
            else:
                raise ObjectStorageError(
                    f"Cannot access bucket '{self._bucket}' (code={code}): {exc}"
                ) from exc
        self._bucket_ready = True

    def _put_sync(self, key: str, data: bytes, content_type: str, expected_sha256: str) -> str:
        actual = hashlib.sha256(data).hexdigest()
        if actual != expected_sha256:
            raise ObjectStorageError("Payload SHA-256 mismatch before upload")
        try:
            self._ensure_bucket_sync()
            self._client.put_object(
                Bucket=self._bucket,
                Key=key,
                Body=data,
                ContentType=content_type,
                Metadata={"sha256": expected_sha256},
            )
            return f"s3://{self._bucket}/{key}"
        except Exception as exc:
            raise ObjectStorageError(f"Failed to upload object '{key}': {exc}") from exc

    def _get_sync(self, key: str) -> bytes:
        try:
            resp = self._client.get_object(Bucket=self._bucket, Key=key)
            return resp["Body"].read()
        except Exception as exc:
            raise ObjectStorageError(f"Failed to retrieve object '{key}': {exc}") from exc

    def _delete_sync(self, key: str) -> None:
        try:
            self._client.delete_object(Bucket=self._bucket, Key=key)
        except Exception as exc:
            import structlog

            structlog.get_logger(__name__).warning(
                "object_storage_delete_failed",
                bucket=self._bucket,
                key=key,
                error_type=type(exc).__name__,
            )

    async def put_object(
        self,
        key: str,
        data: bytes,
        content_type: str,
        expected_sha256: str,
    ) -> str:
        return await asyncio.to_thread(self._put_sync, key, data, content_type, expected_sha256)

    async def get_object(self, key: str) -> bytes:
        return await asyncio.to_thread(self._get_sync, key)

    async def delete_object(self, key: str) -> None:
        await asyncio.to_thread(self._delete_sync, key)
