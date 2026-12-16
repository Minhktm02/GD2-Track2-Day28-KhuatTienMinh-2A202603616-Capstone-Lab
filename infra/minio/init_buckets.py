#!/usr/bin/env python3
"""Create S3 buckets (lake, artifacts, langfuse) using pure Python stdlib AWS SigV4."""

from __future__ import annotations

import datetime
import hashlib
import hmac
import os
import sys
import urllib.error
import urllib.request

ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000").rstrip("/")
ACCESS_KEY = os.environ["MINIO_ROOT_USER"]
SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]
REGION = os.environ.get("AWS_REGION", "us-east-1")
BUCKETS = ["lake", "artifacts", "langfuse"]


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sigv4_headers(method: str, host: str, path: str) -> dict[str, str]:
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(b"").hexdigest()

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = f"{method}\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"

    credential_scope = f"{date_stamp}/{REGION}/s3/aws4_request"
    string_to_sign = (
        f"AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n"
        f"{hashlib.sha256(canonical_request.encode('utf-8')).hexdigest()}"
    )

    k_date = _sign(f"AWS4{SECRET_KEY}".encode("utf-8"), date_stamp)
    k_region = _sign(k_date, REGION)
    k_service = _sign(k_region, "s3")
    k_signing = _sign(k_service, "aws4_request")
    signature = hmac.new(k_signing, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()

    auth_header = (
        f"AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    return {
        "x-amz-date": amz_date,
        "x-amz-content-sha256": payload_hash,
        "Authorization": auth_header,
    }


def ensure_bucket(bucket: str) -> None:
    host = ENDPOINT.replace("http://", "").replace("https://", "")
    path = f"/{bucket}"
    url = f"{ENDPOINT}{path}"
    req = urllib.request.Request(url, method="PUT", headers=_sigv4_headers("PUT", host, path))
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            print(f"[minio-init] Created bucket '{bucket}' (HTTP {resp.status})")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        if exc.code == 409 or "BucketAlreadyOwnedByYou" in body or "BucketAlreadyExists" in body:
            print(f"[minio-init] Bucket '{bucket}' already exists (OK)")
        else:
            print(f"[minio-init] FAILED bucket '{bucket}': HTTP {exc.code} {body[:200]}", file=sys.stderr)
            raise


def main() -> int:
    for b in BUCKETS:
        ensure_bucket(b)
    return 0


if __name__ == "__main__":
    sys.exit(main())
