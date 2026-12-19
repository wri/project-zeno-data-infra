"""What the alert points export routes share: where export files are stored,
and how a saved export's result hands out its file."""

from typing import Dict

from fastapi import Request

from app.infrastructure.persistence.aws_dynamodb_s3_analysis_repository import (
    RESULTS_BUCKET_NAME,
)
from app.infrastructure.persistence.s3_export_file_store import (
    S3ExportFileStore,
)

# Long enough to start a large download, short enough that a shared link lapses.
DOWNLOAD_URL_EXPIRES_SECONDS = 3600


def get_export_file_store(request: Request) -> S3ExportFileStore:
    if RESULTS_BUCKET_NAME is None:
        raise RuntimeError("ANALYSIS_RESULTS_BUCKET_NAME is not set.")
    return S3ExportFileStore(request.app.state.s3_client, RESULTS_BUCKET_NAME)


async def download_result(stored: Dict, file_store: S3ExportFileStore) -> Dict:
    """The result served for a saved export: its stored result with the file's
    key replaced by a download URL."""
    # The stored result keeps the file's key; links are made per request so a
    # cached result never hands out an expired one.
    return {
        "download_url": await file_store.presign_download_url(
            stored["file_key"],
            stored["filename"],
            DOWNLOAD_URL_EXPIRES_SECONDS,
        ),
        "filename": stored["filename"],
        "format": stored["format"],
        "point_count": stored["point_count"],
    }
