"""Markers of the emails sent in each run of an email flow (e.g. a week, or a
batch of new alerts), so a re-run after a failure only sends the emails not yet
sent."""

import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Optional

import fsspec

from pipelines.zeno_api import Subscription

# A run's sent markers are only needed while the run is being sent, so they're
# deleted once it's this many days old (keeping them a while for debugging).
SENT_MARKER_DAYS = 30


def _email_hash(email: str) -> str:
    # Hashed to keep addresses out of S3 keys.
    return hashlib.sha256(email.encode("utf-8")).hexdigest()[:16]


@dataclass(frozen=True)
class SentMarkers:
    """The sent markers of an email flow, one json file of the send's results
    per email sent, at {prefix}/{run_id}/{hash of email}.json.

    If by_aoi_type, an email is instead marked sent per AOI type of the
    dashboards in it, at {prefix}/{run_id}/{hash of email}-{aoi_type}.json, so
    that dashboards of a type whose data isn't ready yet can be sent in a later
    email of the same run.
    """

    prefix: str
    by_aoi_type: bool = False

    def uri(self, run_id: str, email: str, aoi_type: Optional[str] = None) -> str:
        suffix = f"-{aoi_type}" if self.by_aoi_type else ""
        return f"{self.prefix}/{run_id}/{_email_hash(email)}{suffix}.json"

    def _fs(self) -> tuple[fsspec.AbstractFileSystem, str]:
        return fsspec.core.url_to_fs(self.prefix)

    def list_sent(self, run_id: str) -> set[str]:
        """The file names of a run's sent markers."""
        fs, path = fsspec.core.url_to_fs(f"{self.prefix}/{run_id}")
        fs.invalidate_cache(path)
        if not fs.exists(path):
            return set()
        return {p.rsplit("/", 1)[-1] for p in fs.ls(path, detail=False)}

    def select_unsent(
        self, subscriptions: list[Subscription], run_id: str
    ) -> list[Subscription]:
        """The subscriptions not yet sent in the run."""
        sent = self.list_sent(run_id)
        return [
            s
            for s in subscriptions
            if self.uri(run_id, s.user_email, s.aoi_type).rsplit("/", 1)[-1] not in sent
        ]

    def mark_sent(
        self, run_id: str, email: str, aoi_types: list[str], results: dict
    ) -> None:
        """Record that the run's email of dashboards of these AOI types was sent
        to email, with the send's results."""
        uris = {self.uri(run_id, email, aoi_type) for aoi_type in aoi_types}
        for uri in sorted(uris):
            fs, path = fsspec.core.url_to_fs(uri)
            fs.makedirs(path.rsplit("/", 1)[0], exist_ok=True)
            with fs.open(path, "w") as f:
                json.dump(results, f)

    def delete_old(self, today: date, run_date: Callable[[str], date]) -> int:
        """Delete the sent markers of runs more than SENT_MARKER_DAYS days before
        today, by the date run_date gives each run id, and return how many runs'
        markers were deleted."""
        fs, path = self._fs()
        fs.invalidate_cache(path)
        if not fs.exists(path):
            return 0
        cutoff = today - timedelta(days=SENT_MARKER_DAYS)
        old = [
            run_path
            for run_path in fs.ls(path, detail=False)
            if run_date(run_path.rstrip("/").rsplit("/", 1)[-1]) < cutoff
        ]
        for run_path in old:
            fs.rm(run_path, recursive=True)
        return len(old)
