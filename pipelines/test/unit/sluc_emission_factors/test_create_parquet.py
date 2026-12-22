import subprocess
from pathlib import Path

import pytest

from pipelines.sluc_emission_factors.create_parquet import check_gcsc_checkout


def git(repo: Path, *args: str) -> str:
    """Run git in repo and return its output."""
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def commit_file(repo: Path, name: str, text: str) -> str:
    """Commit one file to repo and return the commit id."""
    (repo / name).write_text(text)
    git(repo, "add", name)
    git(repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", name)
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def gcsc_checkout(tmp_path) -> Path:
    git(tmp_path, "init", "-q")
    return tmp_path


def test_a_checkout_at_the_pinned_commit_is_accepted_by_short_id(gcsc_checkout):
    commit = commit_file(gcsc_checkout, "README.md", "v1")

    check_gcsc_checkout(gcsc_checkout, commit[:8])


def test_a_checkout_at_another_commit_is_refused(gcsc_checkout):
    pinned = commit_file(gcsc_checkout, "README.md", "v1")
    commit_file(gcsc_checkout, "README.md", "v2")

    with pytest.raises(ValueError, match=pinned):
        check_gcsc_checkout(gcsc_checkout, pinned)


def test_a_checkout_with_local_edits_is_refused(gcsc_checkout):
    pinned = commit_file(gcsc_checkout, "README.md", "v1")
    (gcsc_checkout / "README.md").write_text("edited")

    with pytest.raises(ValueError, match="local changes"):
        check_gcsc_checkout(gcsc_checkout, pinned)
