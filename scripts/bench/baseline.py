"""Read the effective performance baseline from an explicitly trusted commit."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
import subprocess

from regression import FULL_SHA

BASELINE_FILE = "docs/performance.md"
BASELINE_SECTION = "## 生效基线"
RECORD = re.compile(r"<!-- bbt-performance-baseline: (disabled|[0-9a-f]{40} [a-z][a-z0-9._-]{0,63}) -->")


@dataclass(frozen=True)
class PerformanceBaseline:
    sha: str
    protocol: str


def _git(repo: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(["git", "--no-replace-objects", "-C", str(repo), *args],
                              capture_output=True, timeout=10, check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise ValueError("cannot read performance baseline from Git") from error


def parse_baseline(document: str) -> PerformanceBaseline | None:
    """Exactly one machine record in the effective section; history is not input."""
    lines = document.splitlines()
    headings = [i for i, line in enumerate(lines) if line == BASELINE_SECTION]
    if len(headings) != 1:
        raise ValueError("expected one effective performance baseline section")
    start = headings[0] + 1
    end = next((i for i in range(start, len(lines)) if lines[i].startswith("## ")), len(lines))
    records = [line for line in lines[start:end] if line.lstrip().startswith("<!-- bbt-performance-baseline:")]
    record = RECORD.fullmatch(records[0]) if len(records) == 1 else None
    if record is None:
        raise ValueError("expected one valid effective performance baseline record")
    value = record[1]
    if value == "disabled":
        return None
    sha, protocol = value.split(" ")
    return PerformanceBaseline(sha, protocol)


def read_baseline(repo: Path, *, trusted_sha: str, candidate_sha: str) -> PerformanceBaseline:
    """The caller authorizes trusted_sha from event metadata, never candidate data.

    Use PR base SHA, the trusted predecessor on push, or the trusted release
    checkout. Neither ref names nor a candidate SHA can select the rules.
    """
    if not FULL_SHA.fullmatch(trusted_sha) or not FULL_SHA.fullmatch(candidate_sha):
        raise ValueError("performance qualification requires full commit SHAs")
    if trusted_sha == candidate_sha:
        raise ValueError("candidate cannot be the trusted rules commit")
    verified = _git(repo, "cat-file", "-t", trusted_sha)
    if verified.returncode != 0 or verified.stdout != b"commit\n":
        raise ValueError("trusted performance rules commit is not available")
    blob = _git(repo, "cat-file", "blob", f"{trusted_sha}:{BASELINE_FILE}")
    if blob.returncode != 0:
        raise ValueError("performance baseline document is missing from the trusted commit")
    try:
        document = blob.stdout.decode("utf-8")
    except UnicodeDecodeError as error:
        raise ValueError("trusted performance baseline document is not UTF-8") from error
    baseline = parse_baseline(document)
    if baseline is None:
        raise ValueError("no effective performance baseline in the trusted commit")
    if baseline.sha == candidate_sha:
        raise ValueError("qualification cannot compare the candidate against itself")
    verified = _git(repo, "cat-file", "-t", baseline.sha)
    if (verified.returncode != 0 or verified.stdout != b"commit\n"
            or _git(repo, "merge-base", "--is-ancestor", baseline.sha, trusted_sha).returncode != 0):
        raise ValueError("performance baseline is not in the trusted commit history")
    return baseline
