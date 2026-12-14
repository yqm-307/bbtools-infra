#!/usr/bin/env python3
"""bbtools-infra 发布校验与受控发布入口（仅标准库）。

对齐 bbtools-coroutine/scripts/release_gate.py 的 fail-closed 契约，并适配本仓：
- 版本格式采用标准 SemVer：vX.Y.Z（stable）或 vX.Y.Z-rc.N（N >= 1，rc）；
- 源码（CMakeLists.txt / Version.hpp / CHANGELOG.md）维护三段版本 X.Y.Z，
  不可移动 Git tag 承载 vX.Y.Z-rc.N 与 vX.Y.Z 渠道身份，支持严格同 SHA 晋级；
- 校验远端 tag 与 Release 尚不存在、source_sha 属于 main（RC 须为 main HEAD）、
  该提交的 main 集成 CI（ci.yml）唯一汇总作业 result 为 success；
- Stable 必须从已发布的同 X.Y.Z RC prerelease 的同一 commit SHA 晋级；
- publish 执行严格资产准入（4 项必需资产 + SHA256SUMS 逐项核验）-> 创建不可移动 tag
  -> 先创建 draft Release -> 上传全部资产（仅允许 https://uploads.github.com/）
  -> 回读校验所有资产状态与字节大小 -> 正式公开 Release -> 最终远端回读校验。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import mimetypes
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from typing import NoReturn

SCRIPT_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import check_version_sync  # noqa: E402

VERSION_RE = re.compile(
    r"^v(?P<major>0|[1-9][0-9]*)\.(?P<minor>0|[1-9][0-9]*)\.(?P<patch>0|[1-9][0-9]*)"
    r"(?:-rc\.(?P<rc>[1-9][0-9]*))?$"
)
SHA40_RE = re.compile(r"^[0-9a-f]{40}$")
SHA256_LINE_RE = re.compile(r"^(?P<sha>[0-9a-f]{64})  (?P<name>[^\s/]+)$")
CHANGELOG_HEADING_RE = re.compile(r"^##\s+\[(?P<ver>[^\]]+)\](?:\s*-\s*.+)?\s*$")
ALLOWED_UPLOAD_HOST = "uploads.github.com"


def fail(message: str) -> NoReturn:
    print(f"release-gate: FAIL: {message}", file=sys.stderr)
    raise SystemExit(2)


def parse_version(version: str) -> re.Match[str]:
    match = VERSION_RE.fullmatch(version or "")
    if match is None:
        fail("invalid version; expected vX.Y.Z or vX.Y.Z-rc.N (N >= 1)")
    return match


def xyz_of(version: str) -> str:
    m = parse_version(version)
    return f"{m.group('major')}.{m.group('minor')}.{m.group('patch')}"


def expected_asset_names(version: str) -> tuple[list[str], str]:
    parse_version(version)
    payloads = [
        f"bbtools-infra-{version}-docs-html.tar.gz",
        f"bbtools-infra-{version}-docs-ai.tar.gz",
        f"bbtools-infra-{version}-api-surface.json",
    ]
    return payloads, "SHA256SUMS.txt"


def validate_release_assets(assets_dir: pathlib.Path, version: str) -> list[pathlib.Path]:
    """在任何远端写操作前校验 4 项必需资产存在、非空且与 SHA256SUMS.txt 精确匹配。"""
    if not assets_dir.is_dir():
        fail(f"assets directory does not exist: {assets_dir}")
    payload_names, sums_name = expected_asset_names(version)
    required_all = set(payload_names) | {sums_name}
    actual_entries = [p for p in assets_dir.iterdir()]
    if any(not p.is_file() or p.is_symlink() for p in actual_entries):
        fail("assets directory must contain regular files only (no subdirectories or symlinks)")
    actual_names = {p.name for p in actual_entries}
    missing = sorted(required_all - actual_names)
    extra = sorted(actual_names - required_all)
    if missing or extra:
        fail(f"release assets mismatch: missing={missing} extra={extra}")

    sums_path = assets_dir / sums_name
    sums_lines = [line.strip() for line in sums_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    recorded: dict[str, str] = {}
    for line in sums_lines:
        m = SHA256_LINE_RE.fullmatch(line)
        if not m:
            fail(f"invalid SHA256SUMS.txt entry: {line!r}")
        fname = m.group("name")
        if fname in recorded:
            fail(f"duplicate SHA256SUMS.txt entry for {fname}")
        recorded[fname] = m.group("sha")

    if set(recorded) != set(payload_names):
        fail(f"SHA256SUMS.txt files mismatch: expected={sorted(payload_names)} got={sorted(recorded)}")

    for name in payload_names:
        fpath = assets_dir / name
        data = fpath.read_bytes()
        if not data:
            fail(f"release asset is empty: {name}")
        actual_sha = hashlib.sha256(data).hexdigest()
        if actual_sha != recorded[name]:
            fail(f"SHA256 mismatch for {name}: expected {recorded[name]} got {actual_sha}")

    return [assets_dir / name for name in sorted(required_all)]


def validate_inputs(kind: str, version: str, source_sha: str, rc_tag: str | None) -> None:
    version_match = parse_version(version)
    if not SHA40_RE.fullmatch(source_sha or ""):
        fail("source_sha must be a full 40-character lowercase commit SHA")
    if kind == "rc":
        if version_match.group("rc") is None or rc_tag:
            fail("RC requires vX.Y.Z-rc.N and an empty rc_tag")
    elif kind == "stable":
        if version_match.group("rc") is not None or not rc_tag:
            fail("Stable requires vX.Y.Z and a vX.Y.Z-rc.N rc_tag")
        rc_match = parse_version(rc_tag)
        if rc_match.group("rc") is None:
            fail("rc_tag must be a vX.Y.Z-rc.N version")
        if version_match.group("major", "minor", "patch") != rc_match.group("major", "minor", "patch"):
            fail("Stable and RC must share identical major/minor/patch")
    else:
        fail(f"invalid release kind: {kind}")


def extract_changelog_notes(changelog_path: pathlib.Path, version: str) -> str:
    """按三段版本 [X.Y.Z] 提取 CHANGELOG.md 对应发布章节（支持同 SHA 的 RC 与 Stable 共用）。"""
    target = xyz_of(version)
    lines = changelog_path.read_text(encoding="utf-8").splitlines()
    collecting = False
    captured: list[str] = []
    for line in lines:
        m = CHANGELOG_HEADING_RE.match(line)
        if m:
            if collecting:
                break
            if m.group("ver").strip() == target:
                collecting = True
            continue
        if collecting:
            captured.append(line)
    if not collecting:
        fail(f"CHANGELOG.md missing section for [{target}]")
    body = "\n".join(captured).strip()
    if not body:
        fail(f"CHANGELOG.md section [{target}] is empty")
    return body


def git(*args: str, cwd: str | None = None) -> str:
    try:
        result = subprocess.run(["git", *args], cwd=cwd, text=True, capture_output=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired):
        fail("git command unavailable or timed out")
    if result.returncode:
        fail(f"git command failed: {' '.join(args[:3])}")
    return result.stdout.strip()


def repository() -> str:
    value = os.environ.get("GITHUB_REPOSITORY", "")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", value):
        fail("GITHUB_REPOSITORY must be owner/repository")
    return value


def api(path: str, method: str = "GET", payload: dict | None = None, *, allow_404: bool = False) -> dict:
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        fail("GITHUB_TOKEN is required")
    request = urllib.request.Request(
        f"https://api.github.com/{path}",
        data=None if payload is None else json.dumps(payload).encode("utf-8"),
        method=method,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            data = json.load(response)
        if not isinstance(data, dict):
            fail("unexpected GitHub API response")
        return data
    except urllib.error.HTTPError as exc:
        if allow_404 and method == "GET" and exc.code == 404:
            return {}
        fail(f"GitHub API {method} {path} failed (HTTP {exc.code}); reconcile before retrying")
    except (urllib.error.URLError, TimeoutError, ValueError):
        fail(f"GitHub API unavailable or invalid response for {path}")


def upload_asset(upload_url_template: str, file_path: pathlib.Path) -> dict:
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        fail("GITHUB_TOKEN is required for asset upload")
    base_url = upload_url_template.split("{", 1)[0]
    parsed = urllib.parse.urlparse(base_url)
    if parsed.scheme != "https" or parsed.hostname != ALLOWED_UPLOAD_HOST:
        fail(f"refusing asset upload to untrusted URL host: {base_url}")
    url = f"{base_url}?name={urllib.parse.quote(file_path.name)}"
    ctype = mimetypes.guess_type(file_path.name)[0] or "application/octet-stream"
    data = file_path.read_bytes()
    req = urllib.request.Request(
        url,
        data=data,
        method="POST",
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "Content-Type": ctype,
            "Content-Length": str(len(data)),
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as response:
            out = json.load(response)
        if not isinstance(out, dict):
            fail(f"unexpected asset upload response for {file_path.name}")
        return out
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, ValueError) as exc:
        fail(f"failed to upload Release asset {file_path.name}: {exc}")


def resolve_tag_commit_sha(repo: str, tag_name: str) -> str:
    ref = api(f"repos/{repo}/git/ref/tags/{tag_name}")
    obj = ref.get("object", {})
    obj_type = obj.get("type")
    obj_sha = obj.get("sha", "")
    if obj_type == "commit":
        return obj_sha
    if obj_type == "tag":
        tag_obj = api(f"repos/{repo}/git/tags/{obj_sha}")
        if tag_obj.get("object", {}).get("type") == "commit":
            return tag_obj["object"].get("sha", "")
    fail(f"tag {tag_name} does not resolve to a commit")


def ensure_absent(version: str) -> None:
    repo = repository()
    if api(f"repos/{repo}/git/ref/tags/{version}", allow_404=True):
        fail(f"version tag {version} already exists; never move or overwrite a tag")
    if api(f"repos/{repo}/releases/tags/{version}", allow_404=True):
        fail(f"Release {version} already exists; reconcile instead of recreating")


def validate_main_ci(source_sha: str) -> None:
    repo = repository()
    runs = api(
        f"repos/{repo}/actions/workflows/ci.yml/runs?event=push&branch=main&head_sha={source_sha}&per_page=100"
    )
    candidates = [
        r for r in runs.get("workflow_runs", [])
        if r.get("head_sha") == source_sha and r.get("event") == "push" and r.get("head_branch") == "main"
    ]
    if not candidates:
        fail("no main push CI run found for source_sha")
    run = max(candidates, key=lambda r: (r["id"], r.get("run_attempt", 1)))
    if run.get("conclusion") != "success":
        fail(f"latest main CI run ({run.get('id')}) is not successful: {run.get('conclusion')}")
    attempt = run.get("run_attempt", 1)
    jobs = api(f"repos/{repo}/actions/runs/{run['id']}/attempts/{attempt}/jobs?per_page=100")
    if jobs.get("total_count", 0) > len(jobs.get("jobs", [])):
        fail("incomplete CI jobs response")
    result_jobs = [j for j in jobs.get("jobs", []) if j.get("name") == "result"]
    if len(result_jobs) != 1 or result_jobs[0].get("conclusion") != "success":
        fail(f"CI result job is missing, duplicated, or not successful (count={len(result_jobs)})")


def validate_candidate(kind: str, version: str, source_sha: str, rc_tag: str | None,
                       repo_root: str = ".", *, offline: bool = False) -> None:
    validate_inputs(kind, version, source_sha, rc_tag)
    try:
        check_version_sync.check_sync(repo_root, expect_tag=version)
    except (OSError, ValueError) as exc:
        fail(f"version sync check failed: {exc}")
    extract_changelog_notes(pathlib.Path(repo_root) / "CHANGELOG.md", version)
    if offline:
        print(f"release-gate: offline validation OK: {version} @ {source_sha}")
        return

    ensure_absent(version)
    repo = repository()
    main_sha = api(f"repos/{repo}/git/ref/heads/main")["object"]["sha"]
    if kind == "rc" and source_sha != main_sha:
        fail(f"RC source_sha ({source_sha}) is not remote main HEAD ({main_sha})")
    if git("merge-base", source_sha, main_sha, cwd=repo_root) != source_sha:
        fail("source_sha is not in main history (or checkout is stale)")
    validate_main_ci(source_sha)
    if kind == "stable":
        assert rc_tag is not None
        rc_sha = resolve_tag_commit_sha(repo, rc_tag)
        if rc_sha != source_sha:
            fail(f"RC tag {rc_tag} resolves to {rc_sha}, expected {source_sha}")
        release = api(f"repos/{repo}/releases/tags/{rc_tag}")
        if release.get("prerelease") is not True or release.get("draft") is not False:
            fail("RC Release must be a published prerelease, not a draft")
        if release.get("tag_name") != rc_tag:
            fail("RC Release tag_name mismatch")
    print(f"release-gate: candidate validated: {version} @ {source_sha}")


def create_version_tag(version: str, source_sha: str, repo_root: str) -> None:
    """优先使用 RELEASE_TAG_SSH_KEY（适配 v* tag ruleset），否则回落至 GITHUB_TOKEN API。"""
    repo = repository()
    ssh_key = os.environ.get("RELEASE_TAG_SSH_KEY", "").strip()
    if ssh_key:
        tmp_dir = os.environ.get("RUNNER_TEMP") or tempfile.gettempdir()
        fd, key_path = tempfile.mkstemp(prefix="release_tag_key_", dir=tmp_dir)
        os.chmod(key_path, 0o600)
        try:
            os.write(fd, (ssh_key + "\n").encode("utf-8"))
        finally:
            os.close(fd)
        env = dict(os.environ)
        env["GIT_SSH_COMMAND"] = (
            f"ssh -i {key_path} -o IdentitiesOnly=yes -o BatchMode=yes -o StrictHostKeyChecking=accept-new"
        )
        try:
            for args, timeout in (
                (["git", "remote", "set-url", "origin", f"git@github.com:{repo}.git"], 60),
                (["git", "tag", version, source_sha], 60),
                (["git", "push", "origin", f"refs/tags/{version}"], 120),
            ):
                proc = subprocess.run(args, cwd=repo_root, env=env, text=True, capture_output=True, timeout=timeout)
                if proc.returncode:
                    fail("version tag push via deploy key failed; reconcile remote tag state")
        except (OSError, subprocess.TimeoutExpired):
            fail("git unavailable or timed out while pushing version tag")
        finally:
            try:
                os.unlink(key_path)
            except OSError:
                pass
        return

    api(
        f"repos/{repo}/git/refs",
        method="POST",
        payload={"ref": f"refs/tags/{version}", "sha": source_sha},
    )


def verify_uploaded_assets(release_obj: dict, asset_files: list[pathlib.Path]) -> None:
    remote_assets = {a.get("name"): a for a in release_obj.get("assets", []) if isinstance(a, dict)}
    expected_info = {
        p.name: (p.stat().st_size, hashlib.sha256(p.read_bytes()).hexdigest())
        for p in asset_files
    }
    if set(remote_assets) != set(expected_info):
        fail(f"uploaded assets mismatch: expected={sorted(expected_info)} got={sorted(remote_assets)}")
    for name, (expected_size, expected_sha) in expected_info.items():
        info = remote_assets[name]
        if info.get("state") != "uploaded":
            fail(f"asset {name} state is not 'uploaded': {info.get('state')!r}")
        if info.get("size") != expected_size:
            fail(f"asset {name} size mismatch: expected={expected_size} got={info.get('size')}")
        remote_digest = info.get("digest")
        if remote_digest is not None:
            if remote_digest != f"sha256:{expected_sha}":
                fail(f"asset {name} remote digest mismatch: expected=sha256:{expected_sha} got={remote_digest!r}")


def publish(kind: str, version: str, source_sha: str, rc_tag: str | None,
            repo_root: str = ".", assets_dir: str | None = None) -> None:
    if not assets_dir:
        fail("publish requires --assets-dir with complete verified release assets")
    asset_files = validate_release_assets(pathlib.Path(assets_dir), version)
    validate_candidate(kind, version, source_sha, rc_tag, repo_root=repo_root)
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    if not re.fullmatch(r"[0-9]+", run_id):
        fail("publish requires a numeric GITHUB_RUN_ID")
    repo = repository()
    notes = extract_changelog_notes(pathlib.Path(repo_root) / "CHANGELOG.md", version)
    prerelease = kind == "rc"
    meta_lines = [
        notes,
        "",
        "---",
        f"- Version Tag: `{version}` ({'Pre-release candidate' if prerelease else 'Stable release'})",
        f"- Source SHA: `{source_sha}`",
        f"- Release Gate Evidence: https://github.com/{repo}/actions/runs/{run_id}",
    ]
    if rc_tag:
        meta_lines.append(f"- Promoted from: `{rc_tag}`")
    body = "\n".join(meta_lines) + "\n"

    # 1. 先创建不可移动 tag
    create_version_tag(version, source_sha, repo_root)
    # 2. 先建 draft=True 草稿 Release，所有资产上传并校验完后再公开，杜绝半成品对外可见
    created = api(
        f"repos/{repo}/releases",
        method="POST",
        payload={
            "tag_name": version,
            "target_commitish": source_sha,
            "name": version,
            "body": body,
            "generate_release_notes": False,
            "prerelease": prerelease,
            "draft": True,
        },
    )
    release_id = created.get("id")
    upload_url = created.get("upload_url", "")
    if not release_id or not upload_url:
        fail("created draft Release missing id or upload_url")

    for asset in asset_files:
        upload_asset(upload_url, asset)

    # 3. 公开前核验草稿 Release 的全部资产状态与大小
    draft_readback = api(f"repos/{repo}/releases/{release_id}")
    verify_uploaded_assets(draft_readback, asset_files)

    # 4. 全部资产核验无误后，正式公开 Release
    api(
        f"repos/{repo}/releases/{release_id}",
        method="PATCH",
        payload={
            "draft": False,
            "prerelease": prerelease,
            "make_latest": "false" if prerelease else "true",
        },
    )

    # 5. 最终远端回读校验
    tag_sha = resolve_tag_commit_sha(repo, version)
    if tag_sha != source_sha:
        fail(f"published tag SHA mismatch: {tag_sha} != {source_sha}")
    release = api(f"repos/{repo}/releases/tags/{version}")
    if (
        release.get("tag_name") != version
        or release.get("prerelease") is not prerelease
        or release.get("draft") is not False
        or source_sha not in release.get("body", "")
    ):
        fail("published Release metadata mismatch; reconcile before retry")
    verify_uploaded_assets(release, asset_files)
    print(json.dumps({
        "version": version,
        "sha": source_sha,
        "prerelease": prerelease,
        "assets": [p.name for p in asset_files],
        "url": release.get("html_url"),
    }, ensure_ascii=False))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="bbtools-infra 发布门禁与发布脚本")
    sub = parser.add_subparsers(dest="command", required=True)

    p_ver = sub.add_parser("validate-version")
    p_ver.add_argument("--version", required=True)

    p_notes = sub.add_parser("extract-notes")
    p_notes.add_argument("--changelog", default="CHANGELOG.md")
    p_notes.add_argument("--version", required=True)

    for cmd in ("validate", "publish"):
        p = sub.add_parser(cmd)
        p.add_argument("--kind", choices=("rc", "stable"), required=True)
        p.add_argument("--version", required=True)
        p.add_argument("--source-sha", required=True)
        p.add_argument("--rc-tag", default="")
        p.add_argument("--repo-root", default=".")
        if cmd == "validate":
            p.add_argument("--offline", action="store_true")
        else:
            p.add_argument("--assets-dir", required=True)

    args = parser.parse_args(argv)
    if args.command == "validate-version":
        parse_version(args.version)
        print("release-gate: version valid")
        return 0
    if args.command == "extract-notes":
        print(extract_changelog_notes(pathlib.Path(args.changelog), args.version))
        return 0
    if args.command == "validate":
        validate_candidate(
            args.kind, args.version, args.source_sha, args.rc_tag or None,
            repo_root=args.repo_root, offline=args.offline,
        )
        return 0
    publish(
        args.kind, args.version, args.source_sha, args.rc_tag or None,
        repo_root=args.repo_root, assets_dir=args.assets_dir,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
