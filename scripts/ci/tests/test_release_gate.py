#!/usr/bin/env python3
"""scripts/ci/release_gate.py 离线单测（仅标准库）。"""
from __future__ import annotations

import hashlib
import os
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
CI_DIR = HERE.parent
REPO_ROOT = CI_DIR.parent.parent
if str(CI_DIR) not in sys.path:
    sys.path.insert(0, str(CI_DIR))

import check_version_sync  # noqa: E402
import release_gate  # noqa: E402


def build_valid_assets(adir: pathlib.Path, version: str) -> dict[str, tuple[int, str]]:
    payloads, sums_name = release_gate.expected_asset_names(version)
    info: dict[str, tuple[int, str]] = {}
    lines: list[str] = []
    for name in payloads:
        content = f"payload-for-{name}\n".encode("utf-8")
        p = adir / name
        p.write_bytes(content)
        sha = hashlib.sha256(content).hexdigest()
        info[name] = (len(content), sha)
        lines.append(f"{sha}  {name}")
    sums_bytes = ("\n".join(lines) + "\n").encode("utf-8")
    (adir / sums_name).write_bytes(sums_bytes)
    info[sums_name] = (len(sums_bytes), hashlib.sha256(sums_bytes).hexdigest())
    return info


class ReleaseGateTests(unittest.TestCase):
    SHA = "a" * 40

    def setUp(self):
        self.xyz = check_version_sync.check_sync(str(REPO_ROOT))
        self.rc_ver = f"v{self.xyz}-rc.1"
        self.stable_ver = f"v{self.xyz}"

    def test_version_regex_accepts_semver_rc_and_stable(self):
        for ok in ("v0.1.0-rc.1", "v0.1.0", "v1.2.3-rc.12", "v10.0.1"):
            release_gate.parse_version(ok)
        for bad in ("0.1.0", "v0.1.0-rc0", "v0.1.0-rc.0", "v0.1.0-rc1", "v01.0.0", "v0.1"):
            with self.subTest(bad=bad):
                with self.assertRaises(SystemExit):
                    release_gate.parse_version(bad)

    def test_validate_inputs_rc_and_stable_rules(self):
        release_gate.validate_inputs("rc", self.rc_ver, self.SHA, None)
        release_gate.validate_inputs("stable", self.stable_ver, self.SHA, self.rc_ver)

        for args in (
            ("rc", self.stable_ver, self.SHA, None),
            ("rc", self.rc_ver, self.SHA, self.rc_ver),
            ("stable", self.stable_ver, self.SHA, None),
            ("stable", self.rc_ver, self.SHA, self.rc_ver),
            ("stable", "v9.9.9", self.SHA, self.rc_ver),
            ("rc", self.rc_ver, "deadbeef", None),
        ):
            with self.subTest(args=args):
                with self.assertRaises(SystemExit):
                    release_gate.validate_inputs(*args)

    def test_extract_changelog_notes_on_repo_for_rc_and_stable(self):
        notes_rc = release_gate.extract_changelog_notes(REPO_ROOT / "CHANGELOG.md", self.rc_ver)
        notes_stable = release_gate.extract_changelog_notes(REPO_ROOT / "CHANGELOG.md", self.stable_ver)
        self.assertEqual(notes_rc, notes_stable)
        self.assertIn("Stable", notes_rc)
        with self.assertRaises(SystemExit):
            release_gate.extract_changelog_notes(REPO_ROOT / "CHANGELOG.md", "v9.9.9")

    def test_offline_validate_current_repo_for_both_rc_and_stable(self):
        # 同一提交既可通过 RC 校验，也可在后续同 SHA 晋级 Stable
        release_gate.validate_candidate("rc", self.rc_ver, self.SHA, None, repo_root=str(REPO_ROOT), offline=True)
        release_gate.validate_candidate(
            "stable", self.stable_ver, self.SHA, self.rc_ver, repo_root=str(REPO_ROOT), offline=True
        )

    def test_full_stable_promotion_validate_candidate_succeeds(self):
        with mock.patch.dict(os.environ, {"GITHUB_REPOSITORY": "yqm-307/bbtools-infra"}):
            with mock.patch.object(release_gate, "git", return_value=self.SHA), \
                 mock.patch.object(release_gate, "api") as fake_api:
                fake_api.side_effect = [
                    {},  # ensure_absent tag
                    {},  # ensure_absent release
                    {"object": {"sha": self.SHA}},  # main HEAD
                    {"workflow_runs": [{"id": 200, "run_attempt": 2, "head_sha": self.SHA,
                                        "event": "push", "head_branch": "main", "conclusion": "success"}]},
                    {"total_count": 2, "jobs": [{"name": "changes", "conclusion": "success"},
                                                {"name": "result", "conclusion": "success"}]},
                    {"object": {"type": "commit", "sha": self.SHA}},  # rc_tag ref
                    {"tag_name": self.rc_ver, "prerelease": True, "draft": False},  # rc release
                ]
                release_gate.validate_candidate(
                    "stable", self.stable_ver, self.SHA, self.rc_ver, repo_root=str(REPO_ROOT), offline=False
                )

    def test_validate_release_assets_checks_completeness_and_sha256(self):
        with tempfile.TemporaryDirectory() as raw:
            adir = pathlib.Path(raw)
            build_valid_assets(adir, self.rc_ver)
            files = release_gate.validate_release_assets(adir, self.rc_ver)
            self.assertEqual(len(files), 4)

            # 篡改一个资产内容应失败
            target = adir / f"bbtools-infra-{self.rc_ver}-api-surface.json"
            target.write_bytes(b"tampered")
            with self.assertRaises(SystemExit):
                release_gate.validate_release_assets(adir, self.rc_ver)

            # 缺失资产应失败
            target.unlink()
            with self.assertRaises(SystemExit):
                release_gate.validate_release_assets(adir, self.rc_ver)

    def test_upload_asset_rejects_untrusted_host(self):
        with tempfile.TemporaryDirectory() as raw:
            p = pathlib.Path(raw) / "a.txt"
            p.write_text("hi", encoding="utf-8")
            with mock.patch.dict(os.environ, {"GITHUB_TOKEN": "tok"}):
                with self.assertRaises(SystemExit):
                    release_gate.upload_asset("https://evil.example.com/upload{?name}", p)

    def test_publish_uses_draft_then_uploads_then_publishes_and_verifies_sizes(self):
        with tempfile.TemporaryDirectory() as raw:
            adir = pathlib.Path(raw)
            asset_info = build_valid_assets(adir, self.rc_ver)
            remote_assets = [
                {"name": n, "state": "uploaded", "size": sz, "digest": f"sha256:{sha}"}
                for n, (sz, sha) in asset_info.items()
            ]
            with mock.patch.dict(os.environ, {
                "GITHUB_REPOSITORY": "yqm-307/bbtools-infra",
                "GITHUB_TOKEN": "tok",
                "GITHUB_RUN_ID": "999",
            }, clear=False):
                os.environ.pop("RELEASE_TAG_SSH_KEY", None)
                with mock.patch.object(release_gate, "validate_candidate") as m_val, \
                     mock.patch.object(release_gate, "api") as m_api, \
                     mock.patch.object(release_gate, "upload_asset") as m_up:
                    m_api.side_effect = [
                        {"ref": f"refs/tags/{self.rc_ver}"},  # 1. POST git/refs
                        {"id": 42, "upload_url": "https://uploads.github.com/repos/x/y/releases/42/assets{?name}"},
                        {"id": 42, "draft": True, "assets": remote_assets},  # 3. draft readback
                        {"id": 42, "draft": False},  # 4. PATCH draft=False
                        {"object": {"type": "commit", "sha": self.SHA}},  # 5. tag readback
                        {"tag_name": self.rc_ver, "prerelease": True, "draft": False,
                         "body": f"Source SHA: `{self.SHA}`", "assets": remote_assets,
                         "html_url": f"https://github.com/yqm-307/bbtools-infra/releases/tag/{self.rc_ver}"},
                    ]
                    release_gate.publish(
                        "rc", self.rc_ver, self.SHA, None,
                        repo_root=str(REPO_ROOT), assets_dir=str(adir),
                    )
                    m_val.assert_called_once()
                    self.assertEqual(m_up.call_count, 4)
                    # 校验第 2 次 api 调用创建的是 draft=True，第 4 次 PATCH 才是 draft=False
                    self.assertTrue(m_api.call_args_list[1].kwargs["payload"]["draft"])
                    self.assertEqual(m_api.call_args_list[3].kwargs["method"], "PATCH")
                    self.assertFalse(m_api.call_args_list[3].kwargs["payload"]["draft"])

    def test_publish_aborts_before_patch_when_upload_or_digest_fails(self):
        with tempfile.TemporaryDirectory() as raw:
            adir = pathlib.Path(raw)
            asset_info = build_valid_assets(adir, self.rc_ver)
            # 1) 远端回读 digest 不匹配或缺失（None）时必须失败且绝不调用 PATCH 公开 Release
            for bad_digest in ("sha256:" + "0" * 64, None):
                bad_digest_assets = [
                    {"name": n, "state": "uploaded", "size": sz, "digest": bad_digest}
                    for n, (sz, _) in asset_info.items()
                ]
                with mock.patch.dict(os.environ, {
                    "GITHUB_REPOSITORY": "yqm-307/bbtools-infra",
                    "GITHUB_TOKEN": "tok",
                    "GITHUB_RUN_ID": "999",
                }, clear=False):
                    os.environ.pop("RELEASE_TAG_SSH_KEY", None)
                    with mock.patch.object(release_gate, "validate_candidate"), \
                         mock.patch.object(release_gate, "api") as m_api, \
                         mock.patch.object(release_gate, "upload_asset"):
                        m_api.side_effect = [
                            {"ref": f"refs/tags/{self.rc_ver}"},
                            {"id": 42, "upload_url": "https://uploads.github.com/repos/x/y/releases/42/assets{?name}"},
                            {"id": 42, "draft": True, "assets": bad_digest_assets},
                        ]
                        with self.assertRaises(SystemExit):
                            release_gate.publish(
                                "rc", self.rc_ver, self.SHA, None,
                                repo_root=str(REPO_ROOT), assets_dir=str(adir),
                            )
                        methods = [c.kwargs.get("method", "GET") for c in m_api.call_args_list]
                        self.assertNotIn("PATCH", methods)

            # 2) 上传中途失败时绝不调用 PATCH 公开 Release
            with mock.patch.dict(os.environ, {
                "GITHUB_REPOSITORY": "yqm-307/bbtools-infra",
                "GITHUB_TOKEN": "tok",
                "GITHUB_RUN_ID": "999",
            }, clear=False):
                os.environ.pop("RELEASE_TAG_SSH_KEY", None)
                with mock.patch.object(release_gate, "validate_candidate"), \
                     mock.patch.object(release_gate, "api") as m_api, \
                     mock.patch.object(release_gate, "upload_asset", side_effect=SystemExit(2)):
                    m_api.side_effect = [
                        {"ref": f"refs/tags/{self.rc_ver}"},
                        {"id": 43, "upload_url": "https://uploads.github.com/repos/x/y/releases/43/assets{?name}"},
                    ]
                    with self.assertRaises(SystemExit):
                        release_gate.publish(
                            "rc", self.rc_ver, self.SHA, None,
                            repo_root=str(REPO_ROOT), assets_dir=str(adir),
                        )
                    methods = [c.kwargs.get("method", "GET") for c in m_api.call_args_list]
                    self.assertNotIn("PATCH", methods)


if __name__ == "__main__":
    unittest.main()
