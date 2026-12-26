"""Evidence bundle writers: manifest.json, junit-qualification.xml, scorecard.json, verdict.md."""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any
import xml.etree.ElementTree as ET

from common import BlindSpot, CheckRecord, EnvConfig


def compute_scorecard(
    checks: list[CheckRecord],
    blind_spots: list[BlindSpot],
    *,
    profile: str,
    seed: int,
    partial_run: bool = False,
) -> dict[str, Any]:
    """Compute strictly separated Stable vs Experimental verdicts."""
    def summarize_track(track_names: set[str], *, require_nonempty: bool) -> dict[str, Any]:
        subset = [c for c in checks if c.track in track_names]
        blockers_fail = [c for c in subset if c.severity == "blocker" and c.status in ("FAIL", "INVALID")]
        high_adv_fail = [c for c in subset if c.severity == "high_advisory" and c.status in ("FAIL", "INVALID")]
        adv_fail = [c for c in subset if c.severity == "advisory" and c.status in ("FAIL", "INVALID")]
        unconfigured = [c for c in subset if c.status == "UNCONFIGURED_EXPLICIT"]
        invalid = [c for c in subset if c.status == "INVALID"]
        passed = [c for c in subset if c.status == "PASS"]

        if require_nonempty and not subset:
            verdict = "INVALID"
        elif invalid:
            verdict = "INVALID"
        elif blockers_fail:
            verdict = "FAIL"
        elif high_adv_fail:
            verdict = "PARTIAL_PASS_WITH_HIGH_ADVISORIES" if partial_run else "PASS_WITH_HIGH_ADVISORIES"
        else:
            verdict = "PARTIAL_PASS" if partial_run else "PASS"

        return {
            "verdict": verdict,
            "total": len(subset),
            "passed": len(passed),
            "blocker_failures": len(blockers_fail),
            "high_advisory_failures": len(high_adv_fail),
            "advisory_failures": len(adv_fail),
            "invalid": len(invalid),
            "unconfigured_explicit": len(unconfigured),
            "failed_blocker_names": [c.name for c in blockers_fail],
            "failed_high_advisory_names": [c.name for c in high_adv_fail],
        }

    # Infra/calibration failures invalidate or block Stable release qualification.
    stable_summary = summarize_track({"stable", "infra"}, require_nonempty=True)
    experimental_summary = summarize_track({"experimental"}, require_nonempty=False)

    return {
        "schema": "bbt-infra-qual-scorecard/v1",
        "generated_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "profile": profile,
        "partial_run": partial_run,
        "seed": seed,
        "stable": stable_summary,
        "experimental": experimental_summary,
        "checks": [c.to_dict() for c in checks],
        "blind_spots": [b.to_dict() for b in blind_spots],
    }


def write_junit(checks: list[CheckRecord], out_path: Path) -> None:
    """Write combined JUnit XML across all qualification checks."""
    suite = ET.Element("testsuite", {
        "name": "bbtools-infra-qualification",
        "tests": str(len(checks)),
        "failures": str(sum(1 for c in checks if c.status in ("FAIL", "INVALID"))),
        "skipped": str(sum(1 for c in checks if c.status == "UNCONFIGURED_EXPLICIT")),
        "time": f"{sum(c.duration_s for c in checks):.3f}",
    })
    for c in checks:
        tc = ET.SubElement(suite, "testcase", {
            "classname": f"{c.track}.{c.stage}",
            "name": c.name,
            "time": f"{c.duration_s:.3f}",
        })
        if c.status in ("FAIL", "INVALID"):
            fail = ET.SubElement(tc, "failure", {"type": f"{c.severity}:{c.status}", "message": c.detail[:300]})
            fail.text = f"track={c.track} severity={c.severity} log={c.log_file}\n{c.detail}"
        elif c.status == "UNCONFIGURED_EXPLICIT":
            ET.SubElement(tc, "skipped", {"message": c.detail[:300]})
    tree = ET.ElementTree(suite)
    ET.indent(tree, space="  ")
    tree.write(out_path, encoding="utf-8", xml_declaration=True)


def write_evidence_bundle(
    out_dir: Path,
    env: EnvConfig,
    checks: list[CheckRecord],
    blind_spots: list[BlindSpot],
    *,
    profile: str,
    seed: int,
    selected_stages: list[str],
    started_at_utc: str,
    finished_at_utc: str,
    partial_run: bool = False,
    extra_artifacts: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Write manifest.json, scorecard.json, junit-qualification.xml, and verdict.md."""
    out_dir.mkdir(parents=True, exist_ok=True)
    scorecard = compute_scorecard(checks, blind_spots, profile=profile, seed=seed, partial_run=partial_run)

    manifest = {
        "schema": "bbt-infra-qual-manifest/v1",
        "profile": profile,
        "partial_run": partial_run,
        "seed": seed,
        "stages": selected_stages,
        "started_at_utc": started_at_utc,
        "finished_at_utc": finished_at_utc,
        "environment": env.to_manifest_dict(),
        "artifacts": {
            "scorecard": "scorecard.json",
            "junit": "junit-qualification.xml",
            "verdict": "verdict.md",
            **(extra_artifacts or {}),
        },
        "verdict_summary": {
            "stable": scorecard["stable"]["verdict"],
            "experimental": scorecard["experimental"]["verdict"],
        },
    }

    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (out_dir / "scorecard.json").write_text(json.dumps(scorecard, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    write_junit(checks, out_dir / "junit-qualification.xml")
    (out_dir / "verdict.md").write_text(render_verdict_md(manifest, scorecard), encoding="utf-8")
    return scorecard


def render_verdict_md(manifest: dict[str, Any], scorecard: dict[str, Any]) -> str:
    env = manifest["environment"]
    st = scorecard["stable"]
    ex = scorecard["experimental"]
    lines = [
        "# bbtools-infra 发布资格与纵深防御评估报告",
        "",
        f"- **Profile**：`{manifest['profile']}` | **Seed**：`{manifest['seed']}`",
        f"- **源码提交**：`{env['repo_head']}`（dirty=`{env['repo_dirty']}`，diff_sha256=`{env['tracked_diff_sha256'][:16]}...`）",
        f"- **Coroutine Pin**：`{env['coroutine_pin']}`（`{env['coroutine_dir']}`）",
        f"- **执行时间（UTC）**：`{manifest['started_at_utc']}` → `{manifest['finished_at_utc']}`",
        "",
        "## 一、总评结论（Stable 与 Experimental 严格分表）",
        "",
        "| 轨道 | 结论 | 总项 | 通过 | Blocker 失败 | High Advisory 失败 | 显式未配置 |",
        "|---|---|---:|---:|---:|---:|---:|",
        f"| **Stable (+ Infra 校准)** | **{st['verdict']}** | {st['total']} | {st['passed']} | {st['blocker_failures']} | {st['high_advisory_failures']} | {st['unconfigured_explicit']} |",
        f"| **Experimental (`mcp`/`consul`)** | **{ex['verdict']}** | {ex['total']} | {ex['passed']} | {ex['blocker_failures']} | {ex['high_advisory_failures']} | {ex['unconfigured_explicit']} |",
        "",
    ]

    def append_group(title: str, items: list[dict[str, Any]]) -> None:
        lines.append(f"## {title}")
        lines.append("")
        if not items:
            lines.append("无。")
            lines.append("")
            return
        lines.append("| 检查项 | 阶段 | 轨道 | 级别 | 状态 | 耗时(s) | 证据摘要 |")
        lines.append("|---|---|---|---|---|---:|---|")
        for c in items:
            detail = c["detail"].replace("|", "\\|").replace("\n", " ")[:180]
            lines.append(
                f"| `{c['name']}` | `{c['stage']}` | `{c['track']}` | `{c['severity']}` | "
                f"**{c['status']}** | {c['duration_s']:.2f} | {detail} |"
            )
        lines.append("")

    checks = scorecard["checks"]
    append_group("二、红线缺陷与校验失效（Blocker / INVALID）", [
        c for c in checks if c["status"] in ("FAIL", "INVALID") and c["severity"] == "blocker"
    ])
    append_group("三、高危告警（High Advisory）", [
        c for c in checks if c["status"] in ("FAIL", "INVALID") and c["severity"] == "high_advisory"
    ])
    append_group("四、全部检查明细", checks)

    lines.append("## 五、残余工具盲区台账（Residual Blind-Spot Ledger）")
    lines.append("")
    if not scorecard["blind_spots"]:
        lines.append("无已登记盲区。")
    else:
        lines.append("| ID | 影响范围 | 盲区原因 | 缓解或后续手段 |")
        lines.append("|---|---|---|---|")
        for b in scorecard["blind_spots"]:
            lines.append(f"| `{b['id']}` | {b['scope']} | {b['reason']} | {b['mitigation']} |")
    lines.append("")
    return "\n".join(lines)
