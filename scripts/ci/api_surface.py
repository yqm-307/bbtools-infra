#!/usr/bin/env python3
"""基于 Doxygen XML 的公开 API 基线生成与破坏性变更守门脚本（仅标准库）。

用法：
  生成基线：
    python3 -I scripts/ci/api_surface.py --generate \
      --xml-dir build-docs/xml --modules scripts/docs/modules.json \
      --baseline docs/api-surface.json

  校验基线（快照一致性）：
    python3 -I scripts/ci/api_surface.py --check \
      --xml-dir build-docs/xml --modules scripts/docs/modules.json \
      --baseline docs/api-surface.json

  校验相对可信 base 基线无未授权破坏（允许兼容新增，阻断任何 Stable 删除或改签名）：
    python3 -I scripts/ci/api_surface.py --check --allow-compatible-additions \
      --xml-dir build-docs/xml --modules scripts/docs/modules.json \
      --baseline /tmp/base-api-surface.json

退出码：
  0  通过（Stable 公开面无未授权破坏且满足基线要求；Experimental 变化仅输出信息不阻断）
  1  检测到 Stable 破坏性变更（删除/修改已冻结符号、头文件或模块）或 detail 泄漏
  2  检测到 Stable 兼容新增/弃用标注更新，但基线文件尚未刷新（未传 --allow-compatible-additions 时）
  3  参数或输入契约错误
"""
from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import re
import sys
import xml.etree.ElementTree as ET

SCHEMA_VERSION = 1
DETAIL_NS_RE = re.compile(r"(?:^|::)(?:[a-z0-9_]+_detail|detail)(?:::|$)")
DETAIL_SIG_RE = re.compile(r"(?:^|[^A-Za-z0-9_])(?:[a-z0-9_]+_detail|detail)::")


def norm_ws(text: str) -> str:
    s = " ".join((text or "").split())
    s = re.sub(r"\s*([(),<>:*&])\s*", r"\1", s)
    s = re.sub(r",", ", ", s)
    s = re.sub(
        r"\b(const|volatile|noexcept|override|final|virtual|static|inline|explicit|constexpr)\b",
        r" \1 ",
        s,
    )
    return " ".join(s.split())


def rel_header(loc_el: ET.Element | None) -> str:
    if loc_el is None:
        return ""
    raw = loc_el.get("declfile") or loc_el.get("file") or ""
    raw = raw.replace("\\", "/")
    idx = raw.find("bbt/infra/")
    if idx != -1:
        return raw[idx:]
    return raw


def module_of(header_path: str) -> str:
    parts = pathlib.PurePosixPath(header_path).parts
    if "bbt" in parts:
        parts = parts[parts.index("bbt") + 1:]
    if len(parts) >= 3:
        return parts[1]
    return parts[0] if len(parts) == 2 else "misc"


def is_deprecated(el: ET.Element) -> bool:
    """只检查当前元素自身的直接 detaileddescription 与类型/声明文本，避免将成员弃用误算到所属类。"""
    det = el.find("detaileddescription")
    if det is not None:
        for ss in det.iter("simplesect"):
            if ss.get("kind") == "deprecated":
                return True
        for xr in det.iter("xrefsect"):
            xid = xr.get("id", "")
            if xid.startswith("deprecated_"):
                return True
    for text in (el.findtext("type") or "", el.findtext("definition") or "", el.findtext("argsstring") or ""):
        if "deprecated" in text.lower() or "BBT_INFRA_DEPRECATED" in text:
            return True
    return False


def template_prefix(el: ET.Element) -> str:
    tpl = el.find("templateparamlist")
    if tpl is None:
        return ""
    params = []
    for p in tpl.findall("param"):
        ptype = norm_ws("".join((p.find("type").itertext() if p.find("type") is not None else [])))
        decl = norm_ws(p.findtext("declname") or "")
        defval = norm_ws("".join((p.find("defval").itertext() if p.find("defval") is not None else [])))
        item = f"{ptype} {decl}".strip() if decl else ptype
        if defval:
            item += f"={defval}"
        params.append(item)
    return f"template<{', '.join(params)}> "


def member_signature(member: ET.Element, owner: str) -> str:
    kind = member.get("kind", "")
    name = (member.findtext("name") or "").strip()
    if kind == "define":
        args = [p.findtext("defname") or "" for p in member.findall("param")]
        return f"#define {name}" + (f"({', '.join(a for a in args if a)})" if args else "")
    if kind == "enum":
        vals = []
        for ev in member.findall("enumvalue"):
            ename = (ev.findtext("name") or "").strip()
            init = norm_ws("".join(ev.find("initializer").itertext())) if ev.find("initializer") is not None else ""
            vals.append(f"{ename}{init}" if init else ename)
        strong = "class " if member.get("strong") == "yes" else ""
        return f"enum {strong}{name}{{{', '.join(vals)}}}"
    if kind == "typedef":
        t = norm_ws("".join(member.find("type").itertext())) if member.find("type") is not None else ""
        return f"using {name}={t}"
    if kind == "variable":
        t = norm_ws("".join(member.find("type").itertext())) if member.find("type") is not None else ""
        static = "static " if member.get("static") == "yes" else ""
        return norm_ws(f"{static}{t} {name}")
    if kind == "function":
        tpl = template_prefix(member)
        virt = "virtual " if member.get("virt") in ("virtual", "pure-virtual") else ""
        static = "static " if member.get("static") == "yes" else ""
        ret = norm_ws("".join(member.find("type").itertext())) if member.find("type") is not None else ""
        params = []
        for p in member.findall("param"):
            ptype = norm_ws("".join(p.find("type").itertext())) if p.find("type") is not None else ""
            defval = norm_ws("".join(p.find("defval").itertext())) if p.find("defval") is not None else ""
            params.append(f"{ptype}={defval}" if defval else ptype)
        qual = []
        if member.get("const") == "yes":
            qual.append("const")
        if member.get("virt") == "pure-virtual":
            qual.append("=0")
        args_raw = member.findtext("argsstring") or ""
        if "noexcept" in args_raw:
            qual.append("noexcept")
        tail = args_raw.split(")")[-1]
        if "&&" in tail:
            qual.append("&&")
        elif "&" in tail:
            qual.append("&")
        qstr = (" " + " ".join(qual)) if qual else ""
        prefix = f"{tpl}{static}{virt}{ret} ".strip()
        return norm_ws(f"{prefix} {name}({', '.join(params)}){qstr}")
    definition = (member.findtext("definition") or name).strip()
    if owner:
        definition = definition.replace(owner + "::", "")
    return norm_ws(definition)


def visible_member(member: ET.Element) -> bool:
    name = (member.findtext("name") or "").strip()
    if not name or name.startswith("__"):
        return False
    if member.get("prot", "public") != "public":
        return False
    return True


def is_public_class_section(sd: ET.Element) -> bool:
    kind = sd.get("kind", "")
    return kind.startswith("public") or kind == "user-defined"


def is_public_nonclass_section(sd: ET.Element) -> bool:
    return sd.get("kind", "") in ("define", "func", "enum", "typedef", "var", "user-defined")


def extract_surface(xml_dir: pathlib.Path, modules_cfg: dict) -> dict:
    if not xml_dir.is_dir() or not any(xml_dir.glob("*.xml")):
        raise ValueError(f"Doxygen XML 目录缺失或为空: {xml_dir}")

    stability_cfg = modules_cfg.get("stability", {})
    by_mod_headers: dict[str, set[str]] = {}
    by_mod_symbols: dict[str, dict[str, dict]] = {}
    detail_leaks: list[str] = []

    def check_sig_leaks(label: str, sig: str) -> None:
        if DETAIL_SIG_RE.search(sig):
            detail_leaks.append(f"{label} -> {sig}")

    def add_symbol(mod: str, key: str, entry: dict) -> None:
        for sig in entry["signatures"]:
            check_sig_leaks(entry["id"], sig)
        by_mod_symbols.setdefault(mod, {})
        if key in by_mod_symbols[mod]:
            existing = by_mod_symbols[mod][key]
            sigs = set(existing["signatures"])
            sigs.update(entry["signatures"])
            existing["signatures"] = sorted(sigs)
            existing["deprecated"] = existing["deprecated"] or entry["deprecated"]
        else:
            by_mod_symbols[mod][key] = entry

    for xml_file in sorted(xml_dir.glob("*.xml")):
        if xml_file.name == "index.xml":
            continue
        root = ET.parse(xml_file).getroot()
        for cd in root.findall("compounddef"):
            kind = cd.get("kind", "")
            cname = (cd.findtext("compoundname") or "").strip()
            hdr = rel_header(cd.find("location"))
            if kind in ("class", "struct"):
                if cd.get("prot") != "public" or "<" in cname:
                    continue
                if DETAIL_NS_RE.search(cname):
                    detail_leaks.append(cname)
                    continue
                if not hdr.startswith("bbt/infra/"):
                    continue
                mod = module_of(hdr)
                by_mod_headers.setdefault(mod, set()).add(hdr)
                bases = sorted(norm_ws(b.text or "") for b in cd.findall("basecompoundref") if (b.text or "").strip())
                tpl = template_prefix(cd)
                class_sig = norm_ws(f"{tpl}{kind} {cname}" + (f" : {', '.join(bases)}" if bases else ""))
                add_symbol(mod, f"{kind}:{cname}", {
                    "id": cname,
                    "kind": kind,
                    "header": hdr,
                    "signatures": [class_sig],
                    "deprecated": is_deprecated(cd),
                })
                for sd in cd.findall("sectiondef"):
                    if not is_public_class_section(sd):
                        continue
                    for m in sd.findall("memberdef"):
                        if not visible_member(m):
                            continue
                        mname = (m.findtext("name") or "").strip()
                        mkind = m.get("kind", "")
                        # 仅收录公开虚析构契约（如 IConnection::~IConnection），普通非虚析构不产生噪声
                        if mname.startswith("~") and m.get("virt") not in ("virtual", "pure-virtual"):
                            continue
                        mhdr = rel_header(m.find("location")) or hdr
                        add_symbol(mod, f"member:{mkind}:{cname}::{mname}", {
                            "id": f"{cname}::{mname}",
                            "kind": mkind,
                            "header": mhdr,
                            "signatures": [member_signature(m, cname)],
                            "deprecated": is_deprecated(m),
                        })
            elif kind == "file":
                if not hdr.startswith("bbt/infra/") or hdr.endswith("/Udp.hpp"):
                    continue
                mod = module_of(hdr)
                by_mod_headers.setdefault(mod, set()).add(hdr)
                for sd in cd.findall("sectiondef"):
                    if not is_public_nonclass_section(sd):
                        continue
                    for m in sd.findall("memberdef"):
                        if not visible_member(m):
                            continue
                        mname = (m.findtext("name") or "").strip()
                        mkind = m.get("kind", "")
                        if DETAIL_NS_RE.search(mname):
                            detail_leaks.append(mname)
                            continue
                        add_symbol(mod, f"file:{mkind}:{hdr}:{mname}", {
                            "id": f"{hdr}::{mname}" if mkind == "define" else mname,
                            "kind": mkind,
                            "header": hdr,
                            "signatures": [member_signature(m, "")],
                            "deprecated": is_deprecated(m),
                        })
            elif kind == "namespace":
                if DETAIL_NS_RE.search(cname):
                    continue
                for sd in cd.findall("sectiondef"):
                    if not is_public_nonclass_section(sd):
                        continue
                    for m in sd.findall("memberdef"):
                        if not visible_member(m):
                            continue
                        mhdr = rel_header(m.find("location"))
                        if not mhdr.startswith("bbt/infra/"):
                            continue
                        mod = module_of(mhdr)
                        by_mod_headers.setdefault(mod, set()).add(mhdr)
                        mname = (m.findtext("name") or "").strip()
                        mkind = m.get("kind", "")
                        full_id = f"{cname}::{mname}" if cname else mname
                        if DETAIL_NS_RE.search(full_id):
                            detail_leaks.append(full_id)
                            continue
                        add_symbol(mod, f"ns:{mkind}:{full_id}", {
                            "id": full_id,
                            "kind": mkind,
                            "header": mhdr,
                            "signatures": [member_signature(m, cname)],
                            "deprecated": is_deprecated(m),
                        })

    if detail_leaks:
        raise RuntimeError(f"检测到内部 detail 符号或签名泄漏进公开 API: {sorted(set(detail_leaks))[:10]}")

    all_mods = sorted(set(by_mod_headers) | set(by_mod_symbols))
    stable_out = {}
    experimental_out = {}
    for mod in all_mods:
        tier = stability_cfg.get(mod, "stable")
        headers = sorted(by_mod_headers.get(mod, set()))
        syms = by_mod_symbols.get(mod, {})
        if tier == "experimental":
            ordered = {k: syms[k] for k in sorted(syms)}
            digest = hashlib.sha256(
                json.dumps(ordered, ensure_ascii=False, sort_keys=True).encode("utf-8")
            ).hexdigest()[:16]
            experimental_out[mod] = {
                "headers": headers,
                "symbol_count": len(syms),
                "signature_digest": digest,
            }
        else:
            stable_out[mod] = {
                "headers": headers,
                "symbols": {k: syms[k] for k in sorted(syms)},
            }

    return {
        "schema_version": SCHEMA_VERSION,
        "stability": {m: stability_cfg.get(m, "stable") for m in all_mods},
        "stable": stable_out,
        "experimental": experimental_out,
    }


def compare_surfaces(baseline: dict, current: dict) -> tuple[list[str], list[str], list[str]]:
    """返回 (breaking, compatible_updates, experimental_notes)。"""
    breaking: list[str] = []
    compatible: list[str] = []
    exp_notes: list[str] = []

    base_stable = baseline.get("stable", {})
    curr_stable = current.get("stable", {})

    for mod in sorted(set(base_stable) - set(curr_stable)):
        breaking.append(f"[module removed] stable 模块 '{mod}' 被移除")
    for mod in sorted(set(curr_stable) - set(base_stable)):
        compatible.append(f"[module added] 新增 stable 模块 '{mod}'")

    for mod in sorted(set(base_stable) & set(curr_stable)):
        bh = set(base_stable[mod].get("headers", []))
        ch = set(curr_stable[mod].get("headers", []))
        for h in sorted(bh - ch):
            breaking.append(f"[header removed] ({mod}) {h}")
        for h in sorted(ch - bh):
            compatible.append(f"[header added] ({mod}) {h}")

        bs = base_stable[mod].get("symbols", {})
        cs = curr_stable[mod].get("symbols", {})
        for key in sorted(set(bs) - set(cs)):
            b = bs[key]
            breaking.append(f"[symbol removed] ({mod}) {b['header']}: {b['kind']} {b['id']}")
        for key in sorted(set(cs) - set(bs)):
            c = cs[key]
            compatible.append(f"[symbol added] ({mod}) {c['header']}: {c['kind']} {c['id']}")
        for key in sorted(set(bs) & set(cs)):
            b, c = bs[key], cs[key]
            if b["header"] != c["header"]:
                breaking.append(f"[header moved] ({mod}) {b['id']}: {b['header']} -> {c['header']}")
            base_sigs = set(b.get("signatures", []))
            curr_sigs = set(c.get("signatures", []))
            removed_sigs = sorted(base_sigs - curr_sigs)
            added_sigs = sorted(curr_sigs - base_sigs)
            if removed_sigs:
                breaking.append(
                    f"[signature changed] ({mod}) {b['header']} {b['id']}: "
                    f"removed={removed_sigs} added={added_sigs}"
                )
            elif added_sigs:
                compatible.append(
                    f"[overload added] ({mod}) {c['header']} {c['id']}: added={added_sigs}"
                )
            if bool(b.get("deprecated")) != bool(c.get("deprecated")):
                compatible.append(
                    f"[deprecated toggled] ({mod}) {c['header']} {c['id']}: "
                    f"{bool(b.get('deprecated'))} -> {bool(c.get('deprecated'))}"
                )

    base_exp = baseline.get("experimental", {})
    curr_exp = current.get("experimental", {})
    if base_exp != curr_exp:
        for mod in sorted(set(base_exp) | set(curr_exp)):
            if base_exp.get(mod) != curr_exp.get(mod):
                exp_notes.append(f"[experimental changed (non-blocking)] {mod}")

    return breaking, compatible, exp_notes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="bbtools-infra 公开 API 基线生成与守门")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--generate", action="store_true", help="从 Doxygen XML 生成/刷新基线 JSON")
    mode.add_argument("--check", action="store_true", help="对照基线检查公开 API 破坏性变更")
    parser.add_argument("--xml-dir", required=True, help="Doxygen XML 输出目录")
    parser.add_argument("--modules", required=True, help="scripts/docs/modules.json 路径")
    parser.add_argument("--baseline", required=True, help="基线 JSON 路径")
    parser.add_argument(
        "--allow-compatible-additions",
        action="store_true",
        help="与可信 base 基线比较时放行 Stable 兼容新增/弃用标注，只阻断 BREAKING 删除或改签名",
    )
    parser.add_argument(
        "--allow-breaking",
        action="store_true",
        help="显式放行破坏性变更（仅在受控维护者授权豁免时由 CI 传入）",
    )
    args = parser.parse_args(argv)

    try:
        modules_cfg = json.loads(pathlib.Path(args.modules).read_text(encoding="utf-8"))
        current = extract_surface(pathlib.Path(args.xml_dir), modules_cfg)
    except RuntimeError as exc:
        print(f"api-surface: FAIL: {exc}", file=sys.stderr)
        return 1
    except (OSError, ValueError, ET.ParseError) as exc:
        print(f"api-surface: ERROR: {exc}", file=sys.stderr)
        return 3

    baseline_path = pathlib.Path(args.baseline)
    if args.generate:
        baseline_path.parent.mkdir(parents=True, exist_ok=True)
        baseline_path.write_text(
            json.dumps(current, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )
        stable_syms = sum(len(v["symbols"]) for v in current["stable"].values())
        print(
            f"api-surface: generated {baseline_path} "
            f"(stable_modules={len(current['stable'])}, stable_symbols={stable_syms}, "
            f"experimental_modules={len(current['experimental'])})"
        )
        return 0

    try:
        baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        print(f"api-surface: ERROR: 无法读取基线 {baseline_path}: {exc}", file=sys.stderr)
        return 3

    breaking, compatible, exp_notes = compare_surfaces(baseline, current)
    for note in exp_notes:
        print(f"api-surface: INFO: {note}")

    if breaking:
        for item in breaking:
            print(f"api-surface: BREAKING: {item}", file=sys.stderr)
        if not args.allow_breaking:
            print(
                f"api-surface: FAIL: 检测到 {len(breaking)} 项 Stable 破坏性变更。"
                "请先走 docs/stability.md 弃用流程（或经维护者显式授权）。",
                file=sys.stderr,
            )
            return 1
        print(f"api-surface: WARN: --allow-breaking 放行了 {len(breaking)} 项破坏性变更")

    if compatible and not args.allow_compatible_additions:
        for item in compatible:
            print(f"api-surface: UPDATE: {item}")
        print(
            f"api-surface: 基线需刷新（{len(compatible)} 项兼容新增/弃用状态变更）。"
            "请运行 `python3 -I scripts/ci/api_surface.py --generate ...` 同步 docs/api-surface.json。",
            file=sys.stderr,
        )
        return 2

    stable_syms = sum(len(v["symbols"]) for v in current["stable"].values())
    print(f"api-surface: OK (stable_modules={len(current['stable'])}, stable_symbols={stable_syms})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
