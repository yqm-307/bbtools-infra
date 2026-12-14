#!/usr/bin/env python3
"""scripts/ci/api_surface.py 离线单测（仅标准库）。"""
from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
SCRIPT = os.path.normpath(os.path.join(HERE, "..", "api_surface.py"))
REPO_ROOT = pathlib.Path(HERE).resolve().parents[2]

MODULES_CFG = {
    "project": "bbtools-infra",
    "stability": {
        "net": "stable",
        "mcp": "experimental",
    },
    "modules": {
        "net": "net",
        "mcp": "mcp",
    },
}


def make_xml(td: pathlib.Path, *, net_func_args: str = "int", net_extra_func: bool = False,
             net_comment: str = "doc v1", net_deprecated: bool = False,
             include_user_defined: bool = True, virtual_dtor: bool = True,
             mcp_func_args: str = "int", leak_detail: bool = False,
             leak_sig_detail: bool = False) -> pathlib.Path:
    xml_dir = td / "xml"
    xml_dir.mkdir(parents=True, exist_ok=True)
    dep_xml = '<xrefsect id="deprecated_1_deprecated000001"><xreftitle>Deprecated</xreftitle></xrefsect>' if net_deprecated else ""
    extra_xml = (
        '<memberdef kind="function" prot="public" static="no" const="yes" virt="non-virtual">'
        '<type>int</type><name>Extra</name><argsstring>() const</argsstring>'
        '<location file="bbt/infra/net/Foo.hpp" line="25"/>'
        '</memberdef>'
    ) if net_extra_func else ""
    dtor_virt = "virtual" if virtual_dtor else "non-virtual"
    dtor_xml = (
        f'<memberdef kind="function" prot="public" static="no" const="no" virt="{dtor_virt}">'
        '<type></type><name>~Foo</name><argsstring>()=default</argsstring>'
        '<location file="bbt/infra/net/Foo.hpp" line="12"/>'
        '</memberdef>'
    )
    ud_xml = (
        '<sectiondef kind="user-defined">'
        '<header>核心请求入口</header>'
        '<memberdef kind="function" prot="public" static="no" const="no" virt="non-virtual">'
        '<type>int</type><name>GroupedGet</name><argsstring>(int id)</argsstring>'
        '<param><type>int</type><declname>id</declname></param>'
        '<location file="bbt/infra/net/Foo.hpp" line="28"/>'
        '</memberdef>'
        '<memberdef kind="function" prot="private" static="no" const="no" virt="non-virtual">'
        '<type>void</type><name>HiddenHelper</name><argsstring>()</argsstring>'
        '<location file="bbt/infra/net/Foo.hpp" line="29"/>'
        '</memberdef>'
        '</sectiondef>'
    ) if include_user_defined else ""
    sig_param = "detail::InternalScope&amp;" if leak_sig_detail else net_func_args
    (xml_dir / "class_foo.xml").write_text(
        f'''<?xml version='1.0' encoding='UTF-8'?>
<doxygen>
  <compounddef id="class_foo" kind="class" prot="public">
    <compoundname>bbt::infra::net::Foo</compoundname>
    <briefdescription><para>{net_comment}</para></briefdescription>
    <location file="bbt/infra/net/Foo.hpp" line="10"/>
    <sectiondef kind="public-func">
      {dtor_xml}
      <memberdef kind="function" prot="public" static="no" const="no" virt="non-virtual">
        <type>void</type>
        <name>Run</name>
        <param><type>{sig_param}</type><declname>x</declname></param>
        <argsstring>({sig_param} x)</argsstring>
        <briefdescription><para>{net_comment}</para></briefdescription>
        <detaileddescription>{dep_xml}</detaileddescription>
        <location file="bbt/infra/net/Foo.hpp" line="20"/>
      </memberdef>
      {extra_xml}
    </sectiondef>
    {ud_xml}
  </compounddef>
</doxygen>
''',
        encoding="utf-8",
    )
    (xml_dir / "class_mcp.xml").write_text(
        f'''<?xml version='1.0' encoding='UTF-8'?>
<doxygen>
  <compounddef id="class_mcp" kind="class" prot="public">
    <compoundname>bbt::infra::mcp::Server</compoundname>
    <location file="bbt/infra/mcp/Server.hpp" line="10"/>
    <sectiondef kind="public-func">
      <memberdef kind="function" prot="public" static="no" const="no" virt="non-virtual">
        <type>void</type>
        <name>Serve</name>
        <param><type>{mcp_func_args}</type><declname>v</declname></param>
        <argsstring>({mcp_func_args} v)</argsstring>
        <location file="bbt/infra/mcp/Server.hpp" line="15"/>
      </memberdef>
    </sectiondef>
  </compounddef>
</doxygen>
''',
        encoding="utf-8",
    )
    if leak_detail:
        (xml_dir / "class_detail.xml").write_text(
            '''<?xml version='1.0' encoding='UTF-8'?>
<doxygen>
  <compounddef id="class_detail" kind="class" prot="public">
    <compoundname>bbt::infra::net::detail::Secret</compoundname>
    <location file="bbt/infra/net/Foo.hpp" line="5"/>
  </compounddef>
</doxygen>
''',
            encoding="utf-8",
        )
    return xml_dir


class ApiSurfaceTests(unittest.TestCase):
    def _run(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-I", SCRIPT, *args],
            capture_output=True, text=True, check=False,
        )

    def test_comment_only_change_passes_without_diff(self):
        with tempfile.TemporaryDirectory() as raw:
            td = pathlib.Path(raw)
            mods = td / "modules.json"
            mods.write_text(json.dumps(MODULES_CFG), encoding="utf-8")
            base = td / "api-surface.json"
            xml1 = make_xml(td / "r1", net_comment="old comment")
            self.assertEqual(
                self._run("--generate", "--xml-dir", str(xml1), "--modules", str(mods), "--baseline", str(base)).returncode,
                0,
            )
            xml2 = make_xml(td / "r2", net_comment="completely rewritten doc comment")
            res = self._run("--check", "--xml-dir", str(xml2), "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_user_defined_group_and_virtual_dtor_captured_and_protected(self):
        with tempfile.TemporaryDirectory() as raw:
            td = pathlib.Path(raw)
            mods = td / "modules.json"
            mods.write_text(json.dumps(MODULES_CFG), encoding="utf-8")
            base = td / "api-surface.json"
            xml1 = make_xml(td / "r1", include_user_defined=True, virtual_dtor=True)
            self.assertEqual(
                self._run("--generate", "--xml-dir", str(xml1), "--modules", str(mods), "--baseline", str(base)).returncode,
                0,
            )
            data = json.loads(base.read_text(encoding="utf-8"))
            syms = data["stable"]["net"]["symbols"]
            self.assertIn("member:function:bbt::infra::net::Foo::GroupedGet", syms)
            self.assertNotIn("member:function:bbt::infra::net::Foo::HiddenHelper", syms)
            self.assertIn("member:function:bbt::infra::net::Foo::~Foo", syms)

            # 删除 user-defined 分组内公开函数必须触发 BREAKING
            xml2 = make_xml(td / "r2", include_user_defined=False, virtual_dtor=True)
            res = self._run("--check", "--xml-dir", str(xml2), "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res.returncode, 1)
            self.assertIn("GroupedGet", res.stderr)

            # 取消虚析构必须触发 BREAKING
            xml3 = make_xml(td / "r3", include_user_defined=True, virtual_dtor=False)
            res3 = self._run("--check", "--xml-dir", str(xml3), "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res3.returncode, 1)
            self.assertIn("~Foo", res3.stderr)

    def test_member_deprecated_does_not_mark_enclosing_class_deprecated(self):
        with tempfile.TemporaryDirectory() as raw:
            td = pathlib.Path(raw)
            mods = td / "modules.json"
            mods.write_text(json.dumps(MODULES_CFG), encoding="utf-8")
            base = td / "api-surface.json"
            xml = make_xml(td / "r1", net_deprecated=True)
            self.assertEqual(
                self._run("--generate", "--xml-dir", str(xml), "--modules", str(mods), "--baseline", str(base)).returncode,
                0,
            )
            syms = json.loads(base.read_text(encoding="utf-8"))["stable"]["net"]["symbols"]
            self.assertTrue(syms["member:function:bbt::infra::net::Foo::Run"]["deprecated"])
            self.assertFalse(syms["class:bbt::infra::net::Foo"]["deprecated"])

    def test_stable_signature_change_blocks_with_exit_1(self):
        with tempfile.TemporaryDirectory() as raw:
            td = pathlib.Path(raw)
            mods = td / "modules.json"
            mods.write_text(json.dumps(MODULES_CFG), encoding="utf-8")
            base = td / "api-surface.json"
            xml1 = make_xml(td / "r1", net_func_args="int")
            self.assertEqual(
                self._run("--generate", "--xml-dir", str(xml1), "--modules", str(mods), "--baseline", str(base)).returncode,
                0,
            )
            xml2 = make_xml(td / "r2", net_func_args="std::string")
            res = self._run("--check", "--allow-compatible-additions", "--xml-dir", str(xml2), "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res.returncode, 1, res.stdout + res.stderr)
            self.assertIn("BREAKING", res.stderr)

    def test_stable_compatible_addition_behavior_with_and_without_flag(self):
        with tempfile.TemporaryDirectory() as raw:
            td = pathlib.Path(raw)
            mods = td / "modules.json"
            mods.write_text(json.dumps(MODULES_CFG), encoding="utf-8")
            base = td / "api-surface.json"
            xml1 = make_xml(td / "r1")
            self.assertEqual(
                self._run("--generate", "--xml-dir", str(xml1), "--modules", str(mods), "--baseline", str(base)).returncode,
                0,
            )
            xml2 = make_xml(td / "r2", net_extra_func=True)
            res = self._run("--check", "--xml-dir", str(xml2), "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res.returncode, 2, res.stdout + res.stderr)
            res_base = self._run(
                "--check", "--allow-compatible-additions",
                "--xml-dir", str(xml2), "--modules", str(mods), "--baseline", str(base),
            )
            self.assertEqual(res_base.returncode, 0, res_base.stdout + res_base.stderr)

    def test_experimental_signature_change_reports_info_and_does_not_block(self):
        with tempfile.TemporaryDirectory() as raw:
            td = pathlib.Path(raw)
            mods = td / "modules.json"
            mods.write_text(json.dumps(MODULES_CFG), encoding="utf-8")
            base = td / "api-surface.json"
            xml1 = make_xml(td / "r1", mcp_func_args="int")
            self.assertEqual(
                self._run("--generate", "--xml-dir", str(xml1), "--modules", str(mods), "--baseline", str(base)).returncode,
                0,
            )
            xml2 = make_xml(td / "r2", mcp_func_args="double")
            res = self._run("--check", "--xml-dir", str(xml2), "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
            self.assertIn("experimental changed (non-blocking)", res.stdout)

    def test_detail_namespace_and_signature_leak_fails(self):
        with tempfile.TemporaryDirectory() as raw:
            td = pathlib.Path(raw)
            mods = td / "modules.json"
            mods.write_text(json.dumps(MODULES_CFG), encoding="utf-8")
            base = td / "api-surface.json"
            res1 = self._run("--generate", "--xml-dir", str(make_xml(td / "r1", leak_detail=True)),
                             "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res1.returncode, 1)
            res2 = self._run("--generate", "--xml-dir", str(make_xml(td / "r2", leak_sig_detail=True)),
                             "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res2.returncode, 1)
            self.assertIn("detail", res2.stderr)

    def test_public_error_details_symbol_is_not_flagged_as_detail_leak(self):
        with tempfile.TemporaryDirectory() as raw:
            td = pathlib.Path(raw)
            mods = td / "modules.json"
            mods.write_text(json.dumps(MODULES_CFG), encoding="utf-8")
            base = td / "api-surface.json"
            xml = make_xml(td / "r1")
            (xml / "struct_error_details.xml").write_text(
                '''<?xml version='1.0' encoding='UTF-8'?>
<doxygen>
  <compounddef id="struct_error_details" kind="struct" prot="public">
    <compoundname>bbt::infra::net::ErrorDetails</compoundname>
    <location file="bbt/infra/net/Foo.hpp" line="30"/>
  </compounddef>
</doxygen>
''',
                encoding="utf-8",
            )
            res = self._run("--generate", "--xml-dir", str(xml), "--modules", str(mods), "--baseline", str(base))
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_repo_baseline_covers_core_grouped_http_and_net_symbols(self):
        baseline_file = REPO_ROOT / "docs" / "api-surface.json"
        if not baseline_file.is_file():
            self.skipTest("docs/api-surface.json not yet generated")
        data = json.loads(baseline_file.read_text(encoding="utf-8"))
        http_syms = data["stable"]["http"]["symbols"]
        net_syms = data["stable"]["net"]["symbols"]
        for key in (
            "member:function:bbt::infra::http::Client::Get",
            "member:function:bbt::infra::http::Client::Post",
            "member:function:bbt::infra::http::ClientOptions::SetTimeout",
            "member:function:bbt::infra::http::RequestOptions::SetTimeout",
        ):
            self.assertIn(key, http_syms, f"missing grouped HTTP public API: {key}")
        self.assertIn("member:function:bbt::infra::net::IConnection::~IConnection", net_syms)


if __name__ == "__main__":
    unittest.main()
