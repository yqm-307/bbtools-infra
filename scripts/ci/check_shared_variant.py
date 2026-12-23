#!/usr/bin/env python3
"""Check the generated variant graph and the real ELF/PE link surface."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path
import re
import subprocess


BASE = {"bbt_infra_common", "bbt_infra_net", "bbt_infra_http_net", "bbt_infra_rpc_net"}
FULL_ONLY = {
    "bbt_infra_config", "bbt_infra_mongo", "bbt_infra_redis_net", "bbt_infra_consul",
    "bbt_infra_mcp_core", "bbt_infra_mcp_stdio", "bbt_infra_mcp_http", "bbt_infra_mcp_schema",
    "bbt_infra_boost_json", "bbt_infra_internal_debug",
}
EXPORTS = ("MakeError", "NativeSocket", "CoRead", "TlsSource", "TlsAcceptor", "CoRpcClient", "DecodeSessionFrame")
PRIVATE = ("EngineTestAccess", "ConnectionTestAccess", "ServerTestAccess", "SetAttemptIdBarrierForTest")
# Match the owning class too, so unrelated symbols cannot satisfy these checks.
API_MEMBERS = (
    ("net", "Connection", "TryRead"),
    ("net", "NativeSocket", "Open"),
    ("net", "NativeSocket", "Close"),
    ("net", "Engine", "_CommitCreated"),  # Link support for the public Engine::Create template.
    ("rpc", "ReplyCompletion", "Complete"),
    ("rpc", "CoRpcClient", "Create"),
    ("rpc", "RpcInvoker", "Expired"),
)
INTERNAL_MEMBERS = (
    ("net", "Connection", "ArmReadOwner"),
    ("net", "Connection", "ArmWriteOwner"),
    ("net", "NativeSocket", "IsTcp"),
    ("net", "Engine", "CoWaitAccepted"),
    *(("net", "Buffer", method) for method in ("_Append", "_RequireReadable", "_Fail", "_CopyBytes", "_Consume")),
    ("http", "Client", "_BeginClose"),
    ("rpc", "ReplyCompletion", "MarkTerminalForReject"),
    *(("config", "Value", method) for method in ("EqualsIgnoreCase", "Fnv1a64", "Fnv1a64Hex")),
    *(("redis", "CoRedisCli", method) for method in (
        "_CloseConnection", "StreamHealthy", "LeaseConnection", "PublishPoolSessionSettlement")),
    *(("redis", "CoRedisPool", method) for method in ("_CloseConnections", "_BeginClose", "Acquire")),
    *(("redis", "RedisSession", method) for method in (
        "ExecuteChecked", "CloseLease", "ExecutePipeline", "CheckPipelineAdmission")),
    ("redis", "RedisTransaction", "ExecuteStatus"),
    ("redis", "RedisTransaction", "Execute"),
)
# ELF symbols do not encode member access. Match private overloads by owner and
# distinguishing signature prefix (NativeSocket's argument type is an alias).
ELF_INTERNAL_CONSTRUCTORS = (
    ("net", "NativeSocket", r"[^,()]+, bbt::infra::net::AddressFamily, bbt::infra::net::SocketType\)"),
    ("net", "Buffer", r"std::shared_ptr<void>"),
    ("http", "Client", r"std::shared_ptr<"),
    ("http", "Server", r"std::shared_ptr<"),
    ("rpc", "CoRpcClient", r"std::shared_ptr<"),
    ("rpc", "RpcInvoker", r"std::weak_ptr<"),
    ("rpc", "CoRpcServer", r"std::shared_ptr<"),
    ("rpc", "AdmissionLease", r"std::shared_ptr<"),
    ("rpc", "AdmissionQueue", r"std::shared_ptr<"),
    ("config", "FileSource", r"std::(?:__cxx11::)?basic_string<"),
    ("config", "Watcher", r"std::shared_ptr<"),
    ("consul", "Client", r"std::shared_ptr<"),
    ("mongo", "Bson", r"bbt::infra::mongo::Document,"),
    *(("mongo", owner, r"std::shared_ptr<") for owner in ("ChangeStream", "Cursor", "Database", "MongoClient", "Session")),
    *(("redis", owner, r"std::shared_ptr<") for owner in (
        "CoRedisCli", "CoRedisPool", "RedisPipeline", "RedisSession", "RedisTransaction")),
    ("redis", "RedisSubscription", r"std::unique_ptr<"),
    ("mcp", "JsonValue", r"std::unique_ptr<"),
    ("mcp", "InputRequired", r"\)"),
    ("mcp", "ResourceContents", r"std::(?:__cxx11::)?basic_string<"),
    ("mcp", "McpHttpTransport", r"std::shared_ptr<"),
    ("mcp", "McpServer", r"bbt::infra::mcp::ServerOptions"),
    ("mcp", "McpStdioTransport", r"std::shared_ptr<"),
)
# Engine::Create instantiates in the consumer; it needs this private member.
PE_TEMPLATE_SUPPORT = {"?_CommitCreated@Engine@net@infra@bbt"}
# CoWait.hpp re-exports this pinned upstream type. Count all out-of-line public
# overloads, not just Create, and reject any extra member exports on that owner.
PE_COWAITER_MEMBERS = Counter({
    "??0": 1, "??1": 1, "?Create": 1, "?Notify": 2, "?Wait": 5,
    "?WaitWithCallback": 2, "?WaitWithTimeout": 1, "?WaitWithTimeoutAndCallback": 1,
})


def run(*args):
    return subprocess.check_output(args, text=True, errors="replace", timeout=60)


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def member_export(module, owner, method, windows):
    if windows:
        return f"?{method}@{owner}@{module}@infra@bbt@@"
    return f"bbt::infra::{module}::{owner}::{method}("


def pe_export_symbols(exports):
    return re.findall(r"^\s+\d+\s+[0-9A-Fa-f]+\s+[0-9A-Fa-f]+\s+(\?\S+)", exports, re.M)


def check_pe_cowaiter(exports, binary):
    members = Counter()
    for symbol in pe_export_symbols(exports):
        match = re.fullmatch(r"(\?\?[^@]+|\?\w+@)CoWaiter@sync@co@bbt@@.*", symbol)
        if match:
            members[match[1].rstrip("@")] += 1
    require(members == PE_COWAITER_MEMBERS,
            f"CoWaiter export mismatch in {binary}: missing={dict(PE_COWAITER_MEMBERS - members)}, "
            f"unexpected={dict(members - PE_COWAITER_MEMBERS)}")


def private_exports(exports, windows):
    leaked = {name for name in PRIVATE if name in exports}
    if windows:
        # MSVC's x64 member-function encoding uses A–H for private access.
        # Inspect the symbol owner (not its parameter types), and leave the
        # separately pinned bbt::co bridge to its own checks.
        for symbol in pe_export_symbols(exports):
            owner, _, encoding = symbol.partition("@@")
            if (owner.endswith("@infra@bbt") and encoding[:1] in tuple("ABCDEFGH")
                    and owner not in PE_TEMPLATE_SUPPORT):
                leaked.add(symbol)
    else:
        for member in INTERNAL_MEMBERS:
            prefix = member_export(*member, windows=False)
            if prefix in exports:
                leaked.add(prefix)
        for module, owner, signature in ELF_INTERNAL_CONSTRUCTORS:
            prefix = member_export(module, owner, owner, windows=False)
            if re.search(re.escape(prefix) + signature, exports):
                leaked.add(prefix)
        if "bbt::infra::result<void>::RequireErr()" in exports:
            leaked.add("bbt::infra::result<void>::RequireErr()")
    return sorted(leaked)


def reachable(graph, target):
    names = dict(re.findall(r'"(node\d+)"\s*\[\s*label\s*=\s*"([^"\\]+)', graph))
    roots = [node for node, name in names.items() if name == target]
    require(len(roots) == 1, f"expected one node for {target}: {roots}")
    edges = defaultdict(set)
    for source, dest in re.findall(r'"(node\d+)"\s*->\s*"(node\d+)"', graph):
        edges[source].add(dest)
    seen = set()
    pending = roots
    while pending:
        node = pending.pop()
        if node not in seen:
            seen.add(node)
            pending.extend(edges[node] - seen)
    return {names[node] for node in seen}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", choices=("lite", "full"), required=True)
    parser.add_argument("--library", type=Path, required=True)
    parser.add_argument("--graph", type=Path, required=True)
    parser.add_argument("--closure", type=Path, required=True)
    parser.add_argument("--extra", choices=sorted(FULL_ONLY), action="append", default=[])
    parser.add_argument("--dumpbin", default="dumpbin")
    args = parser.parse_args()
    target = f"bbt_infra_{args.variant}"
    other = "bbt_infra_full" if args.variant == "lite" else "bbt_infra_lite"
    closure = dict(line.split("=", 1) for line in args.closure.read_text(encoding="utf-8").splitlines())
    dependencies = reachable(args.graph.read_text(encoding="utf-8"), target)
    modules = set(closure["modules"].split(";"))
    expected = BASE | set(args.extra)
    require(args.variant == "full" or not args.extra, "lite cannot include optional modules")
    require(modules == expected, f"{target}: actual modules={sorted(modules)}, expected={sorted(expected)}")
    require(other not in dependencies and other not in closure["interface"], f"cross-variant edge: {other}")
    if args.variant == "lite":
        require(not (FULL_ONLY & dependencies), f"optional graph dependency in lite: {FULL_ONLY & dependencies}")
    require({"bbt_coroutine", "bbt_infra_rpc_proto", "OpenSSL::SSL"} <= dependencies,
            f"missing required dependency in {target}: {sorted(dependencies)}")

    binary = str(args.library)
    windows = args.library.suffix.lower() == ".dll"
    if windows:
        require(args.library.with_suffix(".lib").is_file(), "missing Windows import library")
        command = (args.dumpbin, "/nologo")
        imports = "\n".join(re.findall(r"^\s+([\w.-]+\.dll)\s*$", run(*command, "/dependents", binary), re.M | re.I))
        exports = run(*command, "/exports", binary)
        require("bbt_coroutine.dll" not in imports.lower() and "bbt_coroutine" not in closure["interface"],
                "Windows must embed coroutine without a separate DLL or consumer archive")
    else:
        imports = "\n".join(re.findall(r"NEEDED.*\[([^]]+)\]", run("readelf", "-d", binary)))
        exports = run("nm", "-DC", "--defined-only", binary)
    require(bool(imports), f"no native import/dependency list found for {binary}")
    require(other not in imports.lower(), f"cross-variant binary dependency: {other}")
    http_get = "?Get@Client@http@infra@bbt" if windows else "bbt::infra::http::Client::Get"
    require(all(name in exports for name in EXPORTS) and "Engine" in exports and http_get in exports,
            f"missing public common/net/HTTP/RPC/TLS export in {binary}")
    for module, owner, method in API_MEMBERS:
        require(member_export(module, owner, method, windows) in exports,
                f"missing public export {owner}::{method} in {binary}")
    leaked = private_exports(exports, windows)
    require(not leaked, f"private symbols exported in {binary}: {', '.join(leaked)}")
    if windows:
        check_pe_cowaiter(exports, binary)
    if args.variant == "lite":
        require(not re.search(r"mongo|hiredis|redis|consul|mcp", imports, re.I), f"lite binary imports optional module: {imports}")
        require(not re.search(r"::(?:mongo|redis|consul|mcp)::|@(?:mongo|redis|consul|mcp)@infra@bbt", exports),
                f"lite exports optional module symbols: {binary}")
    print(f"{target}: graph, native imports, and representative public/private symbols passed")
    print(f"modules: {', '.join(sorted(modules))}\nimports:\n{imports}")


if __name__ == "__main__":
    main()
