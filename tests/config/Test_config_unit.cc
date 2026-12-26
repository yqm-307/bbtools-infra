#define BOOST_TEST_DYN_LINK
#define BOOST_TEST_MAIN
#include <boost/test/included/unit_test.hpp>

#include <cstdlib>
#include <fstream>
#include <initializer_list>
#include <string>
#include <unistd.h>
#include <utility>
#include <vector>

#include <bbt/infra/config/FileSource.hpp>
#include <bbt/infra/config/MemorySource.hpp>
#include <bbt/infra/config/Snapshot.hpp>
#include <bbt/infra/config/Value.hpp>

using namespace bbt::infra::config;
using bbt::infra::ErrorCode;

namespace {

Value Map(std::initializer_list<std::pair<std::string, std::string>> kv)
{
    Value::Map m;
    for (const auto& p : kv)
        m.emplace(p.first, p.second);
    return Value::FromMap(std::move(m));
}

/**
 * 临时文件统一落在 TMPDIR（进程 scratch），不放系统 /tmp。
 */
std::string MakeTempPath(const char* name)
{
    const char* t = std::getenv("TMPDIR");
    std::string dir = (t && *t) ? t : ".";
    std::string tmpl = dir + "/" + name + "_XXXXXX";
    std::vector<char> buf(tmpl.begin(), tmpl.end());
    buf.push_back('\0');
    const int fd = ::mkstemp(buf.data());
    BOOST_REQUIRE(fd >= 0);
    ::close(fd);
    return std::string(buf.data());
}

void WriteFile(const std::string& path, const std::string& content)
{
    std::ofstream f(path, std::ios::trunc);
    f << content;
    BOOST_REQUIRE(f.good());
}

std::string MakeTempFile(const char* name, const std::string& content)
{
    const std::string path = MakeTempPath(name);
    WriteFile(path, content);
    return path;
}

BOOST_AUTO_TEST_CASE(value_typed_getters)
{
    auto v = Map(
        {{"server.host", "127.0.0.1"}, {"server.port", "8080"}, {"enabled", "true"}, {"ratio", "0.5"}, {"empty", ""}});
    BOOST_CHECK(v.Has("server.host"));
    BOOST_CHECK(!v.Has("nope"));
    BOOST_CHECK_EQUAL(v.Size(), 5u);

    auto host = v.GetString("server.host");
    BOOST_REQUIRE(host);
    BOOST_CHECK_EQUAL(host.value(), "127.0.0.1");

    auto port = v.GetInt64("server.port");
    BOOST_REQUIRE(port);
    BOOST_CHECK_EQUAL(port.value(), 8080);

    auto enabled = v.GetBool("enabled");
    BOOST_REQUIRE(enabled);
    BOOST_CHECK(enabled.value());

    auto ratio = v.GetDouble("ratio");
    BOOST_REQUIRE(ratio);
    BOOST_CHECK_CLOSE(ratio.value(), 0.5, 1e-9);

    /**
     * 缺失键 → NotFound
     */
    auto missing = v.GetString("nope");
    BOOST_CHECK(!missing);
    BOOST_CHECK(static_cast<int>(missing.error().code) == static_cast<int>(ErrorCode::NotFound));

    /**
     * 空串是「存在且为空」，与缺失区分
     */
    auto empty = v.GetString("empty");
    BOOST_REQUIRE(empty);
    BOOST_CHECK_EQUAL(empty.value(), "");

    /**
     * 类型不匹配 → TypeMismatch
     */
    BOOST_CHECK(!v.GetInt64("server.host"));
    BOOST_CHECK(static_cast<int>(v.GetInt64("server.host").error().code) == static_cast<int>(ErrorCode::TypeMismatch));
    BOOST_CHECK(!v.GetBool("server.host"));
    BOOST_CHECK(!v.GetDouble("server.host"));

    /* A34: 空串和前导空白不得被 strtod 静默解析为 0.0 或有效浮点数。 */
    auto empty_double = v.GetDouble("empty");
    BOOST_CHECK(!empty_double);
    BOOST_CHECK(static_cast<int>(empty_double.error().code) == static_cast<int>(ErrorCode::TypeMismatch));
    auto ws_double = Map({{"ws", " 1.5"}}).GetDouble("ws");
    BOOST_CHECK(!ws_double);
    BOOST_CHECK(static_cast<int>(ws_double.error().code) == static_cast<int>(ErrorCode::TypeMismatch));

    /**
     * bool 全真/全假集合
     */
    auto b = Map(
        {{"a", "1"}, {"b", "0"}, {"c", "yes"}, {"d", "no"}, {"e", "on"}, {"f", "off"}, {"g", "TRUE"}, {"h", "False"}});
    BOOST_CHECK(b.GetBool("a").value());
    BOOST_CHECK(!b.GetBool("b").value());
    BOOST_CHECK(b.GetBool("c").value());
    BOOST_CHECK(!b.GetBool("d").value());
    BOOST_CHECK(b.GetBool("e").value());
    BOOST_CHECK(!b.GetBool("f").value());
    BOOST_CHECK(b.GetBool("g").value());
    BOOST_CHECK(!b.GetBool("h").value());
}

BOOST_AUTO_TEST_CASE(value_fingerprint_stable)
{
    const auto v1 = Map({{"a", "1"}, {"b", "2"}});
    const auto v2 = Map({{"a", "1"}, {"b", "2"}});

    /**
     * 乱序构造，映射排序后一致
     */
    const auto v3 = Map({{"b", "2"}, {"a", "1"}});
    const auto v4 = Map({{"a", "1"}, {"b", "3"}});
    BOOST_CHECK_EQUAL(v1.Fingerprint(), v2.Fingerprint());
    BOOST_CHECK_EQUAL(v1.Fingerprint(), v3.Fingerprint());
    BOOST_CHECK(v1.Fingerprint() != v4.Fingerprint());
    BOOST_CHECK_EQUAL(v1.Fingerprint().size(), 16u);
    for (const char c : v1.Fingerprint()) {
        BOOST_CHECK((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'));
    }

    /* 定长前缀规范编码必须区分含换行、等号、NUL 字节与不同切分的映射。 */
    const auto newline_injected = Map({{"a", "1\nb=2"}});
    BOOST_CHECK(newline_injected.Fingerprint() != v1.Fingerprint());

    const auto eq_in_key = Map({{"a=1", "2"}});
    const auto eq_in_val = Map({{"a", "1=2"}});
    BOOST_CHECK(eq_in_key.Fingerprint() != eq_in_val.Fingerprint());

    const auto split_ab_c = Map({{"ab", "c"}});
    const auto split_a_bc = Map({{"a", "bc"}});
    BOOST_CHECK(split_ab_c.Fingerprint() != split_a_bc.Fingerprint());

    const auto nul_val = Map({{"a", std::string("1\0b", 3)}});
    const auto two_keys = Map({{"a", "1"}, {"b", ""}});
    const auto one_key = Map({{"a", "1"}});
    BOOST_CHECK(nul_val.Fingerprint() != two_keys.Fingerprint());
    BOOST_CHECK(nul_val.Fingerprint() != one_key.Fingerprint());

    const auto empty_map = Map({});
    const auto empty_entry = Map({{"", ""}});
    BOOST_CHECK(empty_map.Fingerprint() != empty_entry.Fingerprint());
}

BOOST_AUTO_TEST_CASE(memory_source_versions)
{
    MemorySource src("app", "server");

    const auto s0 = src.Current();
    BOOST_CHECK_EQUAL(s0.version, 0u);
    BOOST_CHECK(s0.value.Empty());
    BOOST_CHECK_EQUAL(s0.ns, "app");
    BOOST_CHECK_EQUAL(s0.key, "server");
    BOOST_CHECK(s0.source == "memory:app/server");

    const auto s1 = src.Set(Map({{"a", "1"}}));
    BOOST_CHECK_EQUAL(s1.version, 1u);
    BOOST_CHECK(!s1.revision.empty());
    BOOST_CHECK(s1.observed_at.time_since_epoch().count() > 0);

    auto r = src.Read();
    BOOST_REQUIRE(r);
    BOOST_CHECK_EQUAL(r.value().version, 1u);

    /**
     * 相同内容 → 版本仍递增，revision 不变（内容指纹）
     */
    const auto s2 = src.Set(Map({{"a", "1"}}));
    BOOST_CHECK_EQUAL(s2.version, 2u);
    BOOST_CHECK(s2.revision == s1.revision);

    /**
     * 不同内容 → revision 变化
     */
    const auto s3 = src.Set(Map({{"a", "2"}}));
    BOOST_CHECK_EQUAL(s3.version, 3u);
    BOOST_CHECK(s3.revision != s2.revision);

    /**
     * 显式版本必须严格递增
     */
    const auto bad = src.Set(Map({{"a", "3"}}), 3);
    BOOST_CHECK(!bad);
    BOOST_CHECK(static_cast<int>(bad.error().code) == static_cast<int>(ErrorCode::InvalidArgument));

    const auto s4 = src.Set(Map({{"a", "4"}}), 10);
    BOOST_REQUIRE(s4);
    BOOST_CHECK_EQUAL(s4.value().version, 10u);
}

BOOST_AUTO_TEST_CASE(file_source_read_and_update)
{
    const std::string path =
        MakeTempFile("cfg_unit", "# comment\nversion = 5\nserver.host = 127.0.0.1\nserver.port = 8080\n");
    auto src = FileSource::Create(path, "app", "server");
    BOOST_REQUIRE(src);

    auto r = src.value()->Read();
    BOOST_REQUIRE(r);
    BOOST_CHECK_EQUAL(r.value().version, 5u);
    BOOST_CHECK_EQUAL(r.value().ns, "app");
    BOOST_CHECK_EQUAL(r.value().key, "server");
    BOOST_CHECK(r.value().source == "file:" + path);
    auto port = r.value().value.GetInt64("server.port");
    BOOST_REQUIRE(port);
    BOOST_CHECK_EQUAL(port.value(), 8080);

    /**
     * 更新文件 → 版本与 revision 均变
     */
    WriteFile(path, "version = 6\nserver.port = 9090\n");
    auto r2 = src.value()->Read();
    BOOST_REQUIRE(r2);
    BOOST_CHECK_EQUAL(r2.value().version, 6u);
    BOOST_CHECK(r2.value().revision != r.value().revision);

    /**
     * 同内容重读 → SameVersionAs
     */
    auto r3 = src.value()->Read();
    BOOST_REQUIRE(r3);
    BOOST_CHECK(r3.value().SameVersionAs(r2.value()));

    ::unlink(path.c_str());
}

BOOST_AUTO_TEST_CASE(file_source_malformed_no_pseudo_success)
{

    /**
     * version 非数字
     */
    {
        const std::string p = MakeTempFile("cfg_badver", "version = abc\nk = v\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_CHECK(!r);
        BOOST_CHECK(static_cast<int>(r.error().code) == static_cast<int>(ErrorCode::ProtocolError));
        ::unlink(p.c_str());
    }

    /**
     * 重复键
     */
    {
        const std::string p = MakeTempFile("cfg_dup", "k = 1\nk = 2\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_CHECK(!r);
        BOOST_CHECK(static_cast<int>(r.error().code) == static_cast<int>(ErrorCode::ProtocolError));
        ::unlink(p.c_str());
    }

    /**
     * 无 '='
     */
    {
        const std::string p = MakeTempFile("cfg_noeq", "novalue\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_CHECK(!r);
        BOOST_CHECK(static_cast<int>(r.error().code) == static_cast<int>(ErrorCode::ProtocolError));
        ::unlink(p.c_str());
    }

    /**
     * 空键
     */
    {
        const std::string p = MakeTempFile("cfg_emptykey", " = 1\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        BOOST_CHECK(!src.value()->Read());
        ::unlink(p.c_str());
    }
}

BOOST_AUTO_TEST_CASE(file_source_missing)
{
    auto src = FileSource::Create("/nonexistent/definitely/missing.cfg", "app", "k");
    BOOST_REQUIRE(src);
    auto r = src.value()->Read();
    BOOST_CHECK(!r);
    BOOST_CHECK(static_cast<int>(r.error().code) == static_cast<int>(ErrorCode::NotFound));
}

BOOST_AUTO_TEST_CASE(file_source_directory_and_empty)
{

    /**
     * 目录路径：open 成功但读取失败 → InternalError，不得发布伪成功空快照
     */
    const char* t = std::getenv("TMPDIR");
    std::string dir = (t && *t) ? t : ".";
    std::string tmpl = dir + "/cfg_dir_XXXXXX";
    std::vector<char> buf(tmpl.begin(), tmpl.end());
    buf.push_back('\0');
    BOOST_REQUIRE(::mkdtemp(buf.data()) != nullptr);
    const std::string dirpath(buf.data());
    {
        auto src = FileSource::Create(dirpath, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_CHECK(!r);
        BOOST_CHECK(static_cast<int>(r.error().code) == static_cast<int>(ErrorCode::InternalError));
    }
    ::rmdir(dirpath.c_str());

    /**
     * 空文件：合法空配置，不是读取失败
     */
    const std::string empty = MakeTempPath("cfg_empty");
    {
        auto src = FileSource::Create(empty, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_REQUIRE(r);
        BOOST_CHECK(r.value().value.Empty());
        BOOST_CHECK_EQUAL(r.value().version, 0u);
    }
    ::unlink(empty.c_str());
}

/**
 * 行式格式的语义钉装：本格式不追求 Boost.PropertyTree INI 兼容，
 * 具体取舍（无 section、注释只在行首、键的扁平读法等）见
 * docs/guides/config-watch.md 的语义对照。以下用例把与 INI 直觉不同、
 * 以及契约明确钉死的行为固定下来，防止解析器迁移时语义静默漂移。
 */
BOOST_AUTO_TEST_CASE(file_source_line_format_semantics)
{

    /**
     * 值中的 '=' 原样保留（按首个 '=' 切分）
     */
    {
        const std::string p = MakeTempFile("cfg_eqval", "conn = host=1;port=2\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_REQUIRE(r);
        auto conn = r.value().value.GetString("conn");
        BOOST_REQUIRE(conn);
        BOOST_CHECK_EQUAL(conn.value(), "host=1;port=2");
        ::unlink(p.c_str());
    }

    /**
     * 行尾不产生注释：'#' 在值中按普通字符保留（INI 方言常作行内注释）
     */
    {
        const std::string p = MakeTempFile("cfg_hash", "k = v # not a comment\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_REQUIRE(r);
        BOOST_CHECK_EQUAL(r.value().value.GetString("k").value(), "v # not a comment");
        ::unlink(p.c_str());
    }

    /**
     * ';' 不是注释字符：该行缺 '=' → 格式错误（PropertyTree INI 中 ';' 行是注释）
     */
    {
        const std::string p = MakeTempFile("cfg_semi", "; not a comment in this format\nk = 1\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_CHECK(!r);
        BOOST_CHECK(static_cast<int>(r.error().code) == static_cast<int>(ErrorCode::ProtocolError));
        ::unlink(p.c_str());
    }

    /**
     * 无 section 概念：裸 "[s]" 行缺 '=' → 格式错误；
     * 带 '=' 时 "[s]" 只是普通扁平键，不建立层级
     */
    {
        const std::string p = MakeTempFile("cfg_sect", "[s]\nk = 1\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        BOOST_CHECK(!src.value()->Read());
        ::unlink(p.c_str());
    }
    {
        const std::string p = MakeTempFile("cfg_sectkey", "[s] = 1\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_REQUIRE(r);
        BOOST_CHECK_EQUAL(r.value().value.GetString("[s]").value(), "1");
        ::unlink(p.c_str());
    }

    /**
     * 重复 version：后者覆盖前者（非 version 键重复仍是格式错误）
     */
    {
        const std::string p = MakeTempFile("cfg_dupver", "version = 1\nversion = 7\nk = 1\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_REQUIRE(r);
        BOOST_CHECK_EQUAL(r.value().version, 7u);
        BOOST_CHECK(!r.value().value.Has("version"));
        ::unlink(p.c_str());
    }

    /**
     * 空值合法：「存在且为空」与缺失区分；键值两端空白（含 \r）裁剪，
     * 空白裁剪只作用两端、不进入键内容
     */
    {
        const std::string p = MakeTempFile("cfg_ws", "  key.a  =  \t \r\n\r\n  key.b\t=\tv\t\r\n");
        auto src = FileSource::Create(p, "app", "k");
        BOOST_REQUIRE(src);
        auto r = src.value()->Read();
        BOOST_REQUIRE(r);
        auto a = r.value().value.GetString("key.a");
        BOOST_REQUIRE(a);
        BOOST_CHECK_EQUAL(a.value(), "");
        BOOST_CHECK_EQUAL(r.value().value.GetString("key.b").value(), "v");
        ::unlink(p.c_str());
    }
}

// clang-format off
}
// clang-format on
