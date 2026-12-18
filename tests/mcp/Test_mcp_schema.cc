/**
 * tests/mcp/Test_mcp_schema.cc — 私有 JSON Schema adapter 最小行为检查。
 * 覆盖：compile 拒绝面（InvalidSchema/ExternalRef/RegexInvalid/Unsupported/
 * 复杂度 LimitExceeded）、整数精确、ICU pattern/patternProperties（Unicode/
 * NUL）、AddProps 排除、脱敏、并发 Validate、离线 remote fixture。
 * 不覆盖（OPEN）：tools/handler 接线、注册表聚合、完整 JSON Schema Test Suite。
 * 私有实现头：仅测试目标可见（bbt/infra/mcp/schema/）
 */
#include <bbt/infra/mcp/schema/SchemaValidator.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using bbt::infra::mcp::JsonValue;
namespace sc = bbt::infra::mcp;

static int g_fail = 0;
#define CHECK(cond)                                                                                                    \
    do {                                                                                                               \
        if (!(cond)) {                                                                                                 \
            std::printf("FAIL %d: %s\n", __LINE__, #cond);                                                             \
            ++g_fail;                                                                                                  \
        }                                                                                                              \
    } while (0)

static JsonValue V(std::string_view text)
{
    auto parsed = JsonValue::Parse(text, 1u << 20, 128);
    if (!parsed) {
        std::printf("FATAL fixture parse: %s\n", parsed.error().message.c_str());
        std::exit(2);
    }
    return std::move(parsed).value();
}

int main()
{

    /**
     * 1. 结构非法 schema：draft 2020-12 编译拒绝，错误不回显 schema 内容。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        const bool ok = sc::SchemaValidator::Compile(
            V("{\"description\":\"ZZMARKER\",\"type\":123}"), sc::SchemaOptions{}, &v, &err);
        CHECK(!ok);
        CHECK(err.code == sc::SchemaErrorCode::InvalidSchema);
        CHECK(err.message.find("ZZMARKER") == std::string::npos);
    }

    /**
     * 2. 外部 ref 默认拒绝；失败后仍可正常 compile（无半注册状态）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(!sc::SchemaValidator::Compile(V("{\"$ref\":\"https://evil.test/x\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::ExternalRef);
        CHECK(!sc::SchemaValidator::Compile(V("{\"$ref\":\"file:///etc/passwd\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::ExternalRef);
        CHECK(sc::SchemaValidator::Compile(V("{\"type\":\"string\"}"), sc::SchemaOptions{}, &v, &err));
        auto r = v.Validate(V("\"ok\""), &err);
        CHECK(r.ok);
    }

    /**
     * 3. 离线 remote fixture（测试专用）与未知 remote。
     */
    {
        sc::SchemaOptions opt;
        opt.remotes.emplace("https://offline.test/a", V("{\"type\":\"integer\"}"));
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(sc::SchemaValidator::Compile(V("{\"$ref\":\"https://offline.test/a\"}"), opt, &v, &err));
        CHECK(v.Validate(V("5"), &err).ok);
        CHECK(!v.Validate(V("\"x\""), &err).ok);
        sc::SchemaValidator v2;
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"$ref\":\"https://offline.test/missing\"}"), sc::SchemaOptions{}, &v2, &err));
        CHECK(err.code == sc::SchemaErrorCode::ExternalRef);
    }

    /**
     * 4. 复杂度上限 fail-closed（schema 与 instance，显式配置）。
     */
    {
        sc::SchemaOptions opt;
        opt.max_schema_nodes = 50;
        sc::SchemaValidator v;
        sc::SchemaError err;
        std::string big = "[";
        for (int i = 0; i < 100; ++i)
            big += "null,";
        big += "null]";
        CHECK(!sc::SchemaValidator::Compile(V(big.c_str()), opt, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::LimitExceeded);

        sc::SchemaOptions opt2;
        opt2.max_instance_nodes = 10;
        CHECK(sc::SchemaValidator::Compile(V("{\"type\":\"array\"}"), opt2, &v, &err));
        auto r = v.Validate(V(big.c_str()), &err);
        CHECK(!r.ok);
        CHECK(err.code == sc::SchemaErrorCode::LimitExceeded);
    }

    /**
     * 5. 整数精确：2^53+1 边界不被 double 吞掉。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"type\":\"integer\",\"exclusiveMaximum\":9007199254740993}"), sc::SchemaOptions{}, &v, &err));
        CHECK(v.Validate(V("9007199254740992"), &err).ok);
        CHECK(!v.Validate(V("9007199254740993"), &err).ok);
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"type\":\"integer\",\"maximum\":9007199254740993}"), sc::SchemaOptions{}, &v, &err));
        CHECK(v.Validate(V("9007199254740993"), &err).ok);
    }

    /**
     * 6. ICU pattern：Unicode property（std::regex 盲区）走私有 ICU 路径。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(sc::SchemaValidator::Compile(V("{\"pattern\":\"^\\\\p{Letter}+$\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(v.Validate(V("\"π\""), &err).ok);
        CHECK(v.Validate(V("\"École\""), &err).ok);
        auto bad = v.Validate(V("\"123\""), &err);
        CHECK(!bad.ok);
        CHECK(bad.issues.size() == 1);
        CHECK(bad.issues[0].keyword == "pattern");
        CHECK(bad.issues[0].instance_path == "");

        /**
         * 脱敏：issue 不含实例值。
         */
        CHECK(bad.issues[0].schema_path == "/pattern");
    }

    /**
     * 7. ASCII pattern 保持 jsoncons 原生（std::regex）路径。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(sc::SchemaValidator::Compile(V("{\"pattern\":\"^[a-z]+$\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(v.Validate(V("\"abc\""), &err).ok);
        CHECK(!v.Validate(V("\"AB1\""), &err).ok);
    }

    /**
     * 8. 两侧都拒的 pattern → RegexInvalid。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            !sc::SchemaValidator::Compile(V("{\"pattern\":\"\\\\p{NoSuchProperty}\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::RegexInvalid);
    }

    /**
     * 9. icu-only pattern 出现在条件位置 → Unsupported（不静默跳过）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"anyOf\":[{\"pattern\":\"^\\\\p{Letter}+$\"}]}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);
    }

    /**
     * 11. patternProperties 语义：保留（std::regex 可编译）与 ICU 重定位组合。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;

        /**
         * 全保留 + additionalProperties:false：jsoncons 原生路径。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^[0-9]+$\":{\"type\":\"integer\"}},"
                  "\"additionalProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"1\":2}"), &err).ok);
        CHECK(!v.Validate(V("{\"1\":true}"), &err).ok);

        /**
         * 未被任何键 pattern 覆盖 → additional 拒绝
         */
        CHECK(!v.Validate(V("{\"%\":1}"), &err).ok);

        /**
         * 仅 ICU 重定位（无 additionalProperties）：键名匹配走 ICU，值交子验证器。
         */
        bool pp_ok = sc::SchemaValidator::Compile(
            V("{\"patternProperties\":{\"^\\\\p{Letter}+$\":{\"type\":\"string\"}}}"), sc::SchemaOptions{}, &v, &err);
        if (!pp_ok)
            std::printf("DIAG pp-only: code=%d msg=%s\n", static_cast<int>(err.code), err.message.c_str());
        CHECK(pp_ok);
        CHECK(v.Validate(V("{\"π\":\"ok\"}"), &err).ok);
        CHECK(!v.Validate(V("{\"π\":1}"), &err).ok);
        CHECK(v.Validate(V("{\"123\":1}"), &err).ok);

        /**
         * relocated patternProperties 与 additionalProperties:false
         * 组合按标准语义执行——被 pattern 匹配的键不再是额外字段，未被匹配的
         * 额外键仍拒绝，PP 值 schema 失败仍拒绝。
         */
        bool pp2_ok = sc::SchemaValidator::Compile(
            V("{\"patternProperties\":{\"^\\\\p{Letter}+$\":{\"type\":\"string\"}},"
              "\"additionalProperties\":false}"),
            sc::SchemaOptions{},
            &v,
            &err);
        if (!pp2_ok)
            std::printf("DIAG pp-mixed: code=%d msg=%s\n", static_cast<int>(err.code), err.message.c_str());
        CHECK(pp2_ok);

        /**
         * PP 覆盖键不再当额外字段
         */
        CHECK(v.Validate(V("{\"π\":\"ok\"}"), &err).ok);

        /**
         * PP 值 schema 失败仍拒绝
         */
        CHECK(!v.Validate(V("{\"π\":1}"), &err).ok);

        /**
         * 未匹配额外键仍拒绝
         */
        CHECK(!v.Validate(V("{\"zz\":1}"), &err).ok);

        /**
         * 空对象合法
         */
        CHECK(v.Validate(V("{}"), &err).ok);
    }

    /**
     * 12. NUL 保留：icu-only 语法（\x{0} 为字面 NUL）+ 实例嵌入 NUL。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(sc::SchemaValidator::Compile(V("{\"pattern\":\"a\\\\x{0}b\"}"), sc::SchemaOptions{}, &v, &err));
        const std::string with_nul = "\"xa\\u0000bx\"";
        CHECK(v.Validate(V(with_nul), &err).ok);
        CHECK(!v.Validate(V("\"xa?bx\""), &err).ok);
    }

    /**
     * 13. 条件关键词在 ASCII pattern 下原生可用（if/then）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"if\":{\"properties\":{\"a\":{\"const\":1}}},"
                  "\"then\":{\"properties\":{\"b\":{\"pattern\":\"^[a-z]+$\"}}}}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(!v.Validate(V("{\"a\":1,\"b\":\"AB\"}"), &err).ok);
        CHECK(v.Validate(V("{\"a\":2,\"b\":\"AB\"}"), &err).ok);
    }

    /**
     * 14. 并发 Validate：同一 compiled（含 ICU pattern）多线程结果一致。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"properties\":{\"x\":{\"pattern\":\"^\\\\p{Letter}+$\"},"
                  "\"y\":{\"type\":\"integer\"}}}"),
                sc::SchemaOptions{},
                &v,
                &err));
        std::atomic<int> mismatches{0};
        std::vector<std::thread> ts;
        for (int t = 0; t < 4; ++t) {
            ts.emplace_back([&v, &mismatches] {
                for (int i = 0; i < 300; ++i) {
                    sc::SchemaError e;
                    if (!v.Validate(V("{\"x\":\"π\",\"y\":1}"), &e).ok)
                        ++mismatches;
                    if (v.Validate(V("{\"x\":\"123\",\"y\":1}"), &e).ok)
                        ++mismatches;
                    if (v.Validate(V("{\"x\":\"π\",\"y\":\"s\"}"), &e).ok)
                        ++mismatches;
                }
            });
        }
        for (auto& th : ts)
            th.join();
        CHECK(mismatches.load() == 0);
    }

    /**
     * 15. 内部 $defs/$ref 正常解析（默认 resolver 不干预内部引用）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"$defs\":{\"s\":{\"type\":\"string\"}},\"$ref\":\"#/$defs/s\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(v.Validate(V("\"a\""), &err).ok);
        CHECK(!v.Validate(V("3"), &err).ok);
        sc::SchemaValidator v2;
        CHECK(!sc::SchemaValidator::Compile(V("{\"$ref\":\"#/missing\"}"), sc::SchemaOptions{}, &v2, &err));
        CHECK(err.code == sc::SchemaErrorCode::InvalidSchema);
    }

    /**
     * error=nullptr 时超限 Compile 不崩；未编译对象 Validate fail-closed。
     */
    {
        sc::SchemaOptions opt;
        opt.max_schema_bytes = 10;
        sc::SchemaValidator v;
        CHECK(!sc::SchemaValidator::Compile(V("{\"type\":\"string\"}"), opt, &v, nullptr));
        sc::SchemaError err;

        /**
         * Compile 失败后 impl_ 未发布
         */
        auto r = v.Validate(V("\"x\""), &err);
        CHECK(!r.ok);
        CHECK(err.code == sc::SchemaErrorCode::Internal);

        /**
         * error=nullptr 同样不崩
         */
        CHECK(v.Validate(V("\"x\""), nullptr).ok == false);

        /**
         * 默认构造
         */
        sc::SchemaValidator fresh;
        auto r2 = fresh.Validate(V("\"x\""), &err);
        CHECK(!r2.ok);
        CHECK(!r2.issues.empty() && r2.issues[0].keyword == "internal");
        CHECK(err.code == sc::SchemaErrorCode::Internal);
    }

    /**
     * 成功与普通 mismatch 不污染 *error（sentinel 原值保留）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        err = sc::SchemaError{sc::SchemaErrorCode::RegexInvalid, "sentinel"};
        CHECK(sc::SchemaValidator::Compile(V("{\"type\":\"string\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::RegexInvalid && err.message == "sentinel");
        CHECK(v.Validate(V("\"ok\""), &err).ok);
        CHECK(err.code == sc::SchemaErrorCode::RegexInvalid && err.message == "sentinel");

        /**
         * 普通 schema mismatch 不是 Internal
         */
        CHECK(!v.Validate(V("3"), &err).ok);
        CHECK(err.code == sc::SchemaErrorCode::RegexInvalid && err.message == "sentinel");
    }

    /**
     * draft 2020-12 "type" 接受非空全 string 数组。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(sc::SchemaValidator::Compile(V("{\"type\":[\"string\",\"null\"]}"), sc::SchemaOptions{}, &v, &err));
        CHECK(v.Validate(V("\"s\""), &err).ok);
        CHECK(v.Validate(V("null"), &err).ok);
        CHECK(!v.Validate(V("1"), &err).ok);
        CHECK(sc::SchemaValidator::Compile(V("{\"type\":[\"integer\"]}"), sc::SchemaOptions{}, &v, &err));
        CHECK(!sc::SchemaValidator::Compile(V("{\"type\":[]}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::InvalidSchema);
        CHECK(!sc::SchemaValidator::Compile(V("{\"type\":[\"string\",123]}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::InvalidSchema);
    }

    /**
     * additionalProperties 子 schema 的 icu-only pattern 不越权
     * 校验同层 properties 键；排除集含 relocated patternProperties（键序无关）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"properties\":{\"name\":{\"type\":\"string\"}},"
                  "\"additionalProperties\":{\"pattern\":\"^\\\\p{Letter}+$\"}}"),
                sc::SchemaOptions{},
                &v,
                &err));

        /**
         * name 由 properties 覆盖
         */
        CHECK(v.Validate(V("{\"name\":\"123\"}"), &err).ok);
        CHECK(v.Validate(V("{\"other\":\"abc\"}"), &err).ok);

        /**
         * 未知键仍按 pattern 校验
         */
        CHECK(!v.Validate(V("{\"other\":\"123\"}"), &err).ok);

        /**
         * 未知键值不匹配
         */
        CHECK(!v.Validate(V("{\"name\":\"a\",\"zz9\":\"123\"}"), &err).ok);

        /**
         * additionalProperties 在前：relocated patternProperties 排除项延迟快照。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"additionalProperties\":{\"pattern\":\"^\\\\p{Nd}+$\"},"
                  "\"patternProperties\":{\"^\\\\p{Letter}+$\":{\"type\":\"string\"}}}"),
                sc::SchemaOptions{},
                &v,
                &err));

        /**
         * π 走 PP；9 走 addProps
         */
        CHECK(v.Validate(V("{\"π\":\"ok\",\"9\":7}"), &err).ok);

        /**
         * z 命中 PP 子 type:string
         */
        CHECK(!v.Validate(V("{\"π\":\"ok\",\"z\":1}"), &err).ok);

        /**
         * pattern 不作用于非 string 值
         */
        CHECK(!v.Validate(V("{\"π\":\"ok\",\"!\":1}"), &err).ok == false);

        /**
         * 未知 string 值仅 addProps pattern 管辖
         */
        CHECK(!v.Validate(V("{\"π\":\"ok\",\"5\":\"x\"}"), &err).ok);
    }

    /**
     * 条件/组合/$defs 位置的 icu-only pattern → compile 期
     * Unsupported（降级向下传播，不静默移除也不强制执行未选分支）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"anyOf\":[{\"properties\":{\"x\":{\"pattern\":\"^\\\\p{Letter}+$\"}}},"
              "{\"properties\":{\"y\":{\"type\":\"integer\"}}}]}"),
            sc::SchemaOptions{},
            &v,
            &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"if\":{\"properties\":{\"kind\":{\"const\":\"letters\"}},\"required\":[\"kind\"]},"
              "\"then\":{\"properties\":{\"text\":{\"pattern\":\"^\\\\p{Letter}+$\"}}}}"),
            sc::SchemaOptions{},
            &v,
            &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"anyOf\":[{\"items\":{\"pattern\":\"^\\\\p{Letter}+$\"}}]}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"$defs\":{\"s\":{\"pattern\":\"^\\\\p{Letter}+$\"}},\"$ref\":\"#/$defs/s\"}"),
            sc::SchemaOptions{},
            &v,
            &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);
    }

    /**
     * additionalProperties 子树内的 patternProperties 子 schema 直属 icu-only
     * pattern 不属于无条件位置，compile 期须 fail-closed Unsupported，
     * 不能在独立根编译后错位校验或破坏 properties 覆盖键的排除集。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"properties\":{\"keep\":{}},\"additionalProperties\":"
              "{\"patternProperties\":{\"^\\\\p{Letter}+$\":"
              "{\"pattern\":\"^\\\\p{Nd}+$\",\"required\":[\"tag\"]}}}}"),
            sc::SchemaOptions{},
            &v,
            &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);

        /**
         * 同形状但子 schema 无 icu-only pattern：回填语义保持——properties
         * 覆盖键不被误拒（原 G2 实例），未知键约束不丢失。
         */
        sc::SchemaValidator v2;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"properties\":{\"keep\":{}},\"additionalProperties\":"
                  "{\"patternProperties\":{\"^\\\\p{Letter}+$\":{\"required\":[\"tag\"]}}}}"),
                sc::SchemaOptions{},
                &v2,
                &err));

        /**
         * keep 由 properties 覆盖
         */
        CHECK(v2.Validate(V("{\"keep\":{\"zzz\":{}}}"), &err).ok);
        CHECK(v2.Validate(V("{\"keep\":{}}"), &err).ok);

        /**
         * 未知键值仍受子 schema required
         */
        CHECK(!v2.Validate(V("{\"other\":{\"zzz\":{}}}"), &err).ok);

        /**
         * 子 PP 未命中键合法
         */
        CHECK(v2.Validate(V("{\"other\":{}}"), &err).ok);
    }

    /**
     * patternProperties 子 schema 内（契约位置集之外）任意深度
     * 的 icu-only pattern / patternProperties → compile 期 Unsupported
     * fail-closed，不再错位注册到文档根执行空间；std::regex 可编译 pattern
     * 的子树原生路径保持可用，根层键匹配不受子 schema pattern 错位影响。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;

        /**
         * A：外层 icu PP 子 schema 内 properties 值的 icu-only pattern。
         */
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"patternProperties\":{\"^\\\\p{Nd}+$\":"
              "{\"properties\":{\"a\":{\"pattern\":\"^\\\\p{Nd}+$\"}}}}}"),
            sc::SchemaOptions{},
            &v,
            &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);

        /**
         * B：外层 icu PP 子 schema 内嵌套 icu-only patternProperties（根数值
         * 键本应合法的形状，语义在契约外 → 安全预期 compile Unsupported）。
         */
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"patternProperties\":{\"^\\\\p{Letter}+$\":"
              "{\"patternProperties\":{\"^\\\\p{Nd}+$\":{\"type\":\"string\"}}}}}"),
            sc::SchemaOptions{},
            &v,
            &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);

        /**
         * 原生路径保留 + 根键不错位：子内 ASCII pattern 正确作用于子值。
         */
        sc::SchemaValidator v2;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^\\\\p{Nd}+$\":"
                  "{\"properties\":{\"a\":{\"pattern\":\"^[A-Z]+$\"}}}}}"),
                sc::SchemaOptions{},
                &v2,
                &err));

        /**
         * 数值键命中外层 PP；值非 object
         */
        CHECK(v2.Validate(V("{\"9\":1}"), &err).ok);

        /**
         * 非数字键不适用外层 PP（不误拒）
         */
        CHECK(v2.Validate(V("{\"a\":\"999\"}"), &err).ok);

        /**
         * 子 pattern 正确作用于子值
         */
        CHECK(!v2.Validate(V("{\"9\":{\"a\":\"999\"}}"), &err).ok);
        CHECK(v2.Validate(V("{\"9\":{\"a\":\"ABC\"}}"), &err).ok);
    }

    /**
     * 官方 metaschema 全文负例（逐 vocabulary 规则命中，含嵌套
     * schema 位置的 dynamicRef 递归与历史兼容位置）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        const char* negs[] = {
            "{\"minLength\":-1}",
            "{\"minLength\":\"5\"}",
            "{\"enum\":\"x\"}",
            "{\"type\":[\"string\",\"string\"]}",
            "{\"type\":[\"string\",\"integr\"]}",
            "{\"type\":{}}",
            "{\"required\":[\"a\",\"a\"]}",
            "{\"required\":\"a\"}",
            "{\"dependentRequired\":{\"a\":\"b\"}}",
            "{\"properties\":{\"x\":{\"minLength\":-1}}}",
            "{\"items\":{\"type\":123}}",
            "{\"$defs\":{\"d\":{\"required\":true}}}",
            "{\"definitions\":{\"d\":{\"enum\":{}}}}",
            "{\"contentSchema\":5}",
            "{\"$recursiveAnchor\":true}",
            "\"not-a-schema\"",
            "{\"multipleOf\":0}",
            "{\"maximum\":\"3\"}",
            "{\"patternProperties\":{\"^a$\":{\"dependentSchemas\":[]}}}",
        };
        for (const char* n : negs) {
            const bool ok = sc::SchemaValidator::Compile(V(n), sc::SchemaOptions{}, &v, &err);
            if (ok || err.code != sc::SchemaErrorCode::InvalidSchema) {
                std::printf(
                    "FAIL %d: %s -> ok=%d code=%d msg=%s\n",
                    __LINE__,
                    n,
                    ok ? 1 : 0,
                    static_cast<int>(err.code),
                    err.message.c_str());
                ++g_fail;
            }
        }
    }

    /**
     * metaschema 合法形状不误拒——annotation/未知扩展携带 schema 形
     * 状值、空 enum（合法、实例永不 valid）、布尔 schema、合法联合、历史兼容
     * definitions/dependencies、meta 拒绝脱敏。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"default\":{\"type\":123,\"pattern\":\"\\\\p{...}\"},"
                  "\"examples\":[{\"$ref\":\"https://x.test/a\"}],"
                  "\"const\":{\"type\":[]},"
                  "\"enum\":[{\"required\":7}],"
                  "\"x-ext\":{\"$ref\":\"http://evil.test\"}}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(sc::SchemaValidator::Compile(V("{\"enum\":[]}"), sc::SchemaOptions{}, &v, &err));
        CHECK(!v.Validate(V("\"anything\""), &err).ok);
        CHECK(!v.Validate(V("5"), &err).ok);
        CHECK(!v.Validate(V("null"), &err).ok);
        sc::SchemaValidator vt;
        CHECK(sc::SchemaValidator::Compile(V("true"), sc::SchemaOptions{}, &vt, &err));
        CHECK(vt.Validate(V("{\"any\":[1,2,3]}"), &err).ok);
        sc::SchemaValidator vf;
        CHECK(sc::SchemaValidator::Compile(V("false"), sc::SchemaOptions{}, &vf, &err));
        CHECK(!vf.Validate(V("1"), &err).ok);
        sc::SchemaValidator vu;
        CHECK(sc::SchemaValidator::Compile(V("{\"type\":[\"string\",\"null\"]}"), sc::SchemaOptions{}, &vu, &err));
        CHECK(vu.Validate(V("\"s\""), &err).ok);
        CHECK(vu.Validate(V("null"), &err).ok);
        CHECK(!vu.Validate(V("1"), &err).ok);

        /**
         * definitions 历史兼容位置：metaschema 合法且作为 schema 位置被走查
         * （非法内容见用例 23 n13）。注意 "#/definitions/..." 指针 ref 解析是
         * 固定 jsoncons 依赖的既有限制，
         * 本包不改第三方树；指针支持路径为 "#/$defs/..."。
         */
        sc::SchemaValidator vd;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"definitions\":{\"s\":{\"type\":\"string\",\"minLength\":2}},"
                  "\"properties\":{\"a\":{\"type\":\"string\"}}}"),
                sc::SchemaOptions{},
                &vd,
                &err));
        CHECK(vd.Validate(V("{\"a\":\"ok\"}"), &err).ok);
        CHECK(!vd.Validate(V("{\"a\":3}"), &err).ok);
        CHECK(sc::SchemaValidator::Compile(V("{\"dependencies\":{\"a\":[\"b\"]}}"), sc::SchemaOptions{}, &v, &err));
        sc::SchemaValidator vm;
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"description\":\"ZZMETA\",\"minLength\":-1}"), sc::SchemaOptions{}, &vm, &err));
        CHECK(err.code == sc::SchemaErrorCode::InvalidSchema);
        CHECK(err.message.find("ZZMETA") == std::string::npos);
    }

    /**
     * 25. 预算先于 metaschema 判定（完整输入先守卫）；meta 合法但产品
     * policy 拒绝的码值区分（RegexInvalid/ExternalRef，非 InvalidSchema）。
     */
    {
        sc::SchemaOptions opt;
        opt.max_schema_nodes = 10;
        sc::SchemaValidator v;
        sc::SchemaError err;

        /**
         * 根形状非法（数组）但预算门禁必须先命中
         */
        std::string big = "[";
        for (int i = 0; i < 40; ++i)
            big += "null,";
        big += "null]";
        CHECK(!sc::SchemaValidator::Compile(V(big.c_str()), opt, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::LimitExceeded);
        CHECK(
            !sc::SchemaValidator::Compile(V("{\"pattern\":\"\\\\p{NoSuchProperty}\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::RegexInvalid);
        CHECK(!sc::SchemaValidator::Compile(V("{\"$ref\":\"https://evil.test/x\"}"), sc::SchemaOptions{}, &v, &err));
        CHECK(err.code == sc::SchemaErrorCode::ExternalRef);
    }

    /**
     * 26. ICU relocated patternProperties × additionalProperties 组合：
     * AP:false 不误拒被 PP 匹配的键；未匹配额外键、覆盖键值 schema
     * 失败仍拒绝；AP:schema 不越权、AP:true 不跳 PP；properties+PP 同键多
     * 约束并存；文档键序（AP 前置/后置）不影响语义。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;

        /**
         * Unicode 字母键：\p{Letter}cole + AP:false（ascii/字面 é/\u 转义三种键写法）。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"type\":\"object\",\"patternProperties\":{\"\\\\p{Letter}cole\":true},"
                  "\"additionalProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"l'ecole\":\"pas de vraie vie\"}"), &err).ok);
        CHECK(v.Validate(V("{\"l'école\":\"pas de vraie vie\"}"), &err).ok);
        CHECK(v.Validate(V("{\"l'\\u00e9cole\":\"pas de vraie vie\"}"), &err).ok);

        /**
         * 正控反例：未匹配额外键拒绝
         */
        CHECK(!v.Validate(V("{\"l'9cole\":1}"), &err).ok);

        /**
         * Unicode 数字键：^\\p{digit}+$ + AP:false（含非 ASCII 孟加拉数字键）。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"type\":\"object\",\"patternProperties\":{\"^\\\\p{digit}+$\":true},"
                  "\"additionalProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"42\":\"life\"}"), &err).ok);
        CHECK(v.Validate(V("{\"৪২\":\"khajit\"}"), &err).ok);

        /**
         * 正控反例
         */
        CHECK(!v.Validate(V("{\"x\":1}"), &err).ok);

        /**
         * 大写字母正例：^\\p{Lu}+$ + AP:false。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"type\":\"object\",\"patternProperties\":{\"^\\\\p{Lu}+$\":true},"
                  "\"additionalProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"ABC\":\"ok\"}"), &err).ok);
        CHECK(v.Validate(V("{}"), &err).ok);

        /**
         * 正控反例
         */
        CHECK(!v.Validate(V("{\"abc\":\"ok\"}"), &err).ok);

        /**
         * ICU/原生 PP 混合 + AP:false：两类匹配键都排除在额外键集合外。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^[a-z]+$\":{\"type\":\"integer\"},"
                  "\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},\"additionalProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"a\":1,\"ABC\":\"ok\"}"), &err).ok);

        /**
         * 原生 PP 值 schema 失败
         */
        CHECK(!v.Validate(V("{\"a\":\"x\"}"), &err).ok);

        /**
         * relocated PP 值 schema 失败
         */
        CHECK(!v.Validate(V("{\"ABC\":1}"), &err).ok);

        /**
         * 两类 pattern 均未命中 → 拒绝
         */
        CHECK(!v.Validate(V("{\"$\":1}"), &err).ok);

        /**
         * AP:schema 不越权：覆盖键不套 AP 子 schema，未覆盖键仍受 AP 约束。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},"
                  "\"additionalProperties\":{\"type\":\"integer\"}}"),
                sc::SchemaOptions{},
                &v,
                &err));

        /**
         * 覆盖键不受 AP:integer 影响
         */
        CHECK(v.Validate(V("{\"ABC\":\"ok\"}"), &err).ok);

        /**
         * PP 值 schema 仍拒绝
         */
        CHECK(!v.Validate(V("{\"ABC\":1}"), &err).ok);

        /**
         * 未覆盖键走 AP
         */
        CHECK(v.Validate(V("{\"zz\":5}"), &err).ok);

        /**
         * 未覆盖键 AP 拒绝非 integer
         */
        CHECK(!v.Validate(V("{\"zz\":\"s\"}"), &err).ok);

        /**
         * AP:true：额外键放行，PP 子 schema 不跳过。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},"
                  "\"additionalProperties\":true}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"ABC\":\"ok\",\"x\":1}"), &err).ok);
        CHECK(!v.Validate(V("{\"ABC\":1}"), &err).ok);

        /**
         * properties+PP 同键多约束 + AP:false；PP 与 properties 键序互换同语义。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},"
                  "\"properties\":{\"ABC\":{\"minLength\":5}},\"additionalProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"ABC\":\"12345\"}"), &err).ok);

        /**
         * properties minLength 仍生效
         */
        CHECK(!v.Validate(V("{\"ABC\":\"ab\"}"), &err).ok);

        /**
         * PP type 仍生效
         */
        CHECK(!v.Validate(V("{\"ABC\":1}"), &err).ok);
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"properties\":{\"ABC\":{\"minLength\":5}},"
                  "\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},"
                  "\"additionalProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"ABC\":\"12345\"}"), &err).ok);
        CHECK(!v.Validate(V("{\"ABC\":\"ab\"}"), &err).ok);

        /**
         * AP 在 PP 之前（延迟快照路径）：重定位决策同样延迟生效。
         */
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"additionalProperties\":false,"
                  "\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}}}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"ABC\":\"ok\"}"), &err).ok);
        CHECK(!v.Validate(V("{\"zz\":1}"), &err).ok);
    }

    /**
     * 27. relocated PP × AP 子 schema 本地 $ref 指向根 $defs。
     * guard 延迟绑定后：覆盖键不误套 AP；未覆盖键经
     * guard 走全文档指针解析的 $defs 定义，约束保留。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},"
                  "\"additionalProperties\":{\"$ref\":\"#/$defs/posint\"},"
                  "\"$defs\":{\"posint\":{\"type\":\"integer\",\"minimum\":1}}}"),
                sc::SchemaOptions{},
                &v,
                &err));

        /**
         * 覆盖键不受 AP 约束
         */
        CHECK(v.Validate(V("{\"ABC\":\"ok\"}"), &err).ok);

        /**
         * 未覆盖键过 $ref
         */
        CHECK(v.Validate(V("{\"zz\":2}"), &err).ok);

        /**
         * minimum 仍拒绝
         */
        CHECK(!v.Validate(V("{\"zz\":0}"), &err).ok);

        /**
         * type 仍拒绝
         */
        CHECK(!v.Validate(V("{\"zz\":\"s\"}"), &err).ok);
    }

    /**
     * 28. 全文档指针语义：AP 子 schema 自带同名影子 $defs。#/$defs/...
     * 是全文档指针，必须指向根定义（integer）；若误以 AP 子 schema 为解析根
     * 则影子 string 定义抢注，以下两条反向断言互换。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},"
                  "\"additionalProperties\":"
                  "{\"$defs\":{\"posint\":{\"type\":\"string\"}},"
                  "\"$ref\":\"#/$defs/posint\"},"
                  "\"$defs\":{\"posint\":{\"type\":\"integer\",\"minimum\":1}}}"),
                sc::SchemaOptions{},
                &v,
                &err));

        /**
         * 根 integer 定义生效
         */
        CHECK(v.Validate(V("{\"zz\":2}"), &err).ok);

        /**
         * 影子 string 不生效
         */
        CHECK(!v.Validate(V("{\"zz\":\"s\"}"), &err).ok);
    }

    /**
     * 29. guard 包装文档不得抢注本地 JSON Pointer。AP 内
     * "#/allOf/0" 是全文档指针，必须指向根 allOf[0]（用户原始 schema），而非
     * guard 包装中的 AP 副本自身，否则 Validate 会自递归崩溃。
     * minLength 仅约束 string，外层 object 无该约束。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"allOf\":[{\"minLength\":2}],"
                  "\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},"
                  "\"additionalProperties\":{\"$ref\":\"#/allOf/0\"}}"),
                sc::SchemaOptions{},
                &v,
                &err));

        /**
         * AP 值长度 2
         */
        CHECK(v.Validate(V("{\"zz\":\"ok\"}"), &err).ok);

        /**
         * AP 值长度 1
         */
        CHECK(!v.Validate(V("{\"zz\":\"x\"}"), &err).ok);

        /**
         * minLength 不约束 number
         */
        CHECK(v.Validate(V("{\"zz\":2}"), &err).ok);

        /**
         * 原始对照（根 allOf[0]=type:string 约束整个实例）：对象一律 false，
         * 且必须无崩溃。
         */
        sc::SchemaValidator v2;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"allOf\":[{\"type\":\"string\"}],"
                  "\"patternProperties\":{\"^\\\\p{Lu}+$\":{\"type\":\"string\"}},"
                  "\"additionalProperties\":{\"$ref\":\"#/allOf/0\"}}"),
                sc::SchemaOptions{},
                &v2,
                &err));
        CHECK(!v2.Validate(V("{\"zz\":\"s\"}"), &err).ok);
        CHECK(!v2.Validate(V("{\"zz\":2}"), &err).ok);
    }

    /**
     * ECMA-262 pattern 语义：pattern 在码点空间求值，字符类按 ECMA 定义。
     * 多字节实例（中文、emoji）曾按 UTF-8 字节判长而整类失真。
     */
    {
        struct PatternCase {
            const char* schema;
            const char* instance;
            bool valid;
        };

        const PatternCase cases[] = {

            /**
             * "." 匹配一个码点（π 为 2 字节，不得当成 2 个字符）
             */
            {R"({"type":"string","pattern":"^.$"})", "\"\xCF\x80\"", true},
            {R"({"type":"string","pattern":"^.$"})", "\"ab\"", false},

            /**
             * \s 取 ECMA 空白集合（含 NBSP 与 ZWNBSP），\S 是其补集
             */
            {R"({"type":"string","pattern":"^\\s$"})", "\"\\u00a0\"", true},
            {R"({"type":"string","pattern":"^\\s$"})", "\"\\ufeff\"", true},
            {R"({"type":"string","pattern":"^\\s$"})", "\"a\"", false},
            {R"({"type":"string","pattern":"^\\S$"})", "\"\u2013\"", true},
            {R"({"type":"string","pattern":"^\\S$"})", "\"\\u00a0\"", false},

            /**
             * \d/\D/\w/\W 是 ASCII 类，不随 Unicode 属性扩张
             */
            {R"({"type":"string","pattern":"^\\d$"})", "\"7\"", true},
            {R"({"type":"string","pattern":"^\\d$"})", "\"\\u09ea\"", false},
            {R"({"type":"string","pattern":"^\\D$"})", "\"\\u07c0\"", true},
            {R"({"type":"string","pattern":"^\\D$"})", "\"7\"", false},
            {R"({"type":"string","pattern":"^\\w$"})", "\"A\"", true},
            {R"({"type":"string","pattern":"^\\w$"})", "\"\xC3\xA9\"", false},
            {R"({"type":"string","pattern":"^\\W$"})", "\"\xC3\xA9\"", true},
            {R"({"type":"string","pattern":"^\\W$"})", "\"A\"", false},

            /**
             * 类内同样展开：[\d] 只认 ASCII 数字
             */
            {R"({"type":"string","pattern":"^[\\d]$"})", "\"5\"", true},
            {R"({"type":"string","pattern":"^[\\d]$"})", "\"\\u09ea\"", false},

            /**
             * \cX 控制转义（含十进制 >= 10 的 \cJ=0x0A、\cZ=0x1A，验证按十六进制编码）
             */
            {R"({"type":"string","pattern":"^\\cC$"})", "\"\\u0003\"", true},
            {R"({"type":"string","pattern":"^\\cC$"})", "\"C\"", false},
            {R"({"type":"string","pattern":"^\\cJ$"})", "\"\\u000a\"", true},
            {R"({"type":"string","pattern":"^\\cJ$"})", "\"\\u0010\"", false},
            {R"({"type":"string","pattern":"^\\cZ$"})", "\"\\u001a\"", true},
            {R"({"type":"string","pattern":"^\\cZ$"})", "\"&\"", false},

            /**
             * 星体平面字符按 UTF-16 代理对求值
             */
            {R"({"type":"string","pattern":"^\ud83d\udc32$"})", "\"\xF0\x9F\x90\xB2\"", true},
            {R"({"type":"string","pattern":"^\ud83d\udc32$"})", "\"\xF0\x9F\x90\xB2\xF0\x9F\x90\xB2\"", false},

            /**
             * `$` 只认输入结尾：ICU 默认会放过末尾换行
             */
            {R"({"type":"string","pattern":"^abc$"})", "\"abc\\n\"", false},
            {R"({"type":"string","pattern":"^abc$"})", "\"abc\"", true},

            /**
             * \v 是 0x0B；\h 与 \A 在 ECMA 里是 identity escape（字面字母）
             */
            {R"({"type":"string","pattern":"^\\v$"})", "\"\\u000b\"", true},
            {R"({"type":"string","pattern":"^\\v$"})", "\"\\n\"", false},
            {R"({"type":"string","pattern":"^\\h$"})", "\"h\"", true},
            {R"({"type":"string","pattern":"^\\h$"})", "\" \"", false},
            {R"({"type":"string","pattern":"^\\A$"})", "\"A\"", true},
            {R"({"type":"string","pattern":"^\\A$"})", "\"B\"", false},

            /**
             * ECMA identity escape 与字符类内退格
             */
            {R"({"type":"string","pattern":"^\\a$"})", "\"a\"", true},
            {R"({"type":"string","pattern":"^\\e$"})", "\"e\"", true},
            {R"({"type":"string","pattern":"^[\\b]$"})", "\"\\u0008\"", true},
            {R"({"type":"string","pattern":"^[\\b]$"})", "\"b\"", false},

            /**
             * \\b/\\B 只按 ASCII word 集求边界，不跟随 ICU Unicode word 语义
             */
            {R"({"type":"string","pattern":"^\\bfoo$"})", "\"foo\"", true},
            {R"({"type":"string","pattern":"^\u00E9\\bfoo$"})", "\"\\u00E9foo\"", true},
            {R"({"type":"string","pattern":"^\u00E9\\Bfoo$"})", "\"\\u00E9foo\"", false},
            {R"({"type":"string","pattern":"^x\\Bfoo$"})", "\"xfoo\"", true},

            /**
             * \\c 后接非字母按字面 `\\c` 处理，不吃掉后续字符
             */
            {R"({"type":"string","pattern":"^\\c1$"})", "\"\\\\c1\"", true},
            {R"({"type":"string","pattern":"^\\c1$"})", "\"c\"", false},

            /**
             * 类首是转义时，后面的 `]` 必须还能闭合字符类
             */
            {R"({"type":"string","pattern":"^[\\d]\\s$"})", "\"7 \"", true},
            {R"({"type":"string","pattern":"^[\\d]\\s$"})", "\"77\"", false},
            {R"({"type":"string","pattern":"^[\\w]+\\d$"})", "\"12\"", true},
            {R"({"type":"string","pattern":"^[\\w]+\\d$"})", "\"1x\"", false},
            {R"({"type":"string","pattern":"^[\\cC]\\d$"})", "\"\\u00035\"", true},

            /**
             * 否定类的 `^` 是类首标记，但后续 `^`/`]` 仍按 ECMA 语义解析
             */
            {R"({"type":"string","pattern":"^[^^]\\d$"})", "\"#7\"", true},
            {R"({"type":"string","pattern":"^[^^]\\d$"})", "\"^7\"", false},
            {R"({"type":"string","pattern":"^[^]$"})", "\"a\"", true},
            {R"({"type":"string","pattern":"^[^]$"})", "\"]\"", true},
            {R"({"type":"string","pattern":"^[^]$"})", "\"\\u00E9\"", true},

            /**
             * \\c_ 在 ECMA Annex B 是 0x1F
             */
            {R"({"type":"string","pattern":"^\\c_$"})", "\"\\u001f\"", true},
            {R"({"type":"string","pattern":"^\\c_$"})", "\"_\"", false},
        };
        for (const auto& item : cases) {
            sc::SchemaValidator v;
            sc::SchemaError err;
            const bool compiled = sc::SchemaValidator::Compile(V(item.schema), sc::SchemaOptions{}, &v, &err);
            CHECK(compiled);
            if (!compiled)
                continue;
            const auto r = v.Validate(V(item.instance), &err);
            const bool same = r.ok == item.valid;
            CHECK(same);
            if (!same)
                std::printf(
                    "  pattern mismatch: %s vs %s (want %d): %s\n",
                    item.schema,
                    item.instance,
                    item.valid ? 1 : 0,
                    err.message.c_str());
        }
    }

    /**
     * patternProperties 键名同样按码点求值；本层 unevaluatedProperties 仍须
     * 看到 PP 覆盖（该关键词存在时 PP 保留原生路径，语义不得回退）。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^\xF0\x9F\x90\xB2*$\":{\"type\":\"integer\"}},"
                  "\"unevaluatedProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"\xF0\x9F\x90\xB2\":1}"), &err).ok);
        CHECK(!v.Validate(V("{\"\xF0\x9F\x90\xB2\":\"x\"}"), &err).ok);

        sc::SchemaValidator v2;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^\xF0\x9F\x90\xB2*$\":{\"type\":\"integer\"}}}"),
                sc::SchemaOptions{},
                &v2,
                &err));
        CHECK(v2.Validate(V("{\"\xF0\x9F\x90\xB2\xF0\x9F\x90\xB2\":1}"), &err).ok);
        CHECK(!v2.Validate(V("{\"\xF0\x9F\x90\xB2\xF0\x9F\x90\xB2\":\"x\"}"), &err).ok);
    }

    /**
     * patternProperties 的键 pattern 必须绑到自己：子 schema 的变换会继续向
     * pattern 表追加（同层排除预扫、嵌套重定位），键下标如果在推进子 schema 之后
     * 才取，就会绑到内层 pattern 上，外层键失配、子 schema 静默不执行。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^foo\":{\"patternProperties\":{\"^bar\":{\"type\":\"integer\"}}}}}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(v.Validate(V("{\"foo\":{\"bar\":1}}"), &err).ok);
        CHECK(!v.Validate(V("{\"foo\":{\"bar\":\"s\"}}"), &err).ok);
    }

    /**
     * native patternProperties 子树不能继承外层 plan：否则子 schema 的 ICU-only
     * pattern 会被注册成针对根值的 obligation，约束被静默放过。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"$defs\":{\"t\":{\"type\":\"string\"}},"
              "\"patternProperties\":{\"^k$\":{\"pattern\":\"^\\\\p{Letter}+$\","
              "\"anyOf\":[{\"$ref\":\"#/$defs/t\"}]}}}"),
            sc::SchemaOptions{},
            &v,
            &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);
    }

    /**
     * native patternProperties 子树中的原生 pattern 仍须作用在匹配键的值上，
     * 不能错位到根节点；unevaluatedProperties 继续由 jsoncons 维护注解。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(
            sc::SchemaValidator::Compile(
                V("{\"patternProperties\":{\"^k$\":{\"properties\":{"
                  "\"a\":{\"pattern\":\"^zz$\"}}}},"
                  "\"unevaluatedProperties\":false}"),
                sc::SchemaOptions{},
                &v,
                &err));
        CHECK(!v.Validate(V("{\"k\":{\"a\":\"notzz\"}}"), &err).ok);
        CHECK(v.Validate(V("{\"k\":{\"a\":\"zz\"}}"), &err).ok);
    }

    /**
     * unevaluated* 让 patternProperties 整体保留原生路径（jsoncons 的已求值标注
     * 不能被搬走）。该形态下 std::regex 编不过的键没有正确落点：交回 jsoncons
     * 会编译失败，重定位又会被 unevaluated* 误判为未求值——一律 compile 期拒绝，
     * 不给静默错误结果。
     */
    {
        sc::SchemaValidator v;
        sc::SchemaError err;
        CHECK(!sc::SchemaValidator::Compile(
            V("{\"patternProperties\":{\"^\\\\p{L}+$\":{\"type\":\"integer\"}},"
              "\"unevaluatedProperties\":false}"),
            sc::SchemaOptions{},
            &v,
            &err));
        CHECK(err.code == sc::SchemaErrorCode::Unsupported);
    }

    if (g_fail == 0)
        std::printf("mcp.schema: all checks passed\n");
    else
        std::printf("mcp.schema: %d check(s) failed\n", g_fail);
    return g_fail == 0 ? 0 : 1;
}
