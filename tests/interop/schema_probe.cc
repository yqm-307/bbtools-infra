/**
 * Schema 对照探针（tests/interop）：把 Draft 2020-12 测试套件的用例喂给本仓
 * Schema adapter，逐条给出判定字符。
 *
 * 行协议（stdin → stdout），供 schema_suite.py 驱动：
 *   第 1 行  remotes：{"<uri>": <schema>, ...}，注入 SchemaOptions.remotes
 *   之后每行  {"schema": <schema>, "tests": [<instance>, ...]}
 *   每行输出  与 tests 等长的字符串，逐字符：'1' 有效 / '0' 无效 /
 *             'E' 运行期校验自身失败（脱敏，不冒充「不匹配」）
 *   无法解析该行或 schema 编译失败时，输出 "parse:" / "compile:" 前缀的说明行。
 *
 * 只走公共头 bbt/infra/mcp/schema/SchemaValidator.hpp，不碰 jsoncons/ICU。
 */
#include <bbt/infra/mcp/schema/SchemaValidator.hpp>

#include <iostream>
#include <string>

namespace mcp = bbt::infra::mcp;

int main()
{
    std::string line;
    if (!std::getline(std::cin, line))
        return 2;
    const auto remotes = mcp::JsonValue::Parse(line, 4u << 20, 256).value();
    const auto keys = remotes.Keys().value();
    mcp::SchemaOptions options;
    for (const auto& uri : keys)
        options.remotes.emplace(uri, remotes.Find(uri).value());

    while (std::getline(std::cin, line)) {
        const auto group = mcp::JsonValue::Parse(line, 4u << 20, 256);
        if (!group) {
            std::cout << "parse:" << group.error().message << '\n';
            continue;
        }
        const auto schema = group.value().Find("schema").value();
        const auto tests = group.value().Find("tests").value();
        mcp::SchemaValidator validator;
        mcp::SchemaError error;
        if (!mcp::SchemaValidator::Compile(schema, options, &validator, &error)) {
            std::cout << "compile:" << error.message << '\n';
            continue;
        }
        for (std::size_t i = 0; i < tests.Size(); ++i) {
            mcp::SchemaError state{mcp::SchemaErrorCode::Internal, {}};
            const auto result = validator.Validate(tests.At(i).value(), &state);
            std::cout << (!state.message.empty() ? 'E' : result.ok ? '1' : '0');
        }
        std::cout << '\n';
    }
}
