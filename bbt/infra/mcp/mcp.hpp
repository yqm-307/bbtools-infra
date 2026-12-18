/**
 * @file mcp.hpp
 * @brief infra MCP 模块统一入口头文件（Experimental）。
 *
 * 默认包含协议核心与 stdio transport 公开头；当目标链接 `bbt::infra_mcp_http`
 * （定义 `BBT_INFRA_MCP_HTTP`）时一并带入 `HttpTransport.hpp`。
 */
#pragma once

#include <bbt/infra/mcp/Types.hpp>
#include <bbt/infra/mcp/JsonValue.hpp>
#include <bbt/infra/mcp/Server.hpp>
#include <bbt/infra/mcp/StdioTransport.hpp>

#ifdef BBT_INFRA_MCP_HTTP
#include <bbt/infra/mcp/HttpTransport.hpp>
#endif
