/**
 * @file net.hpp
 * @brief infra 网络执行域模块统一入口头文件。
 *
 * 聚合 Engine、IConnection、TcpClient/TcpServer、TlsSource/TlsAcceptor、
 * Buffer、Options、NativeSocket、错误码与 NetError 桥接。
 * 高层 UDP 当前不支持（见 `bbt/infra/net/Udp.hpp`），故刻意不在此包含。
 */
#pragma once

#include <bbt/infra/net/Annotations.hpp>
#include <bbt/infra/net/Types.hpp>
#include <bbt/infra/net/Error.hpp>
#include <bbt/infra/net/NetError.hpp>
#include <bbt/infra/net/Address.hpp>
#include <bbt/infra/net/Options.hpp>
#include <bbt/infra/net/LoadBalancing.hpp>
#include <bbt/infra/net/Buffer.hpp>
#include <bbt/infra/net/NativeSocket.hpp>
#include <bbt/infra/net/RoleDomain.hpp>
#include <bbt/infra/net/RawHandler.hpp>
#include <bbt/infra/net/interface/ICoObject.hpp>
#include <bbt/infra/net/CoObject.hpp>
#include <bbt/infra/net/interface/IConnection.hpp>
#include <bbt/infra/net/interface/ISource.hpp>
#include <bbt/infra/net/interface/IAcceptor.hpp>
#include <bbt/infra/net/Connection.hpp>
#include <bbt/infra/net/TcpConnectionHandle.hpp>
#include <bbt/infra/net/Engine.hpp>
#include <bbt/infra/net/TcpClient.hpp>
#include <bbt/infra/net/TcpServer.hpp>
#include <bbt/infra/net/TlsSource.hpp>
#include <bbt/infra/net/TlsAcceptor.hpp>
