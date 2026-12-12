#pragma once

/**
 * 内部测试/故障注入接缝（不列入公共头自检，不属公共冻结面）。
 *
 * 这些入口只给仓内测试建立确定性交错与直接状态注入用：产品代码不使用，
 * 也不承诺任何源码兼容。对应产品面分别是 Connection 的私有
 * 构造，以及 CoInternal.cc 内的 CoDial 屏障。
 */
#include <cstddef>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>

#include <bbt/infra/net/Buffer.hpp>
#include <bbt/infra/net/Connection.hpp>

namespace bbt::infra::net {

class Engine;

class ConnectionTestAccess {
public:
    /**
     * 无后端的独立夹具；通过真实 fd 的同一 recv 事务提供输入。
     */
    static std::shared_ptr<Connection> Make(
        std::uint64_t id,
        std::size_t inbound,
        std::size_t outbound,
        std::size_t max_ops,
        std::shared_ptr<TestHooks> hooks);
    static bool OwnerReclaimed(const Connection& connection) noexcept;
    static ReadResult Receive(const std::shared_ptr<Connection>& connection, int fd, std::size_t budget);

    /**
     * 在现有写锁下观察队首在途操作的身份和已发送前缀；不保留历史或增加写泵回调。
     */
    static std::optional<std::pair<std::uint64_t, std::size_t>> FrontWriteProgress(Connection& connection);

    struct Observation {
        std::uintptr_t identity;
        std::size_t readable_bytes;
        std::uint64_t access_generation;
        bool close_requested;
        bool can_accept_one;
    };

    static Observation Inspect(const std::shared_ptr<Connection>& connection);
    static bool ExerciseReadContention(
        const std::shared_ptr<Connection>& connection,
        const std::function<void()>& during);
};

class CoTestAccess {
public:
    /**
     * 私有 test 屏障：CoDial 提交之后、内部等待 attach 之前（正常为空）。
     * 传空 function 即清除。
     */
    static void SetDialBarrier(Engine& engine, std::function<void()> barrier);
};

/**
 * 构造任意分段输入，覆盖 Buffer 流操作跨段消费及持有外部 backing 的寿命。
 * 只供内部测试，不代表 Connection::Read 的复制读取路径。
 */
struct BufferTestAccess {
    static const void* Backing(const Buffer& buffer) { return buffer.m_backing.get(); }

    /**
     * 从自有 backing 构造分段输入；公共面不可达。
     */
    static Buffer Make(std::shared_ptr<void> backing, std::vector<BufferSegment> segments);
};

// clang-format off
}
// clang-format on
