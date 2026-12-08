#pragma once

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <vector>

#include <bbt/infra/net/RawHandler.hpp>

/**
 * 写终态探针：只记录 owner 经 raw OnWrite 真实交付的 WriteResult，不做任何期望硬编码。
 *
 * AsyncWrite 按公共契约不返回票据；同一连接的非零写按 FIFO 完成并按序交付终态，
 * 用例以「自己提交的顺序」对照「交付序」逐条断言。零长写在接纳时同步完成，
 * 可能先于更早提交的非零写交付，用例断言顺序时须把这一真实语义纳入，不得在探针内猜测。
 * 观察与记录都在 OnWrite 回调锁外路径；本探针只追加日志，不反向影响连接。
 */
class WriteProbe {
public:
    void Record(const bbt::infra::net::WriteResult& result)
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_results.push_back(result);
    }

    /**
     * 已交付的终态条数；用于等待「恰一次」交付。
     */
    std::size_t Count() const
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_results.size();
    }

    /**
     * 第 index 条交付（FIFO 交付序）；越界返回默认终态。
     */
    bbt::infra::net::WriteResult At(std::size_t index) const
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        if (index >= m_results.size()) {
            return {};
        }
        return m_results[index];
    }

    /**
     * 全部交付的快照副本；调用方按真实值断言，不由探针内置期望。
     */
    std::vector<bbt::infra::net::WriteResult> Snapshot() const
    {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_results;
    }

private:
    mutable std::mutex m_mutex;
    std::vector<bbt::infra::net::WriteResult> m_results;
};
