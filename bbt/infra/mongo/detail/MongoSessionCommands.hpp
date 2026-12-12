/**
 * Mongo session/transaction 与 change stream 的 driver 选项构造、worker 侧
 * driver 调用与事务错误标签提取。与 MongoCollectionCommands.cc 同层：只做
 * driver 转换与调用，等待/登记/关闭归 MongoRuntime。仅供
 * bbt/infra/mongo/detail/ 实现使用，允许出现 mongocxx/bsoncxx 类型。
 */
#pragma once

#include <bsoncxx/v1/document/view.hpp>

#include <mongocxx/v1/change_stream.hpp>
#include <mongocxx/v1/transaction_options.hpp>

#include <bbt/infra/Result.hpp>
#include <bbt/infra/mongo/ChangeStream.hpp>
#include <bbt/infra/mongo/Concern.hpp>
#include <bbt/infra/mongo/Session.hpp>
#include "bbt/infra/mongo/detail/MongoChangeStreamState.hpp"
#include "bbt/infra/mongo/detail/MongoSessionState.hpp"

namespace bbt::infra::mongo_detail {

class MongoOp;
class MongoRuntime;
class MongoPoolLease;

/**
 * 覆盖规则合成 driver 事务选项：explicit_opts 显式字段 > session 默认事务
 * concern > client 默认 concern（ResolveConcernPrecedence 逐字段）。
 * maxCommitTimeMS 只来自 explicit_opts。
 */
mongocxx::v1::transaction_options BuildTransactionOptions(
    const mongo::TransactionOptions& explicit_opts,
    const mongo::ConcernOptions& resolved);

/**
 * ChangeStreamOptions → driver change stream 选项：pipeline 之外的选项逐项
 * 映射，未设置字段保持 driver 默认；resume_after/start_after/collation 的
 * 良构校验失败返回 InvalidArgument。
 */
result<mongocxx::v1::change_stream::options> BuildChangeStreamOptions(const mongo::ChangeStreamOptions& options);

/**
 * worker 线程域：session op 的 driver 调用（创建/开始/提交/中止）。driver
 * 异常不在此捕获——统一交给 RunDriverCall 的异常分类链。创建失败时先封口
 * 状态，保证资源仍由本 worker 释放。worker_index 是调用 worker 的槽位，
 * 创建成功时发布到状态作为亲和。
 */
result<MongoOpOutcome> RunSessionCall(
    MongoOp& op,
    MongoRuntime& runtime,
    MongoPoolLease& pool,
    WorkerSessions& sessions,
    std::size_t worker_index);

/**
 * worker 线程域：change stream op 的 driver 调用（创建/单次 try_next 读取）。
 * resume token 在 worker 线程完成 owning 拷贝；不可恢复错误封口状态。
 */
result<MongoOpOutcome> RunStreamCall(
    MongoOp& op,
    MongoRuntime& runtime,
    MongoPoolLease& pool,
    WorkerStreams& streams,
    std::size_t worker_index);

/**
 * 事务相关服务端失败的标签暴露：raw 回复的 errorLabels 数组以逗号连接写入
 * Error.details 的 error_labels 键（UnknownTransactionCommitResult /
 * TransientTransactionError 原样保留，不据此自动重试）。
 */
void AddTransactionErrorDetails(Error& error, bsoncxx::v1::document::view raw);

// clang-format off
}
// clang-format on
