# MongoDB 公共接口重构设计

## 状态

本文是 MongoDB 模块的公共接口契约，描述已合入源码的当前公共面、原始回执边界与验证边界。它对应仓库 Issue #162；#160 的单次操作等待收口属于独立变更，本文只约定公共接口如何使用它提供的单次操作能力。

本文中的“当前”以 `bbt/infra/mongo/` 下的公共头、`bbt/infra/mongo/detail/` 下的私有实现和测试为准。迁移历史见「迁移状态」与 ADR，其中被取代的名称只作历史出现，不是可用接口。

- 对象层级是 `MongoClient` → `Database` → `Collection`；`Cursor`、`Session`、`ChangeStream` 是操作级句柄。`MongoClient::GetDatabase()` 返回 `Database` 句柄，`Database::GetCollection()` 返回 `Collection` 句柄。
- `Bson.hpp` 提供 `Document`（owning BSON 文档）与 `Bson`（任意 BSON 值）。
- `MongoTypes.hpp` 提供 `MongoClientOptions`、`WriteResult`、`FindOptions` 等值类型与 `kMongoLimits*` 上限。
- 所有写操作返回 `WriteResult`；原始回执的保留范围见「原始回执边界」。
- `bbt/infra/mongo/detail/` 是私有实现：`MongoRuntime`（worker、队列、pool lease、operation 注册与关闭排空）、`MongoCollImpl`（集合句柄实现）、`MongoDetail`（BSON 校验与错误转换）、`MongoProcess`（pool 域与回执捕获）。mongocxx/bsoncxx 类型只出现在这里。
- 当前主要消费与验证面：`tests/Test_mongo_unit.cc`、`tests/Test_mongo_live.cc`、`examples/mongo_client/` 与 `tests/mongo-live/`。
- `docs/decisions/0004-mongo-client-mongocxx-dependency.md` 固定 mongo-cxx-driver `r4.6.0`、mongo-c-driver `2.5.4` 与私有前缀接入方式，仍有效。
- `docs/decisions/0007-mongo-owner-handles.md` 的资源归属结论（owner 集中资源、句柄轻量、同步 driver 加有界 worker bridge）仍有效；其中的公共类型名、兼容安排与增量 API 描述已被本文取代。

已删除、不在活跃公共代码中出现的旧接口：`CoMongoCli`、`CoMongoDb`、`CoMongoColl`、`MongoDocument`、`MongoUpdateResult`、各单操作结果结构（`InsertOneResult`、`UpdateResult`、`DeleteResult`、`FindOneResult` 等）、旧配置名 `MongoRuntimeConfig` 与 `MongoClientConfig`，以及 `Co` 前缀兼容别名。消费方不得再使用这些名称。

## 目标

让熟悉 PyMongo 的调用者可以通过一套稳定的 C++ 公共接口完成 MongoDB 日常服务开发。调用者能够表达数据库和集合层级、CRUD、查询游标、批量写入、聚合、索引、命令、Session 和事务。每次操作都保留 MongoDB 的结构化成功回执或原始服务端错误，infra 只负责 driver 适配、协程等待、资源生命周期和错误边界。

目标是一次接口切换。迁移已完成：旧的 `CoMongoCli`、`MongoRuntimeConfig`/`MongoClientConfig`、`MongoDocument`、`MongoUpdateResult`、各单操作结果结构和 `Co` 前缀公共别名已删除，公共面不同时维护两套语义。

## 非目标

- 不改用异步 Mongo driver，不取消有界 worker bridge。
- 不把业务 schema、版本 CAS、冲突判断、业务重试、幂等或回滚策略下沉到 infra。
- 不实现 GridFS、CSFLE、Queryable Encryption、Atlas Search 或 Atlas 专属扩展。
- 不为所有 Mongo 命令制造脱离 Mongo 语义的通用抽象。
- 不把 PyMongo 的 Python 类型系统直接翻译成 C++ 类型系统。
- 不把 #160 的单次操作等待实现混入本次接口重构。新接口必须消费统一的单次操作结果，不另建等待器注册表。

## 设计决策

### 一套对象层级

公开对象按调用者角色命名。

```text
MongoClient
  └── Database
        └── Collection
              ├── Cursor
              ├── Session
              └── ChangeStream
```

- `MongoClient` 是资源 owner，拥有一个 MongoRuntime。
- `Database` 是轻量句柄，只携带 database 名称和 client 的共享引用。
- `Collection` 是轻量句柄，只携带 namespace 和 client 的共享引用。
- `Cursor`、`Session` 和 `ChangeStream` 是操作级资源句柄，持有 client 的共享引用，不能独立创建 worker 或连接池。
- Database 和 Collection 的创建只校验名称和 owner 状态，不触碰 driver。
- 所有阻塞 driver 调用经过 client owner 的有界 worker bridge。

旧 `CoMongoDb` 的 owner 语义迁移为 `MongoClient`。旧 `CoMongoColl({database, collection})` 的双字段目标迁移为先 `GetDatabase(database)` 再 `GetCollection(collection)`，调用者不再在每个集合操作中重复传递数据库名。

### 公共头的边界

公共头只出现 infra 类型、标准库类型和 coroutine 的公共 async 标记。以下类型继续只存在于 `bbt/infra/mongo/detail/`。

- `mongocxx` 和 `bsoncxx` 类型、异常与 option 类型。
- worker、队列、pool lease、driver cursor 和 driver session。
- 线程 ID、线程同步原语和 driver 回调。
- 只服务测试的观测钩子。

公开句柄的析构只触发逻辑封口，不 join worker 或等待 driver。`MongoClient::Shutdown(deadline, reason)` 另限时等待自有 native worker 退出、由 native finalizer join 并归还 lease。`Cursor`、`Session`、`ChangeStream` 的 `Close(reason)` 只封口并异步请求所属 worker 释放资源；`Collection::Close()` 只封自己的入口。

## 公共值类型

### `Document`

`Document` 是一份 owning BSON 文档。它保留完整 BSON 字节，支持以下操作。

- 从 JSON 和 Extended JSON 构造。
- 输出 canonical 或 relaxed Extended JSON。
- 读取顶层字段和嵌套字段。
- 作为 filter、update、replacement、projection、sort、hint、pipeline、command、raw result 和 raw error details 的值。
- 对非法 BSON 在进入 driver 前返回 `InvalidArgument`。

`Document` 的内部字节布局不作为跨模块 wire 契约。所有跨异步边界的数据均复制到 owning 存储，driver view 只能在 worker 的一次调用内借用。

### `Bson`

`Bson` 是任意 BSON 值的 owning 表示，用于 `_id`、`upserted_id`、Distinct 返回值和数组元素。它至少覆盖 MongoDB 当前 driver 支持的以下类别。

- null、bool、int32、int64、double、decimal128。
- UTF-8 string、binary、ObjectId、UTC datetime、regular expression。
- Document 和 array。
- 未被高层结构化包装的合法 BSON 类型通过原始 owning 表示保留。

`Bson` 提供 Extended JSON 构造和序列化，也提供类型检查与显式 getter。隐式数值转换不进入公共 API。`Document` 和 `Bson` 都不暴露 `bsoncxx` view、value 或 allocator。

### 配置与调用选项

`MongoClientOptions` 取代 `MongoRuntimeConfig` 和 `MongoClientConfig`（均已删除），只包含 client 级配置。

- URI。
- worker 数量和有界接纳队列容量。
- server selection、connect、socket 和 wait queue 的物理超时。
- client 默认的 read concern、write concern 和 read preference。

数据库名、集合名、单次调用选项和 Session 不放入 client 配置。单次调用继续使用单调时钟绝对 deadline。Mongo driver 的阻塞上限仍由生效 URI 与单次 command option 共同约束，URI 已显式给出的值不被静默覆盖。

## 公共对象与接口形态

下面的签名表达职责和返回语义。`bbt_co_async` 标注的顺序入口在受管协程中直接执行并返回结果；集合方法也是顺序调用，入口检查执行域，执行期间保有参数和 owner。`bbt_co_await` 只标记调用，不负责执行或检查上下文。

```cpp
class MongoClient {
public:
    static result<std::shared_ptr<MongoClient>> Create(MongoClientOptions options);

    result<void> Start();
    result<std::shared_ptr<Database>> GetDatabase(std::string name);
    bbt_co_async result<std::shared_ptr<Session>> StartSession(const SessionOptions& options, const CallOptions& call);
    bbt_co_async result<std::shared_ptr<ChangeStream>> Watch(const ChangeStreamOptions& options, const CallOptions& call);
    result<void> Close(std::optional<Error> reason = std::nullopt);
    result<void> Shutdown(bbt::coroutine::Deadline deadline, std::optional<Error> reason = std::nullopt);
    bool IsClosed() const noexcept;
    std::optional<Error> CloseReason() const noexcept;
};

class Database {
public:
    result<std::shared_ptr<Collection>> GetCollection(std::string name);
    bbt_co_async result<Document> RunCommand(const Document& command, const CallOptions& call);
    bbt_co_async result<ListCollectionNamesResult> ListCollectionNames(const CallOptions& call);
    bbt_co_async result<Document> CreateCollection(std::string name, const CallOptions& call);
    bbt_co_async result<Document> DropCollection(std::string name, const CallOptions& call);
    bbt_co_async result<std::shared_ptr<ChangeStream>> Watch(const ChangeStreamOptions& options, const CallOptions& call);
};

// 源码中 Collection 是抽象句柄接口（virtual），由 detail 的 MongoCollImpl 实现；此处省略 virtual 只表达签名。
class Collection {
public:
    virtual void Close() noexcept = 0;
    virtual bool IsClosed() const noexcept = 0;

    bbt_co_async result<WriteResult> InsertOne(const Document& doc, const CallOptions& call);
    bbt_co_async result<WriteResult> InsertMany(const std::vector<Document>& docs, const CallOptions& call);
    bbt_co_async result<WriteResult> UpdateOne(const Document& filter, const Document& update, const CallOptions& call);
    bbt_co_async result<WriteResult> UpdateMany(const Document& filter, const Document& update, const CallOptions& call);
    bbt_co_async result<WriteResult> DeleteOne(const Document& filter, const CallOptions& call);
    bbt_co_async result<WriteResult> DeleteMany(const Document& filter, const CallOptions& call);
    bbt_co_async result<WriteResult> BulkWrite(const std::vector<WriteModel>& models, const BulkWriteOptions& options, const CallOptions& call);

    bbt_co_async result<std::optional<Document>> FindOne(const Document& filter, const CallOptions& call);
    bbt_co_async result<std::shared_ptr<Cursor>> Find(const Document& filter, const FindOptions& options, const CallOptions& call);
    bbt_co_async result<std::vector<Document>> FindAll(const Document& filter, const FindOptions& options, const CallOptions& call);
    bbt_co_async result<std::shared_ptr<Cursor>> Aggregate(const AggregateOptions& options, const CallOptions& call);
    bbt_co_async result<std::uint64_t> CountDocuments(const Document& filter, const CallOptions& call);
    bbt_co_async result<DistinctResult> Distinct(std::string field, const Document& filter, const DistinctOptions& options, const CallOptions& call);

    bbt_co_async result<CreateIndexResult> CreateIndex(const IndexModel& model, const CallOptions& call);
    bbt_co_async result<ListIndexesResult> ListIndexes(const CallOptions& call);
    bbt_co_async result<Document> DropIndex(std::string name, const CallOptions& call);
    bbt_co_async result<Document> DropIndexes(const CallOptions& call);

    bbt_co_async result<std::shared_ptr<ChangeStream>> Watch(const ChangeStreamOptions& options, const CallOptions& call);
};
```

`FindAll` 是有界便捷方法。它必须显式带有限 limit 或使用 client 的已验证上限，不能成为无界 cursor 的替代品。`Find`、`Aggregate` 和 Change Stream 永远通过流式句柄表达结果，不在初始调用中无界物化。

## Result 与错误语义

### 写入结果

所有写操作返回同一个 `WriteResult`。操作差异通过计数是否有值和 ID 列表表达，调用者只需要理解一套写入结果契约。

```cpp
struct WriteResult {
    bool acknowledged = false;

    // 只在当前操作定义该计数时有值。值为 0 表示操作适用且没有对应结果。
    std::optional<std::uint64_t> inserted_count;
    std::optional<std::uint64_t> matched_count;
    std::optional<std::uint64_t> modified_count;
    std::optional<std::uint64_t> deleted_count;
    std::optional<std::uint64_t> upserted_count;

    // key 是输入操作下标。单条操作固定使用下标 0。
    std::map<std::size_t, Bson> inserted_ids;
    std::map<std::size_t, Bson> upserted_ids;

    // 首个写命令回复：BulkWrite 为完整服务端回复；其他写入口可能只是驱动计数摘要。未确认写入时为空。
    std::optional<Document> raw_reply;

    // BulkWrite 的后续写命令回复，按接收顺序。
    std::vector<Document> additional_raw_replies{};
};
```

字段约束固定如下。

| 操作 | 有值的计数 | ID 列表 |
|---|---|---|
| `InsertOne` | `inserted_count` | `inserted_ids` 至多一个，下标为 0 |
| `InsertMany` | `inserted_count` | `inserted_ids` 按输入下标记录 |
| `UpdateOne`、`UpdateMany` | `matched_count`、`modified_count`；发生 upsert 时另有 `upserted_count` | 发生 upsert 时记录 `upserted_ids` |
| `ReplaceOne` 不是 `Collection` 的公共方法，替换语义只经 `BulkWrite` 的 `WriteModel` 表达 | 同 `BulkWrite` | 同 `BulkWrite` |
| `DeleteOne`、`DeleteMany` | `deleted_count` | 空 |
| `BulkWrite` | driver 回执提供的全部计数 | 插入和 upsert 分别按输入下标记录 |

`acknowledged == false` 时不假设任何计数或 ID 已由服务端确认，`raw_reply` 和 `additional_raw_replies` 为空。服务端确认了零条匹配、零条修改或零条删除时，对应 optional 有值且为 0。这一区分避免把“该字段不适用”和“该操作结果为零”混在一起。

确认成功的 `BulkWrite` 保留首个完整写命令 BSON 回复，后续写命令回复按接收顺序保存在 `additional_raw_replies`。模型类型混合和驱动拆批都可能产生多条命令，不能把它们合成为一个服务端回复。其他 CRUD 写操作的 `raw_reply` 仍可能是既有的驱动计数摘要，不保证是完整命令回复。

`matched_count == 0`、`modified_count == 0` 和 `deleted_count == 0` 都是成功结果。它们不转换成 `NotFound` 或 infra 异常。

`InsertMany` 和 `BulkWrite` 明确携带 ordered/unordered 选项。部分成功时错误结果保留请求数量、已完成数量、首个失败下标、服务端 `writeErrors` 和 `writeConcernError` 的 raw BSON。调用方必须以错误结果观察部分成功，不能根据返回错误推断“一个文档都没有写入”。

### 查询结果

`FindOne` 返回 owning 文档或 `std::nullopt`，`FindAll` 返回 owning 文档列表，`CountDocuments` 返回计数；这三个入口不公开原始回执。需要查询回执时使用 `NextBatch` 或 `RunCommand`。

```cpp
struct CursorBatch {
    std::vector<Document> documents;
    bool exhausted = false;
    Document raw_reply;
    std::vector<Document> additional_raw_replies;

    auto begin() const noexcept { return documents.begin(); }
    auto end() const noexcept { return documents.end(); }
};
```

- `NextBatch` 公开 owning 文档和 `exhausted`。创建游标时收到的 `find`/`aggregate` 回复由第一次读取交付，即使 `firstBatch` 为空；读取时收到的 `getMore` 回复（包括预取）由该次读取交付。首份回复在 `raw_reply`，其余按接收顺序在 `additional_raw_replies`。只读到已缓冲文档且没有新回复时，两者均为空。服务端批次与本地读取批次不要求一一对应，`Next` 仍只返回文档并推进同一位置。
- 这些接口在固定 worker 的同步 driver 调用期间通过池级命令监控复制完整 BSON，不从结果文档重建回执，也不改变关闭、取消或 lease 归还的仲裁。每次监控范围保留的 BSON 信封上限为 64 MiB，超限返回错误，不交付不完整的成功结果。
- `RunCommand` 直接返回完整 `Document`，作为未包装 Mongo 能力的入口。

### 原始回执边界

原始回执是有范围的承诺，不是对所有操作的承诺。

- 成功回执由固定 worker 上的池级“命令成功”回调同步复制为 owning `Document`。回调内不保存 op 或 owner 引用，回执也不从结构化结果反推。
- 保留完整回执的入口：`BulkWrite`（首个写命令回复在 `WriteResult::raw_reply`，后续写命令回复在 `additional_raw_replies`）；`Cursor` 的 `find`、`aggregate` 与 `getMore` 回复（在 `CursorBatch::raw_reply` 与 `additional_raw_replies`）；`ListCollectionNames` 与 `ListIndexes`（`raw_replies`，按接收顺序）。
- 其他写入口（`InsertOne`、`InsertMany`、`UpdateOne`、`UpdateMany`、`DeleteOne`、`DeleteMany`）的 `raw_reply` 仍可能只是驱动计数摘要，不承诺是完整命令回复。`FindOne`、`FindAll`、`CountDocuments` 不公开回执；需要回执时使用 `Find` 返回的 `Cursor::NextBatch`，或 `RunCommand`。
- 未确认写入（`acknowledged == false`）时回执字段为空。读取时只消耗本地缓冲、且没有新回复的 batch，其 raw 字段为空。
- 单次监控范围保留的 BSON 信封上限为 `4 × kMongoLimitsMaxFindResultBytes`，即 64 MiB。超限返回错误，不交付不完整的成功结果。
- 服务端错误的 raw BSON 属于错误结果，见「错误结果」。

### 错误结果

Mongo 服务端错误必须保留以下事实。

- 完整服务端错误文档，使用 immutable owning BSON payload。
- `codeName`、`code`、`writeErrors`、`writeConcernError` 和 `errorLabels`。
- 是否收到服务端回复，以及请求是否已经进入不可逆的 driver 执行阶段。

现有公共 `Error` 继续负责统一错误分类。为避免把 Mongo 类型耦合进 `Result.hpp`，在 `Error` 中增加通用 immutable raw payload，包含 media type 和 owning bytes。Mongo 错误将 media type 固定为 `application/bson`，并在 Mongo 公共辅助函数中恢复为 `Document`。`message` 仍只供人读，业务分支只能使用 `ErrorCode`、结构化字段和 raw payload。

错误分类遵循当前已落地语义。

| 场景 | `ErrorCode` | 服务端事实 |
|---|---|---|
| 参数、名称或 BSON 非法 | `InvalidArgument` | 没有 driver 服务端回执 |
| 队列或 pool 等待额度耗尽 | `Overloaded` | 没有服务端回执 |
| driver 侧选择、socket 或 stream 失败 | `Unavailable` | 无服务端回执，或回复未知 |
| 服务端明确拒绝 | `RemoteError` | 保留完整 raw error |
| 已写出请求但回复未知 | `OutcomeUnknown` | 保留 request phase 和 driver 原因 |
| 组件关闭 | `Closed` | 由 owner 逻辑收口发布 |
| deadline 或协程取消抢先 | `TimedOut` 或 `Cancelled` | 已进入 driver 的调用继续物理收口 |

## Cursor 设计

### 状态与所有权

`Cursor` 由 `Find` 或 `Aggregate` 创建。它包含逻辑状态、批次缓冲和一个 detail 层 cursor state。driver cursor 创建后固定在一个 worker 上使用，原因是当前选定 driver 的 cursor 和 client lease 不能跨 worker 任意迁移。

```text
Find
  └─ worker W 创建 driver cursor
       └─ CursorState 固定 worker W、lease 和 cursor
            ├─ NextBatch → 投递到 W
            ├─ Close → 投递到 W 释放 cursor
            └─ owner Close → 取消接纳并等待 W 物理收口
```

Cursor 提供批次、单项读取和关闭，不暴露 driver iterator 或 view。

```cpp
class Cursor {
public:
    bbt_co_async result<CursorBatch> NextBatch(
        const CursorOptions& options,
        const CallOptions& call);

    bbt_co_async result<std::optional<Document>> Next(
        const CursorOptions& options,
        const CallOptions& call);
    result<void> Close(std::optional<Error> reason = std::nullopt);
    bool IsClosed() const noexcept;
};
```

- `NextBatch` 通过 `exhausted` 标记耗尽；最后一批可以非空。耗尽后继续读返回空 batch 或 `std::nullopt`。`Next` 和 `NextBatch` 推进同一个位置。
- `FindOptions` 设置 limit、skip、sort 和 projection。`AggregateOptions` 持有有序 BSON stage 序列和服务端 batch size；`CursorOptions::batch_size` 限制单次 `NextBatch` 返回的文档数。
- driver getMore 不能被强杀。若读取因取消或 deadline 结束，游标封口，防止后续读取跳过已被 driver 消费但未交付的文档。
- `Close(reason)` 幂等封口，封口后新读取返回 `Closed`。固定 worker 异步释放 cursor 和 lease；调用不等待释放。
- Cursor 析构只请求释放，不在析构线程等待 worker。耗尽和 client Close 也在固定 worker 上收口。

### 异步遍历与 range-for

普通 C++ range-for 只适合已经取得的 batch。`CursorBatch` 提供同步 `begin/end`，因此下面的内层循环不需要额外语法。

```cpp
for (;;) {
    auto batch = bbt_co_await cursor->NextBatch(options, call);
    if (!batch)
        return result<void>::err(std::move(batch).error());

    for (const auto& document : batch.value()) {
        auto handled = bbt_co_await Handle(document);
        if (!handled)
            return result<void>::err(std::move(handled).error());
    }

    if (batch.value().exhausted)
        break;
}
return result<void>::ok();
```

Cursor 另外提供单项读取，适合业务需要逐项处理的场景。

```cpp
bbt_co_async result<std::optional<Document>> Next(
    const CursorOptions& options,
    const CallOptions& call);
```

它的规范使用方式是显式等待下一项，然后在循环体内等待业务异步操作。

```cpp
for (;;) {
    auto item = bbt_co_await cursor->Next(options, call);
    if (!item)
        return result<void>::err(std::move(item).error());
    if (!item.value())
        break;

    auto handled = bbt_co_await Handle(*item.value());
    if (!handled)
        return result<void>::err(std::move(handled).error());
}
return result<void>::ok();
```

如果上层把文档映射为带异步业务方法的对象，循环体可以自然写成 `bbt_co_await item->Foo()`。这个 await 只负责业务处理，下一项的获取仍由 Cursor 的 `Next` 负责。

`Cursor` 不直接实现标准 `begin/end`，原因有两点。

- 标准 range-for 的 `operator++` 没有异步返回位置，无法等待 MongoDB 的 getMore。
- 在 `operator++` 内部隐藏挂起会隐藏 `bbt_co_async` 声明与调用标记，也无法把 `result` 错误自然交给调用者。

`bbt_co_for` 如果需要，应作为 bbtools-coroutine 的通用语法糖设计，不能在 Mongo 模块内单独定义一套宏。它必须同时解决下一项等待、`result` 错误传播、循环体内异步操作和 Cursor 关闭。C++17 预处理器也无法可靠地把 `bbt_co_for (auto item : cursor)` 拆成变量声明和 range 表达式，因此候选语法应采用明确的参数形态，例如 `bbt_co_for(item, cursor)`。在 coroutine 层冻结通用语义之前，Mongo 先提供 `NextBatch`、`Next` 和 batch 的普通 range-for，避免把异步控制流藏进普通迭代器。

### `FindAll`

`FindAll` 复用 `Find` 和 `NextBatch`；要求 `1 ≤ FindOptions::limit ≤ kMongoLimitsMaxFindLimit`，并用同一个绝对期限。累计 BSON 字节超过 `kMongoLimitsMaxFindResultBytes` 返回 `result_too_large`，不交付部分结果。流式 `Find` 可以使用 `limit == 0`，无需把整个结果装入内存。

```cpp
FindOptions page;
page.limit = 20;
page.sort = sort;
auto rows = bbt_co_await collection->FindAll(filter, page, call);
if (!rows)
    return result<void>::err(std::move(rows).error());
for (const auto& document : rows.value())
    Consume(document);
```

## Database、命令与索引

### Database

Database 负责数据库级命令和集合句柄取得。

- `GetCollection`。
- `ListCollectionNames` 返回 `ListCollectionNamesResult`，包含 `names` 和按接收顺序保留 `listCollections` / `getMore` 完整 BSON 回复的 `raw_replies`。
- `CreateCollection`。
- `DropCollection`。
- `RunCommand`。

数据库级操作返回结构化结果时保留 raw command reply。没有高层包装的 Mongo 能力通过 `RunCommand` 使用，infra 不为每个命令复制一个业务类型。

### Index

Index 属于 Collection 的管理入口。

- 创建单索引和复合索引。
- 唯一、稀疏、TTL、部分和文本索引选项。
- `ListIndexes` 返回 `ListIndexesResult`，包含索引名称、规格以及按接收顺序保留 `listIndexes` / `getMore` 完整 BSON 回复的 `raw_replies`。
- 按名称删除索引。
- 删除全部非 `_id` 索引。

索引描述使用 infra 自有 `IndexModel` 和 `IndexOptions`。内部转换为 driver model，driver 类型不越过 detail 边界。

## Session、事务与 Concern

### Session

`MongoClient::StartSession` 创建 client 级 Session。Session 是拥有逻辑会话 ID 和 server session lease 的句柄，关闭时释放 lease。Session 的 operation 必须携带 session 引用，不能从业务线程直接访问 driver session。

### Transaction

第一版提供显式事务控制面。

```cpp
class Session {
public:
    bbt_co_async result<void> StartTransaction(
        const TransactionOptions& options,
        const CallOptions& call);
    bbt_co_async result<CommitResult> CommitTransaction(const CallOptions& call);
    bbt_co_async result<void> AbortTransaction(const CallOptions& call);
    result<void> Close(std::optional<Error> reason = std::nullopt);
};
```

- Session、transaction 和其操作绑定同一个 client owner。
- begin、commit、abort 都使用同一个 operation 管线。
- commit 的 `UnknownTransactionCommitResult` 和 `TransientTransactionError` 标签原样暴露。
- infra 不根据标签自动重试。`WithTransaction` 辅助方法如果实现，必须由调用者传入重试策略和总 deadline，不能隐藏重试预算。
- transaction 期间的连接或 worker 亲和由 detail state 管理，业务不接触 lease。

### Concern 与 Read Preference

Read concern、write concern 和 read preference 在 client、database、collection、session 和单次调用层级提供。覆盖规则固定为“单次调用 > session/transaction > collection > database > client 默认值”，每一层只覆盖自己显式给出的字段。空配置表示继承，不表示重置成 driver 默认以外的值。

## Change Stream

Change Stream 使用与 Cursor 相同的 batch/关闭/worker 亲和模型，区别是读取可能长时间等待。

- client、database、collection 三个入口分别创建 stream。
- pipeline、full document、resume token、start position、batch size 和 max await time 由 `ChangeStreamOptions` 表达。
- `Next` 返回 change event 的 owning `Document` 和 resume token `Bson`。
- 断线、取消、owner Close 和未知结果保留 request phase 与 raw driver error。
- infra 不实现事件分发、重放、持久化 resume token 或业务重试。

## 运行时结构

实现层保留现有执行边界，但去掉重复 owner 和重复转换。

```text
public MongoClient / Database / Collection
              │
              ▼
       MongoRuntime owner（detail，client 共享）
       ├─ pool lease
       ├─ worker group
       ├─ bounded queue
       ├─ operation registry
       └─ finalizer
              │
              ▼
       MongoOp
       ├─ one logical result
       ├─ one wait state
       ├─ owning request payload
       └─ optional cursor/session state
              │
              ▼
       driver 边界（detail）
       ├─ MongoDetail：BSON 校验、转换与错误分类
       ├─ MongoRuntime::RunDriverCall：同步 driver 调用
       ├─ MongoProcess：pool 域与成功回执捕获
       └─ 错误 raw BSON 在 worker 线程完成 owning 拷贝
```

`MongoOp` 是单次调用唯一的结果和等待 owner。worker 完成、deadline、取消和 owner Close 竞争同一个发布权。迟到 driver 结果只能完成物理收口，不能覆盖已交付的逻辑结果。

driver 类型只允许出现在 `bbt/infra/mongo/detail/` 内。成功回执在 worker 线程复制为 `Document` 后才离开 detail 层；错误 raw BSON 也在 worker 线程完成 owning 拷贝。

## 迁移状态

迁移已按垂直切片完成，源码为一次性切换，公共头不保留旧名别名。下表记录旧名、当前名与状态；旧名只作为历史出现，不是可用接口。

| 旧名（已取代） | 当前公共名 | 状态 |
|---|---|---|
| `CoMongoCli`（单集合客户端） | `MongoClient` → `Database` → `Collection` | 已删除，不在 `bbt/infra` 公共面出现 |
| `CoMongoDb`（资源 owner） | `MongoClient` | 已删除 |
| `CoMongoColl`（集合句柄） | `Collection`（经 `Database::GetCollection()` 取得） | 已删除 |
| `MongoRuntimeConfig`、`MongoClientConfig` | `MongoClientOptions` | 已删除 |
| `MongoDocument` | `Document` | 已删除 |
| `MongoUpdateResult` 及 `InsertOneResult`、`InsertManyResult`、`UpdateResult`、`DeleteResult`、`BulkWriteResult`、`FindOneResult` 等单操作结果结构 | `WriteResult`；查询结果见「查询结果」 | 已删除 |
| `Co` 前缀公共别名 | 无别名 | 已删除 |
| `MongoOpOutcome`（driver 结果的内部载荷） | 仍在 `detail/` 内使用，不进入公共头 | 内部保留；公共结果已按操作分层 |

下节「可检查的实现任务」是迁移时的任务切分，已作为历史保留；其中的文件路径是迁移前规划，不代表当前位置。

## 可检查的实现任务

> 历史记录：以下任务表是迁移时的切分，已由「迁移状态」取代；「允许修改」列是迁移前的规划路径。

| 任务 | 依赖 | 允许修改 | 完成检查 |
|---|---|---|---|
| T1 公共值与错误载荷 | 无 | `bbt/infra/Result.hpp`、`bbt/infra/mongo/Bson.*`、`bbt/infra/mongo/MongoTypes.*`、对应 unit | 编译 public header consumer，验证 BSON owning 往返、非法输入和 raw payload 生命周期 |
| T2 Client/Database/Collection 层级 | T1 | `bbt/infra/mongo/MongoClient.*`、`Collection.*`、新公共头、detail owner 文件、CMake | 编译并运行 owner/多句柄 unit，证明同一 client 共享 worker、不同 client 隔离、关闭后拒绝新句柄 |
| T3 基础 CRUD Result | T1、T2 | `MongoRuntime.*`、`MongoDetail.*`、Collection 实现、CRUD unit/live、example | 真实 Mongo 验证 inserted id、matched zero、upserted id、deleted count、raw result 和 DuplicateKey raw error |
| T4 Cursor、FindAll、Aggregate | T3 | Cursor 公共头与 detail、runtime operation、unit/live、async compile | 真实 Mongo 验证批次 range-for、单项 `Next`、getMore、limit、skip、projection、排序、耗尽、取消、关闭和资源回收 |
| T5 BulkWrite、Distinct、Database、Index、RunCommand | T3 | Database/Collection 公共头与 detail、unit/live、example | 真实 Mongo 验证部分成功、有序/无序、索引名称、命令 raw reply 和 distinct 值 |
| T6 Session、Transaction、Concern、Read Preference | T2、T3 | Session/option 公共头与 detail、unit/live、async compile | 真实 Mongo 验证事务成功、abort、commit 标签传递、层级覆盖和 session 关闭 |
| T7 Change Stream | T4、T6 | ChangeStream 公共头与 detail、live、async compile | 真实 Mongo 验证事件读取、resume token、max await time、断线、取消和 owner Close |
| T8 清理与迁移门 | T1-T7 | 旧公共头、旧 detail、CMake、examples、tests、现有 Mongo 文档 | `rg` 不再命中旧公共符号，public surface 不出现 driver 类型，指定 unit/live/async compile 全部通过 |
| T9 独立验证与审查 | T1-T8 | 不写产品代码，必要时只写验证记录 | 由未参与实现者执行构建、focused unit、async compile、live，复核本文每条公共承诺 |

T1 到 T3 是第一可交付垂直切片。T4 到 T7 依次扩展能力。T8 必须在所有消费者迁移后执行，不能提前留下兼容副本。T9 是关闭门，发现问题时增加带独立完成检查的修复任务，最多两轮后报告仍未关闭的发现。

## 验证边界

本节记录当前验证覆盖与未覆盖范围，不记录一次运行的数字；运行结果以对应提交的验证记录为准。

- 自动化覆盖：`mongo.unit`（owner、句柄、CRUD、游标、回执所有权与关闭语义的单元用例）、`mongo.async_compile`（静态校验协程入口顺序调用直接返回 `result<T>`）、`mongo.live`（真实 MongoDB 用例，包括 `t_owning_raw_replies_live`）。
- `mongo.live` 需要 `BBT_TEST_MONGO_URI`。未注入时用例输出 `skip:` 并计为 Skipped，不计为通过。
- 原始回执的真实后端证据来自单机（standalone）MongoDB 的 `BBT_MONGO_PHASE=A` 定向运行，只覆盖所选用例。
- 尚未覆盖，不得据此宣称通过：副本集场景（事务、Change Stream 与 resume token 依赖副本集）；`tests/mongo-live/run.sh` 的 PHASE=B（停止态必须失败）与 PHASE=C（重启后新 client 恢复）；完整 live 验收。
- 容器镜像以 `tests/mongo-live/compose.yml` 为准，当前为 `mongo:7.0`。历史 ADR 中的 `mongo:8.0` 只代表当时的本机临时容器。

## 验收标准

- 公共入口只包含 `MongoClient`、`Database`、`Collection`、`Document`、`Bson`、option、Result、Cursor、Session 和 Change Stream 等当前契约类型。
- 公共头不出现 mongocxx、bsoncxx、pool、worker、thread 或 driver exception。
- 同一 MongoClient 的多个 Database/Collection 共享 owner 资源，不随句柄数量创建 worker 或 pool。
- 所有写操作统一返回 `WriteResult`，保留 `acknowledged` 和适用的结构化字段；确认成功的 `BulkWrite` 另保留每条写命令的完整 BSON 回复。
- 服务端错误保留 raw BSON、code、codeName、error labels 和批量错误数组。
- `matched_count == 0` 是正常结果，DuplicateKey、write concern、部分批量成功、网络失败、超时、取消、关闭和回复未知都有稳定分类。
- Find、Aggregate 和 Change Stream 使用 Cursor/stream 语义，不强制无界物化。
- Cursor、Session、transaction 和 stream 的 driver state 不跨 worker 任意访问，物理释放由 owner 负责。
- 旧单集合入口及其残留文档、CMake 源文件和测试引用全部删除。
- unit、真实 Mongo live、async compile、公开消费示例和直接 consumer 验证覆盖迁移后的公共入口。

## Review Focus

实现评审需要额外核对以下五个容易被主流程掩盖的输入或失败模式。

- 查询 command 的 cursor id、firstBatch、getMore、exhausted、batch range-for 和单项 `Next` 组合必须由 T4 覆盖，避免只验证普通文档读取。
- 未确认服务端回复时的 write concern 和网络断开必须由 T3 覆盖，不能把错误结果当成未写入。
- unordered bulk write 的多项错误和部分成功必须由 T5 覆盖，不能只测试 ordered duplicate key。
- Session 与 transaction 共享 owner 关闭时的 lease 归还必须由 T6 覆盖，不能只验证 commit 成功。
- Change Stream 在 resume token 已发布但连接断开时的结果未知必须由 T7 覆盖，不能以普通 Cursor 的 exhausted 语义替代。

## 参考

- Issue #162，MongoDB 公共接口与 PyMongo 语义对齐。
- Issue #160，单次 `MongoOp` 等待、取消、关闭和结果收口。
- `bbt/infra/mongo/detail/MongoRuntime.hpp`，当前 owner、worker、queue、operation 和 finalizer 边界。
- `bbt/infra/mongo/detail/MongoRuntime.cc`，当前提交、worker 执行、driver 调用和结果转换路径。
- `bbt/infra/mongo/detail/MongoDetail.hpp`，当前 BSON 转换与错误分类边界。
- `docs/architecture/close-options-contract.md`，统一关闭控制面。
- `docs/decisions/0004-mongo-client-mongocxx-dependency.md`，driver 版本和私有前缀接入。
- `docs/decisions/0007-mongo-owner-handles.md`，owner 与轻量集合句柄的资源归属。