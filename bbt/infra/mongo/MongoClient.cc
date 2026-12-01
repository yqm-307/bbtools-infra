#include <bbt/infra/mongo/MongoClient.hpp>

#include <utility>

#include <bbt/infra/mongo/detail/MongoCollImpl.hpp>

namespace bbt::infra::mongo {

result<std::shared_ptr<MongoClient>> MongoClient::Create(MongoClientOptions options)
{
    auto valid = ValidateMongoClientOptions(options);
    if (!valid)
        return result<std::shared_ptr<MongoClient>>::err(std::move(valid).error());
    auto info = mongo_detail::NewObjectInfo("infra.mongo_rt");
    if (!info)
        return result<std::shared_ptr<MongoClient>>::err(std::move(info).error());
    auto runtime = mongo_detail::MongoRuntime::Create(std::move(options), std::move(info).value());
    return result<std::shared_ptr<MongoClient>>::ok(std::shared_ptr<MongoClient>(new MongoClient(std::move(runtime))));
}

MongoClient::MongoClient(std::shared_ptr<mongo_detail::MongoRuntime> runtime)
    : m_runtime(std::move(runtime))
{
}

MongoClient::~MongoClient()
{
    (void)Close();
}

result<void> MongoClient::Start()
{
    return m_runtime->Start();
}

result<std::shared_ptr<Database>> MongoClient::GetDatabase(std::string name)
{
    if (name.empty() || name.find('\0') != std::string::npos)
        return result<std::shared_ptr<Database>>::err(
            MakeError(ErrorCode::InvalidArgument, "invalid mongo database name"));
    auto ready = m_runtime->CheckHandleAdmission();
    if (!ready)
        return result<std::shared_ptr<Database>>::err(std::move(ready).error());
    return result<std::shared_ptr<Database>>::ok(
        std::shared_ptr<Database>(new Database(shared_from_this(), std::move(name))));
}

result<void> MongoClient::Close(const CloseOptions& options)
{
    return m_runtime->Close(options);
}

bool MongoClient::IsClosed() const noexcept
{
    return m_runtime->IsClosed();
}

std::optional<Error> MongoClient::CloseReason() const noexcept
{
    return m_runtime->CloseReason();
}

Database::Database(std::shared_ptr<MongoClient> client, std::string name)
    : m_client(std::move(client))
    , m_name(std::move(name))
{
}

result<std::shared_ptr<Collection>> Database::GetCollection(std::string name)
{
    if (name.empty() || name.find('\0') != std::string::npos)
        return result<std::shared_ptr<Collection>>::err(
            MakeError(ErrorCode::InvalidArgument, "invalid mongo collection name"));
    auto ready = m_client->m_runtime->CheckHandleAdmission();
    if (!ready)
        return result<std::shared_ptr<Collection>>::err(std::move(ready).error());
    return result<std::shared_ptr<Collection>>::ok(
        std::make_shared<mongo_detail::MongoCollImpl>(m_client, mongo_detail::MongoTarget{m_name, std::move(name)}));
}

// clang-format off
}
// clang-format on
