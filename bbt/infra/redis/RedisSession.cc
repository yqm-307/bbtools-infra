#include <bbt/infra/redis/RedisSession.hpp>

#include <algorithm>
#include <charconv>
#include <cmath>
#include <iterator>
#include <memory>
#include <mutex>
#include <string_view>
#include <utility>
#include <vector>

#include <bbt/infra/redis/RedisValueCodec.hpp>

#include "detail/RedisDetail.hpp"

namespace bbt::infra::redis {
namespace {

using Args = std::vector<std::string>;
using Type = RespValue::Type;

template <class T> result<T> Invalid()
{
    return result<T>::err(MakeError(ErrorCode::InvalidArgument, "redis: invalid command arguments"));
}

Args Append(Args args, Args tail)
{
    args.insert(args.end(), std::make_move_iterator(tail.begin()), std::make_move_iterator(tail.end()));
    return args;
}

Args Invocation(std::string command, std::string target, Args keys, Args args)
{
    Args prefix{std::move(command), std::move(target), std::to_string(keys.size())};
    return Append(Append(std::move(prefix), std::move(keys)), std::move(args));
}

std::string Seconds(std::chrono::milliseconds timeout)
{
    const auto ms = timeout.count();
    return std::to_string(ms / 1000) + '.' + std::to_string(1000 + ms % 1000).substr(1);
}

std::string ScoreText(double score)
{
    if (std::isinf(score)) {
        return score < 0 ? "-inf" : "+inf";
    }
    char text[32];
    const auto converted = std::to_chars(text, text + sizeof(text), score);
    return {text, converted.ptr};
}

template <class T> std::optional<T> ParseNumber(std::string_view text)
{
    T number{};
    const auto end = text.data() + text.size();
    const auto converted = std::from_chars(text.data(), end, number);
    if (converted.ec != std::errc{} || converted.ptr != end) {
        return std::nullopt;
    }
    return number;
}

template <class T> std::optional<T> DecodeReply(RespValue& reply)
{
    auto value = RedisValueCodec<T>::Decode(reply);
    if (!value) {
        return std::nullopt;
    }
    return std::optional<T>(std::in_place, std::move(value.value()));
}

std::optional<std::int64_t> Count(RespValue& reply)
{
    auto value = DecodeReply<std::int64_t>(reply);
    if (!value || *value < 0) {
        return std::nullopt;
    }
    return value;
}

std::optional<bool> Bit(RespValue& reply)
{
    const auto value = Count(reply);
    if (!value || *value > 1) {
        return std::nullopt;
    }
    return *value == 1;
}

std::optional<std::monostate> Ok(RespValue& reply)
{
    if (reply.GetType() != Type::Status || reply.GetText() != "OK") {
        return std::nullopt;
    }
    return std::monostate{};
}

std::optional<double> Score(RespValue& reply)
{
    if (reply.GetType() == Type::Double) {
        const auto score = reply.GetDouble();
        return std::isnan(score) ? std::nullopt : std::optional<double>(score);
    }
    const auto bulk = DecodeReply<std::string>(reply);
    if (!bulk) {
        return std::nullopt;
    }
    std::string_view text = *bulk;
    if (!text.empty() && text.front() == '+') {
        text.remove_prefix(1);
        if (text.empty() || text.front() == '-') {
            return std::nullopt;
        }
    }
    const auto number = ParseNumber<double>(text);
    return number && !std::isnan(*number) ? number : std::nullopt;
}

template <class T, std::optional<T> (*Read)(RespValue&)> std::optional<std::optional<T>> Nullable(RespValue& reply)
{
    if (reply.GetType() == Type::Nil) {
        return std::optional<std::optional<T>>(std::in_place);
    }
    auto value = Read(reply);
    if (!value) {
        return std::nullopt;
    }
    return std::optional<std::optional<T>>(std::in_place, std::move(value));
}

constexpr auto OptionalScore = Nullable<double, Score>;

template <class Item, class Tail, std::optional<Tail> (*ReadTail)(RespValue&)>
std::optional<std::vector<Item>> FlatPairs(RespValue& reply)
{
    if (reply.GetType() != Type::Array || reply.GetElements().size() % 2 != 0) {
        return std::nullopt;
    }
    auto elements = std::move(reply).GetElements();
    std::vector<Item> values;
    values.reserve(elements.size() / 2);
    for (std::size_t i = 0; i < elements.size(); i += 2) {
        auto first = DecodeReply<std::string>(elements[i]);
        auto second = ReadTail(elements[i + 1]);
        if (!first || !second) {
            return std::nullopt;
        }
        values.push_back(Item{std::move(*first), std::move(*second)});
    }
    return values;
}

constexpr auto Pairs = FlatPairs<HashEntries::value_type, std::string, DecodeReply<std::string>>;
constexpr auto FlatScores = FlatPairs<ScoredMember, double, Score>;

std::optional<Args> Members(RespValue& reply)
{
    if (reply.GetType() != Type::Set) {
        return DecodeReply<Args>(reply);
    }
    auto elements = std::move(reply).GetElements();
    Args values;
    values.reserve(elements.size());
    for (auto& element : elements) {
        auto member = DecodeReply<std::string>(element);
        if (!member) {
            return std::nullopt;
        }
        values.push_back(std::move(*member));
    }
    return values;
}

std::optional<std::vector<ScoredMember>> RangeScores(RespValue& reply)
{
    if (reply.GetType() != Type::Array) {
        return std::nullopt;
    }
    if (reply.GetElements().empty() || reply.GetElements().front().GetType() != Type::Array) {
        return FlatScores(reply);
    }
    auto elements = std::move(reply).GetElements();
    std::vector<ScoredMember> values;
    values.reserve(elements.size());
    for (auto& element : elements) {
        if (element.GetType() != Type::Array || element.GetElements().size() != 2
            || element.GetElements()[1].GetType() != Type::Double) {
            return std::nullopt;
        }
        auto pair = std::move(element).GetElements();
        auto member = DecodeReply<std::string>(pair[0]);
        auto score = Score(pair[1]);
        if (!member || !score) {
            return std::nullopt;
        }
        values.push_back({std::move(*member), *score});
    }
    return values;
}

std::optional<ListPop> PopPair(RespValue& reply)
{
    auto values = Pairs(reply);
    if (!values || values->size() != 1) {
        return std::nullopt;
    }
    return std::move(values->front());
}

constexpr auto BlockingPop = Nullable<ListPop, PopPair>;

std::optional<std::vector<StreamEntry>> Entries(RespValue& reply, bool allow_deleted)
{
    if (reply.GetType() != Type::Array) {
        return std::nullopt;
    }
    auto elements = std::move(reply).GetElements();
    std::vector<StreamEntry> entries;
    entries.reserve(elements.size());
    for (auto& element : elements) {
        if (element.GetType() != Type::Array || element.GetElements().size() != 2) {
            return std::nullopt;
        }
        auto pair = std::move(element).GetElements();
        auto id = DecodeReply<std::string>(pair[0]);
        if (!id || id->empty()) {
            return std::nullopt;
        }
        if (allow_deleted && pair[1].GetType() == Type::Nil) {
            entries.push_back({std::move(*id), std::nullopt});
            continue;
        }
        auto fields = Pairs(pair[1]);
        if (!fields || fields->empty()) {
            return std::nullopt;
        }
        entries.push_back({std::move(*id), std::move(fields)});
    }
    return entries;
}

std::optional<std::vector<StreamEntry>> LiveEntries(RespValue& reply)
{
    return Entries(reply, false);
}

std::optional<std::vector<StreamEntry>> ReadEntries(RespValue& reply, const std::string& key, bool allow_deleted)
{
    if (reply.GetType() == Type::Nil) {
        return std::vector<StreamEntry>{};
    }
    RespValue::Elements pair;
    if (reply.GetType() == Type::Map && reply.GetElements().size() == 2) {
        pair = std::move(reply).GetElements();
    } else if (reply.GetType() == Type::Array && reply.GetElements().size() == 1) {
        auto streams = std::move(reply).GetElements();
        auto& stream = streams.front();
        if (stream.GetType() != Type::Array || stream.GetElements().size() != 2) {
            return std::nullopt;
        }
        pair = std::move(stream).GetElements();
    } else {
        return std::nullopt;
    }
    if (pair[0].GetType() != Type::Bulk || pair[0].GetText() != key) {
        return std::nullopt;
    }
    return Entries(pair[1], allow_deleted);
}

void AppendReadOptions(Args& args, const StreamReadOptions& options)
{
    if (options.count) {
        args.insert(args.end(), {"COUNT", std::to_string(*options.count)});
    }
    if (options.block) {
        args.insert(args.end(), {"BLOCK", std::to_string(options.block->count())});
    }
}

void AppendScanOptions(Args& args, ScanOptions options)
{
    if (options.match) {
        args.emplace_back("MATCH");
        args.push_back(std::move(*options.match));
    }
    if (options.count) {
        args.insert(args.end(), {"COUNT", std::to_string(*options.count)});
    }
}

template <class Item, std::optional<std::vector<Item>> (*Read)(RespValue&)>
std::optional<ScanPage<Item>> Page(RespValue& reply)
{
    if (reply.GetType() != Type::Array || reply.GetElements().size() != 2) {
        return std::nullopt;
    }
    auto elements = std::move(reply).GetElements();
    if (elements[0].GetType() != Type::Bulk) {
        return std::nullopt;
    }
    auto cursor = ParseNumber<std::uint64_t>(elements[0].GetText());
    auto values = Read(elements[1]);
    if (!cursor || !values) {
        return std::nullopt;
    }
    return ScanPage<Item>{*cursor, std::move(*values)};
}

std::optional<RespValue> TakeReply(RespValue& reply)
{
    return std::move(reply);
}

// clang-format off
}
// clang-format on

template <class T, class Projection>
bbt_co_async result<T> RedisSession::Project(Args args, const CallOptions& input_options, Projection projection)
{
    const auto options = input_options;
    using Projected = std::invoke_result_t<Projection, RespValue&>;
    Projected value;
    auto reply = bbt_co_await ExecuteChecked(lease_, std::move(args), options, [&](RespValue& decoded) {
        if constexpr (!std::is_same_v<T, RespValue>) {
            redis_detail::StripReplyAttributes(decoded);
        }
        value = projection(decoded);
        return value.has_value();
    });
    if (!reply) {
        return result<T>::err(std::move(reply.error()));
    }
    if constexpr (std::is_void_v<T>) {
        return result<void>::ok();
    } else {
        return result<T>::ok(std::move(*value));
    }
}

bbt_co_async result<std::int64_t> RedisSession::LPush(
    std::string key,
    std::vector<std::string> values,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (values.empty()) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(Append({"LPUSH", std::move(key)}, std::move(values)), options, Count);
}

bbt_co_async result<std::int64_t> RedisSession::RPush(
    std::string key,
    std::vector<std::string> values,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (values.empty()) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(Append({"RPUSH", std::move(key)}, std::move(values)), options, Count);
}

bbt_co_async result<std::int64_t> RedisSession::SAdd(
    std::string key,
    std::vector<std::string> values,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (values.empty()) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(Append({"SADD", std::move(key)}, std::move(values)), options, Count);
}

bbt_co_async result<std::int64_t> RedisSession::SRem(
    std::string key,
    std::vector<std::string> values,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (values.empty()) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(Append({"SREM", std::move(key)}, std::move(values)), options, Count);
}

bbt_co_async result<std::int64_t> RedisSession::ZRem(
    std::string key,
    std::vector<std::string> values,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (values.empty()) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(Append({"ZREM", std::move(key)}, std::move(values)), options, Count);
}

bbt_co_async result<std::int64_t> RedisSession::PfAdd(
    std::string key,
    std::vector<std::string> values,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (values.empty()) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(Append({"PFADD", std::move(key)}, std::move(values)), options, Count);
}

bbt_co_async result<std::optional<std::string>> RedisSession::LPop(std::string key, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<std::optional<std::string>>(
        {"LPOP", std::move(key)}, options, DecodeReply<std::optional<std::string>>);
}

bbt_co_async result<std::optional<std::string>> RedisSession::RPop(std::string key, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<std::optional<std::string>>(
        {"RPOP", std::move(key)}, options, DecodeReply<std::optional<std::string>>);
}

bbt_co_async result<std::vector<std::string>> RedisSession::LRange(
    std::string key,
    std::int64_t start,
    std::int64_t stop,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<std::vector<std::string>>(
        {"LRANGE", std::move(key), std::to_string(start), std::to_string(stop)}, options, DecodeReply<Args>);
}

bbt_co_async result<std::optional<ListPop>> RedisSession::BLPop(
    std::vector<std::string> keys,
    std::chrono::milliseconds timeout,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (keys.empty() || timeout.count() < 0) {
        return Invalid<std::optional<ListPop>>();
    }
    auto args = Append({"BLPOP"}, std::move(keys));
    args.push_back(Seconds(timeout));
    return bbt_co_await Project<std::optional<ListPop>>(std::move(args), options, BlockingPop);
}

bbt_co_async result<std::optional<ListPop>> RedisSession::BRPop(
    std::vector<std::string> keys,
    std::chrono::milliseconds timeout,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (keys.empty() || timeout.count() < 0) {
        return Invalid<std::optional<ListPop>>();
    }
    auto args = Append({"BRPOP"}, std::move(keys));
    args.push_back(Seconds(timeout));
    return bbt_co_await Project<std::optional<ListPop>>(std::move(args), options, BlockingPop);
}

bbt_co_async result<std::vector<std::string>> RedisSession::SMembers(std::string key, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<std::vector<std::string>>({"SMEMBERS", std::move(key)}, options, Members);
}

bbt_co_async result<bool> RedisSession::SIsMember(std::string key, std::string member, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<bool>({"SISMEMBER", std::move(key), std::move(member)}, options, Bit);
}

bbt_co_async result<std::int64_t> RedisSession::ZAdd(std::string key, ScoredMember entry, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (std::isnan(entry.score)) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(
        {"ZADD", std::move(key), ScoreText(entry.score), std::move(entry.member)}, options, Count);
}

bbt_co_async result<std::optional<double>> RedisSession::ZScore(
    std::string key,
    std::string member,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<std::optional<double>>(
        {"ZSCORE", std::move(key), std::move(member)}, options, OptionalScore);
}

bbt_co_async result<std::vector<ScoredMember>> RedisSession::ZRange(
    std::string key,
    std::int64_t start,
    std::int64_t stop,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<std::vector<ScoredMember>>(
        {"ZRANGE", std::move(key), std::to_string(start), std::to_string(stop), "WITHSCORES"}, options, RangeScores);
}

bbt_co_async result<bool> RedisSession::GetBit(std::string key, std::uint32_t offset, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<bool>({"GETBIT", std::move(key), std::to_string(offset)}, options, Bit);
}

bbt_co_async result<bool> RedisSession::SetBit(
    std::string key,
    std::uint32_t offset,
    bool value,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<bool>(
        {"SETBIT", std::move(key), std::to_string(offset), value ? "1" : "0"}, options, Bit);
}

bbt_co_async result<std::int64_t> RedisSession::BitCount(std::string key, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<std::int64_t>({"BITCOUNT", std::move(key)}, options, Count);
}

bbt_co_async result<std::int64_t> RedisSession::PfCount(std::vector<std::string> keys, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (keys.empty()) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(Append({"PFCOUNT"}, std::move(keys)), options, Count);
}

bbt_co_async result<void> RedisSession::PfMerge(
    std::string destination,
    std::vector<std::string> keys,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (keys.empty()) {
        return Invalid<void>();
    }
    return bbt_co_await Project<void>(Append({"PFMERGE", std::move(destination)}, std::move(keys)), options, Ok);
}

bbt_co_async result<std::string> RedisSession::XAdd(
    std::string key,
    std::string id,
    HashEntries fields,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (id.empty() || fields.empty()) {
        return Invalid<std::string>();
    }
    Args args{"XADD", std::move(key), std::move(id)};
    for (auto& [field, value] : fields) {
        args.push_back(std::move(field));
        args.push_back(std::move(value));
    }
    return bbt_co_await Project<std::string>(std::move(args), options, DecodeReply<std::string>);
}

bbt_co_async result<std::vector<StreamEntry>> RedisSession::XRange(
    std::string key,
    std::string start,
    std::string end,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (start.empty() || end.empty()) {
        return Invalid<std::vector<StreamEntry>>();
    }
    return bbt_co_await Project<std::vector<StreamEntry>>(
        {"XRANGE", std::move(key), std::move(start), std::move(end)}, options, LiveEntries);
}

bbt_co_async result<void> RedisSession::XGroupCreate(
    std::string key,
    std::string group,
    std::string id,
    bool make_stream,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (id.empty()) {
        return Invalid<void>();
    }
    Args args{"XGROUP", "CREATE", std::move(key), std::move(group), std::move(id)};
    if (make_stream) {
        args.emplace_back("MKSTREAM");
    }
    return bbt_co_await Project<void>(std::move(args), options, Ok);
}

bbt_co_async result<std::vector<StreamEntry>> RedisSession::XRead(
    std::string key,
    std::string id,
    StreamReadOptions read,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (id.empty() || (read.count && *read.count <= 0) || (read.block && read.block->count() < 0)) {
        return Invalid<std::vector<StreamEntry>>();
    }
    Args args = {"XREAD"};
    AppendReadOptions(args, read);
    args.insert(args.end(), {"STREAMS", key, std::move(id)});
    return bbt_co_await Project<std::vector<StreamEntry>>(
        std::move(args), options, [key = std::move(key)](RespValue& reply) { return ReadEntries(reply, key, false); });
}

bbt_co_async result<std::vector<StreamEntry>> RedisSession::XReadGroup(
    std::string key,
    std::string group,
    std::string consumer,
    std::string id,
    StreamReadOptions read,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (id.empty() || (read.count && *read.count <= 0) || (read.block && read.block->count() < 0)) {
        return Invalid<std::vector<StreamEntry>>();
    }
    Args args = {"XREADGROUP", "GROUP", std::move(group), std::move(consumer)};
    AppendReadOptions(args, read);
    args.insert(args.end(), {"STREAMS", key, std::move(id)});
    return bbt_co_await Project<std::vector<StreamEntry>>(
        std::move(args), options, [key = std::move(key)](RespValue& reply) { return ReadEntries(reply, key, true); });
}

bbt_co_async result<std::int64_t> RedisSession::XAck(
    std::string key,
    std::string group,
    std::vector<std::string> ids,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (ids.empty() || std::any_of(ids.begin(), ids.end(), [](const auto& id) { return id.empty(); })) {
        return Invalid<std::int64_t>();
    }
    return bbt_co_await Project<std::int64_t>(
        Append({"XACK", std::move(key), std::move(group)}, std::move(ids)), options, Count);
}

bbt_co_async result<ScanPage<std::string>> RedisSession::Scan(
    std::uint64_t cursor,
    ScanOptions scan,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (scan.count && *scan.count <= 0) {
        return Invalid<ScanPage<std::string>>();
    }
    Args args{"SCAN", std::to_string(cursor)};
    AppendScanOptions(args, std::move(scan));
    return bbt_co_await Project<ScanPage<std::string>>(std::move(args), options, Page<std::string, DecodeReply<Args>>);
}

bbt_co_async result<ScanPage<HashEntries::value_type>> RedisSession::HScan(
    std::string key,
    std::uint64_t cursor,
    ScanOptions scan,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (scan.count && *scan.count <= 0) {
        return Invalid<ScanPage<HashEntries::value_type>>();
    }
    Args args{"HSCAN", std::move(key), std::to_string(cursor)};
    AppendScanOptions(args, std::move(scan));
    return bbt_co_await Project<ScanPage<HashEntries::value_type>>(
        std::move(args), options, Page<HashEntries::value_type, Pairs>);
}

bbt_co_async result<ScanPage<std::string>> RedisSession::SScan(
    std::string key,
    std::uint64_t cursor,
    ScanOptions scan,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (scan.count && *scan.count <= 0) {
        return Invalid<ScanPage<std::string>>();
    }
    Args args{"SSCAN", std::move(key), std::to_string(cursor)};
    AppendScanOptions(args, std::move(scan));
    return bbt_co_await Project<ScanPage<std::string>>(std::move(args), options, Page<std::string, DecodeReply<Args>>);
}

bbt_co_async result<ScanPage<ScoredMember>> RedisSession::ZScan(
    std::string key,
    std::uint64_t cursor,
    ScanOptions scan,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (scan.count && *scan.count <= 0) {
        return Invalid<ScanPage<ScoredMember>>();
    }
    Args args{"ZSCAN", std::move(key), std::to_string(cursor)};
    AppendScanOptions(args, std::move(scan));
    return bbt_co_await Project<ScanPage<ScoredMember>>(std::move(args), options, Page<ScoredMember, FlatScores>);
}

bbt_co_async result<std::string> RedisSession::ScriptLoad(std::string script, const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<std::string>({"SCRIPT", "LOAD", std::move(script)}, options, DecodeReply<std::string>);
}

bbt_co_async result<std::string> RedisSession::FunctionLoad(
    std::string library,
    bool replace,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    Args args{"FUNCTION", "LOAD"};
    if (replace) {
        args.emplace_back("REPLACE");
    }
    args.push_back(std::move(library));
    return bbt_co_await Project<std::string>(std::move(args), options, DecodeReply<std::string>);
}

bbt_co_async result<RespValue> RedisSession::Eval(
    std::string script,
    std::vector<std::string> keys,
    std::vector<std::string> args,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    return bbt_co_await Project<RespValue>(
        Invocation("EVAL", std::move(script), std::move(keys), std::move(args)), options, TakeReply);
}

bbt_co_async result<RespValue> RedisSession::EvalSha(
    std::string sha,
    std::vector<std::string> keys,
    std::vector<std::string> args,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (sha.empty()) {
        return Invalid<RespValue>();
    }
    return bbt_co_await Project<RespValue>(
        Invocation("EVALSHA", std::move(sha), std::move(keys), std::move(args)), options, TakeReply);
}

bbt_co_async result<RespValue> RedisSession::FCall(
    std::string function,
    std::vector<std::string> keys,
    std::vector<std::string> args,
    const CallOptions& options)
{
    bbt::coroutine::RequireCoroutineContext();
    if (function.empty()) {
        return Invalid<RespValue>();
    }
    return bbt_co_await Project<RespValue>(
        Invocation("FCALL", std::move(function), std::move(keys), std::move(args)), options, TakeReply);
}

namespace detail {

class RedisPipelineState {
    friend class bbt::infra::redis::RedisPipeline;

    std::mutex mutex;
    const std::shared_ptr<void> lease;
    std::vector<std::vector<std::string>> commands;
    bool sealed = false;

public:
    explicit RedisPipelineState(std::shared_ptr<void> value) :
        lease(std::move(value))
    {
    }

    RedisPipelineState(const RedisPipelineState&) = delete;
    RedisPipelineState& operator=(const RedisPipelineState&) = delete;
};

// clang-format off
}
// clang-format on

result<RedisPipeline> RedisSession::BeginPipeline()
{
    if (auto admitted = CheckPipelineAdmission(); !admitted) {
        return result<RedisPipeline>::err(std::move(admitted.error()));
    }
    return result<RedisPipeline>::ok(
        RedisPipeline(std::make_shared<detail::RedisPipelineState>(std::shared_ptr<void>(lease_))));
}

RedisPipeline::~RedisPipeline() noexcept
{
    (void)Close();
}

result<void> RedisPipeline::Append(std::vector<std::string> args)
{
    if (!state_) {
        return result<void>::err(MakeError(ErrorCode::Closed, "redis pipeline: already finished"));
    }
    std::lock_guard<std::mutex> lock(state_->mutex);
    if (state_->sealed) {
        return result<void>::err(MakeError(ErrorCode::Closed, "redis pipeline: already finished"));
    }
    if (args.empty() || args.front().empty()) {
        return result<void>::err(MakeError(ErrorCode::InvalidArgument, "redis pipeline: empty command"));
    }
    state_->commands.push_back(std::move(args));
    return result<void>::ok();
}

bbt_co_async result<RedisPipelineResult> RedisPipeline::Execute(const CallOptions& input_options)
{
    bbt::coroutine::RequireCoroutineContext();
    const auto state = state_;
    const auto options = input_options;
    if (!state) {
        return result<RedisPipelineResult>::err(MakeError(ErrorCode::Closed, "redis pipeline: already finished"));
    }
    std::vector<Args> commands;
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->sealed) {
            return result<RedisPipelineResult>::err(MakeError(ErrorCode::Closed, "redis pipeline: already finished"));
        }
        state->sealed = true;
        commands.swap(state->commands);
    }
    return bbt_co_await RedisSession::ExecutePipeline(
        std::static_pointer_cast<RedisSession::Lease>(state->lease), std::move(commands), options);
}

result<void> RedisPipeline::Close(std::optional<Error>)
{
    if (state_) {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->sealed = true;
        state_->commands.clear();
    }
    return result<void>::ok();
}

// clang-format off
}
// clang-format on
