#include <Interpreters/SharedCatalog/SharedCatalogHistory.h>

#include <Backups/SnapshotCommon.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <charconv>
#include <limits>
#include <unordered_set>

#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_FORMAT;
}

namespace
{

constexpr size_t HISTORY_NUMBER_DIGITS = 10;

/// The lines of an entry. As in the records: a value has no newline, `appendEscapedRecordValue` escapes it.
class LineReader
{
public:
    explicit LineReader(std::string_view data_) : data(data_) {}

    bool isEnd() const { return data.empty(); }

    std::optional<std::string_view> readLine()
    {
        const size_t end = data.find('\n');
        if (end == std::string_view::npos)
            return std::nullopt;
        const auto line = data.substr(0, end);
        data.remove_prefix(end + 1);
        return line;
    }

    /// The rest of the next line if it begins with `key: `; otherwise nothing is read.
    std::optional<std::string_view> tryReadField(std::string_view key)
    {
        if (!data.starts_with(key) || !data.substr(key.size()).starts_with(": "))
            return std::nullopt;
        auto line = readLine();
        if (line)
            line->remove_prefix(key.size() + 2);
        return line;
    }

private:
    std::string_view data;
};

/// Takes the text up to the next space.
std::string_view takeWord(std::string_view & text)
{
    const size_t space = text.find(' ');
    const auto word = text.substr(0, space);
    text.remove_prefix(space == std::string_view::npos ? text.size() : space + 1);
    return word;
}

template <typename T>
bool tryParsePositive(std::string_view text, T & value)
{
    if (text.empty() || text.front() < '1' || text.front() > '9')
        return false;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
    return error == std::errc{} && end == text.data() + text.size();
}

bool tryParseUUIDWord(std::string_view text, UUID & uuid)
{
    if (!isCanonicalUUIDString(text))
        return false;
    uuid = parseFromString<UUID>(text);
    return uuid != UUIDHelpers::Nil;
}

[[noreturn]] void throwMalformed(const String & what, std::string_view problem)
{
    throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Entry {} in the history of the Shared Catalog is malformed: {}", what, problem);
}

}

String CatalogHistoryEntry::serialize() const
{
    String data(SNAPSHOT_MOUNT_RECORD_HEADER);
    data += '\n';
    auto add_field = [&](std::string_view key, std::string_view value)
    {
        data += key;
        data += ": ";
        appendEscapedRecordValue(data, value);
        data += '\n';
    };
    add_field("operation_id", toString(operation_id));
    add_field("time", std::to_string(time));
    add_field("initiator", initiator);
    add_field("query_id", query_id);
    add_field("query", query);
    for (const auto & object : changed)
        add_field("changed", fmt::format("{} {} {} {}",
            toString(object.uuid), serializeInstanceCzxid(object.record_czxid), object.new_version, object.record.serialize()));
    for (const auto & object : removed)
        add_field("removed", fmt::format("{} {}", toString(object.uuid), object.record_czxid));
    for (const auto & object : bumped)
        add_field("bumped", fmt::format("{} {} {}", toString(object.uuid), object.record_czxid, object.new_version));
    return data;
}

CatalogHistoryEntry CatalogHistoryEntry::parse(const String & what, std::string_view data)
{
    LineReader reader(data);
    if (reader.readLine() != SNAPSHOT_MOUNT_RECORD_HEADER)
        throwMalformed(what, "its format version is not known");

    auto read_value = [&](std::string_view key) -> String
    {
        const auto line = reader.tryReadField(key);
        auto value = line ? tryUnescapeRecordValue(*line) : std::nullopt;
        if (!value)
            throwMalformed(what, fmt::format("no valid field `{}` where it must be", key));
        return std::move(*value);
    };

    CatalogHistoryEntry entry;
    if (!tryParseUUIDWord(read_value("operation_id"), entry.operation_id) || !tryParsePositive(read_value("time"), entry.time))
        throwMalformed(what, "`operation_id` or `time` has a bad value");
    entry.initiator = read_value("initiator");
    entry.query_id = read_value("query_id");
    entry.query = read_value("query");

    while (const auto line = reader.tryReadField("changed"))
    {
        const auto value = tryUnescapeRecordValue(*line);
        if (!value)
            throwMalformed(what, "a bad value of `changed`");
        std::string_view rest = *value;
        Changed object;
        if (!tryParseUUIDWord(takeWord(rest), object.uuid) || !tryParseInstanceCzxid(takeWord(rest), object.record_czxid))
            throwMalformed(what, "a bad identity in `changed`");
        const auto version = takeWord(rest);
        if (version != "0" && !tryParsePositive(version, object.new_version))
            throwMalformed(what, "a bad version in `changed`");
        object.record = CatalogRecord::parse(fmt::format("{} in the history entry {}", toString(object.uuid), what), rest);
        entry.changed.push_back(std::move(object));
    }
    while (const auto line = reader.tryReadField("removed"))
    {
        std::string_view rest = *line;
        Removed object;
        if (!tryParseUUIDWord(takeWord(rest), object.uuid) || !tryParsePositive(takeWord(rest), object.record_czxid) || !rest.empty())
            throwMalformed(what, "a bad value of `removed`");
        entry.removed.push_back(object);
    }
    while (const auto line = reader.tryReadField("bumped"))
    {
        std::string_view rest = *line;
        Bumped object;
        if (!tryParseUUIDWord(takeWord(rest), object.uuid) || !tryParsePositive(takeWord(rest), object.record_czxid)
            || !tryParsePositive(takeWord(rest), object.new_version) || !rest.empty())
            throwMalformed(what, "a bad value of `bumped`");
        entry.bumped.push_back(object);
    }
    if (!reader.isEnd())
        throwMalformed(what, "an unknown, repeated or misplaced field");
    if (const auto problem = entry.findProblem())
        throwMalformed(what, *problem);
    return entry;
}

std::optional<UUID> CatalogHistoryEntry::tryGetOperationId(std::string_view data)
{
    LineReader reader(data);
    if (reader.readLine() != SNAPSHOT_MOUNT_RECORD_HEADER)
        return std::nullopt;
    const auto line = reader.tryReadField("operation_id");
    UUID uuid;
    if (!line || !tryParseUUIDWord(*line, uuid))
        return std::nullopt;
    return uuid;
}

std::optional<String> CatalogHistoryEntry::findProblem() const
{
    if (changed.empty() && removed.empty() && bumped.empty())
        return "it changes nothing";

    std::unordered_set<UUID> uuids;
    for (const auto & object : changed)
    {
        if (!uuids.insert(object.uuid).second)
            return "an object is mentioned twice";
        if (object.record.stage == CatalogObjectStage::Intention)
            return "it has an INTENTION, which is not visible";
        if (object.record.operation_id != operation_id)
            return "a changed record is of another operation";
        const bool is_new_database = object.record.isDatabase() && object.record.stage == CatalogObjectStage::Created && object.new_version == 0;
        if (object.record_czxid.has_value() == is_new_database)
            return "only the record of a new database has the czxid `self` and the version 0";
        if (!is_new_database && (object.new_version <= 0 || *object.record_czxid <= 0))
            return "a changed record has a bad identity";
    }
    for (const auto & object : removed)
    {
        if (!uuids.insert(object.uuid).second)
            return "an object is mentioned twice";
        if (object.record_czxid <= 0)
            return "a removed record has a bad identity";
    }
    for (const auto & object : bumped)
    {
        if (!uuids.insert(object.uuid).second)
            return "an object is mentioned twice";
        if (object.record_czxid <= 0 || object.new_version <= 0)
            return "a record with a new version has a bad identity";
    }
    return std::nullopt;
}

String getCatalogHistoryNodeName(Int32 seq)
{
    return fmt::format("{}{:010}", CATALOG_HISTORY_NODE_PREFIX, seq);
}

Int32 parseCatalogHistoryNodeName(std::string_view name)
{
    Int32 seq = 0;
    if (name.size() == CATALOG_HISTORY_NODE_PREFIX.size() + HISTORY_NUMBER_DIGITS && name.starts_with(CATALOG_HISTORY_NODE_PREFIX))
    {
        const auto number = name.substr(CATALOG_HISTORY_NODE_PREFIX.size());
        const auto [end, error] = std::from_chars(number.data(), number.data() + number.size(), seq);
        if (std::ranges::all_of(number, isNumericASCII) && error == std::errc{} && end == number.data() + number.size())
            return seq;
    }
    throw Exception(ErrorCodes::UNKNOWN_FORMAT, "The history of the Shared Catalog has an unknown node '{}'", name);
}

size_t planCatalogHistoryTrim(const std::vector<CatalogHistoryNode> & nodes, const CatalogHistoryLimits & limits)
{
    size_t bytes_left = 0;
    int64_t now_ms = 0;
    for (const auto & node : nodes)
    {
        bytes_left += node.bytes;
        now_ms = std::max(now_ms, node.ctime_ms);
    }

    size_t count = 0;
    for (const auto & node : nodes)
    {
        const size_t entries_left = nodes.size() - count;
        const bool too_many_bytes = bytes_left > limits.max_bytes;
        if (entries_left <= CatalogHistoryLimits::MIN_ENTRIES || (entries_left <= limits.max_entries && !too_many_bytes))
            break;
        if (!too_many_bytes && now_ms - node.ctime_ms < CatalogHistoryLimits::MIN_AGE_MS)
            break;
        bytes_left -= node.bytes;
        ++count;
    }
    return count;
}

size_t trimCatalogHistory(
    const zkutil::ZooKeeperPtr & zookeeper, const String & history_path, const CatalogHistoryLimits & limits, const LoggerPtr & log)
{
    auto responses = zookeeper->getChildren(
        std::vector<std::string>{history_path}, Coordination::ListRequestType::ALL, /*with_stat=*/ true, /*with_data=*/ false);
    const auto & list = responses[0];
    if (list.stats.size() != list.names.size())
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Keeper has not returned the stats of the history of the Shared Catalog");

    std::vector<CatalogHistoryNode> nodes;
    nodes.reserve(list.names.size());
    for (size_t i = 0; i < list.names.size(); ++i)
        nodes.push_back({
            .seq = parseCatalogHistoryNodeName(list.names[i]),
            .bytes = static_cast<size_t>(std::max(0, list.stats[i].dataLength)),
            .ctime_ms = list.stats[i].ctime});
    std::ranges::sort(nodes, {}, &CatalogHistoryNode::seq);

    const size_t count = planCatalogHistoryTrim(nodes, limits);
    size_t removed = 0;
    while (removed < count)
    {
        const size_t end = std::min(count, removed + zkutil::MULTI_BATCH_SIZE);
        Coordination::Requests ops;
        for (size_t i = removed; i < end; ++i)
            ops.emplace_back(zkutil::makeRemoveRequest(history_path + "/" + getCatalogHistoryNodeName(nodes[i].seq), -1));
        Coordination::Responses remove_responses;
        const auto code = zookeeper->tryMulti(ops, remove_responses);
        if (code == Coordination::Error::ZNONODE)
            break;   /// Another server trims it now. It has removed a prefix as well, so there is no hole.
        zkutil::KeeperMultiException::check(code, ops, remove_responses);
        removed = end;
    }
    if (removed)
        LOG_DEBUG(log, "Removed {} old entries of {} from the history of the Shared Catalog", removed, nodes.size());
    return removed;
}

}
