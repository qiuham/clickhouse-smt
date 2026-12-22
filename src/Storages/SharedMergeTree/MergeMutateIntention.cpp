#include <Storages/SharedMergeTree/MergeMutateIntention.h>

#include <Storages/StorageSharedMergeTree.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace
{
constexpr auto FORMAT = "format version: 1\n";
}

String MergeMutateIntention::toString() const
{
    WriteBufferFromOwnString out;
    out << FORMAT
        << "id: " << id << "\n"
        << "type: " << type << "\n"
        << "result: " << result_name << "\n"
        << "replica: " << escape << replica << "\n"
        << "replica_generation: " << replica_generation << "\n"
        << "deduplicate: " << deduplicate << "\n"
        << "cleanup: " << cleanup << "\n"
        << "final: " << final << "\n"
        << "merge_type: " << static_cast<UInt32>(merge_type) << "\n"
        << "deduplicate_by_columns: " << deduplicate_by_columns.size() << "\n";
    for (const auto & column : deduplicate_by_columns)
        out << escape << column << "\n";
    out << "sources: " << sources.size() << "\n";
    for (const auto & source : sources)
        out << source.name << "\t" << source.czxid << "\n";
    if (!patch_parts.empty())
    {
        out << "patch_parts: " << patch_parts.size() << "\n";
        for (const auto & patch : patch_parts)
            out << patch << "\n";
    }
    if (isMutation())
        out << "mutation_version: " << mutation_version << "\n"
            << "alter_version: " << alter_version << "\n";
    return out.str();
}

MergeMutateIntention MergeMutateIntention::parse(const String & value)
{
    MergeMutateIntention res;
    ReadBufferFromString in(value);
    assertString(FORMAT, in);
    in >> "id: " >> res.id >> "\n";
    in >> "type: " >> res.type >> "\n";
    in >> "result: " >> res.result_name >> "\n";
    in >> "replica: " >> escape >> res.replica >> "\n";
    in >> "replica_generation: " >> res.replica_generation >> "\n";
    in >> "deduplicate: " >> res.deduplicate >> "\n";
    in >> "cleanup: " >> res.cleanup >> "\n";
    in >> "final: " >> res.final >> "\n";
    UInt32 merge_type = 0;
    in >> "merge_type: " >> merge_type >> "\n";
    res.merge_type = static_cast<UInt8>(merge_type);
    /// Appended one by one: a damaged count does not allocate before the data runs out.
    size_t columns = 0;
    in >> "deduplicate_by_columns: " >> columns >> "\n";
    for (size_t i = 0; i < columns; ++i)
    {
        String column;
        in >> escape >> column >> "\n";
        res.deduplicate_by_columns.push_back(std::move(column));
    }
    size_t count = 0;
    in >> "sources: " >> count >> "\n";
    for (size_t i = 0; i < count; ++i)
    {
        Source source;
        in >> source.name >> "\t" >> source.czxid >> "\n";
        res.sources.push_back(std::move(source));
    }
    if (checkString("patch_parts: ", in))
    {
        size_t patches = 0;
        in >> patches >> "\n";
        for (size_t i = 0; i < patches; ++i)
        {
            String patch;
            in >> patch >> "\n";
            res.patch_parts.push_back(std::move(patch));
        }
    }
    if (res.isMutation())
    {
        in >> "mutation_version: " >> res.mutation_version >> "\n";
        in >> "alter_version: " >> res.alter_version >> "\n";
    }
    return res;
}

ClaimedIntention::~ClaimedIntention()
{
    if (!finished)
        storage.releaseIntention(state);   /// Never throws: what cannot be done now is retried in the background.
    if (registered_live)
        storage.unregisterLiveIntention(state.intention.id);
}

}
