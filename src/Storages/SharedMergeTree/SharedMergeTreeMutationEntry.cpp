#include <Storages/SharedMergeTree/SharedMergeTreeMutationEntry.h>

#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>


namespace DB
{

String SharedMergeTreeMutationEntry::toString() const
{
    WriteBufferFromOwnString out;
    writeText(out);   /// As ReplicatedMergeTreeMutationEntry, it ends with the alter version (no newline).
    out << "\nis killed: " << (is_killed ? 1 : 0) << "\n"
        << "operation id: " << escape << operation_id << "\n"
        << "partition instances: " << partition_instances.size() << "\n";
    for (const auto & [partition_id, czxid] : partition_instances)
        out << partition_id << "\t" << czxid << "\n";
    out << "metadata: " << escape << metadata_str << "\n"
        << "columns: " << escape << columns_str << "\n";
    return out.str();
}

SharedMergeTreeMutationEntry SharedMergeTreeMutationEntry::parse(const String & str, String name)
{
    SharedMergeTreeMutationEntry res;
    res.znode_name = std::move(name);

    ReadBufferFromString in(str);
    res.readText(in);
    UInt32 killed = 0;
    in >> "\nis killed: " >> killed >> "\n";
    res.is_killed = killed != 0;
    in >> "operation id: " >> escape >> res.operation_id >> "\n";
    size_t count = 0;
    in >> "partition instances: " >> count >> "\n";
    for (size_t i = 0; i < count; ++i)
    {
        String partition_id;
        int64_t czxid = 0;
        in >> partition_id >> "\t" >> czxid >> "\n";
        res.partition_instances[partition_id] = czxid;
    }
    in >> "metadata: " >> escape >> res.metadata_str >> "\n";
    in >> "columns: " >> escape >> res.columns_str >> "\n";
    assertEOF(in);
    return res;
}


String SharedMergeTreeAlterHistory::toString() const
{
    WriteBufferFromOwnString out;
    out << "format version: 1\n" << "closed: " << closed << "\n" << "removed: " << removed << "\n";
    return out.str();
}

SharedMergeTreeAlterHistory SharedMergeTreeAlterHistory::parse(const String & value)
{
    SharedMergeTreeAlterHistory res;
    ReadBufferFromString in(value);
    in >> "format version: 1\n" >> "closed: " >> res.closed >> "\n" >> "removed: " >> res.removed >> "\n";
    assertEOF(in);
    return res;
}

}
