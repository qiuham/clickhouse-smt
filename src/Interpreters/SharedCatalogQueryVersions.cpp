#include <Interpreters/SharedCatalogQueryVersions.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/TableNode.h>
#include <Interpreters/SharedCatalogPublished.h>
#include <Common/Stopwatch.h>
#include <base/sleep.h>

#include <algorithm>
#include <set>


namespace DB
{

namespace
{

constexpr UInt64 POLL_MS = 50;

void collectTables(const QueryTreeNodePtr & node, const SharedCatalogSnapshot & snapshot, std::set<UUID> & uuids)
{
    if (const auto * table = node->as<TableNode>())
    {
        const auto * object = snapshot.tryGet(table->getStorageID().uuid);
        if (object && !object->object->record.isDatabase())
            uuids.insert(object->object->identity.uuid);
    }
    for (const auto & child : node->getChildren())
        if (child)
            collectTables(child, snapshot, uuids);
}

}

std::vector<UUID> collectCatalogTablesOfQuery(const QueryTreeNodePtr & query_tree, const SharedCatalogSnapshot & snapshot)
{
    std::set<UUID> uuids;
    collectTables(query_tree, snapshot, uuids);
    return {uuids.begin(), uuids.end()};
}

Strings CatalogReplicaVersions::findBehind(Int32 required_version, const Strings & replicas) const
{
    std::lock_guard lock(mutex);
    Strings behind;
    for (const auto & replica : replicas)
        if (const auto it = versions.find(replica); it == versions.end() || it->second < required_version)
            behind.push_back(replica);
    return behind;
}

Strings CatalogReplicaVersions::wait(Int32 required_version, const Strings & replicas, UInt64 timeout_ms, const Read & read)
{
    const Stopwatch watch;
    while (true)
    {
        auto behind = findBehind(required_version, replicas);
        if (behind.empty())
            return {};
        /// At least one look at Keeper, also without a timeout.
        const auto current = read(behind);
        {
            std::lock_guard lock(mutex);
            for (const auto & [replica, version] : current)
            {
                auto & known = versions[replica];
                known = std::max(known, version);
            }
        }
        behind = findBehind(required_version, replicas);
        if (behind.empty() || watch.elapsedMilliseconds() >= timeout_ms)
            return behind;
        sleepForMilliseconds(POLL_MS);
    }
}

}
