#include <Storages/SharedMergeTree/VirtualParts.h>

#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>

#include <algorithm>
#include <string_view>
#include <unordered_set>


namespace DB
{

bool VirtualParts::isNewer(const Coordination::Stat & lhs, const Coordination::Stat & rhs)
{
    if (lhs.czxid != rhs.czxid)
        return lhs.czxid > rhs.czxid;
    /// The same instance: its versions only grow (all five fields of the snapshot tuple).
    return lhs.version >= rhs.version && lhs.cversion >= rhs.cversion && lhs.mzxid >= rhs.mzxid && lhs.pzxid >= rhs.pzxid;
}

bool VirtualParts::isUpToDate(const String & partition_id, const Coordination::Stat & stat) const
{
    std::lock_guard lock(mutex);
    auto it = partitions.find(partition_id);
    if (it == partitions.end())
        return false;
    const auto & known = it->second.stat;
    return known.czxid == stat.czxid && known.version == stat.version && known.cversion == stat.cversion && known.pzxid == stat.pzxid;
}

void VirtualParts::markVerified(const String & partition_id, UInt64 round)
{
    std::lock_guard lock(mutex);
    auto it = partitions.find(partition_id);
    if (it != partitions.end())
        it->second.verified_round = std::max(it->second.verified_round, round);
    incomplete.erase(partition_id);
}

bool VirtualParts::apply(const String & partition_id, Partition partition)
{
    std::lock_guard lock(mutex);
    auto it = partitions.find(partition_id);
    if (it != partitions.end() && !isNewer(partition.stat, it->second.stat))
        return false;
    partitions[partition_id] = std::move(partition);
    incomplete.erase(partition_id);
    return true;
}

void VirtualParts::setAlterPartitionVersion(Int32 version)
{
    std::lock_guard lock(mutex);
    alter_partition_version = version;
}

Strings VirtualParts::applyListing(const Strings & listed_partitions, UInt64 round, int64_t view_zxid)
{
    const std::unordered_set<std::string_view> listed(listed_partitions.begin(), listed_partitions.end());
    std::lock_guard lock(mutex);
    Strings absent;
    for (const auto & [partition_id, _] : partitions)
        if (!listed.contains(partition_id))
            absent.push_back(partition_id);
    std::erase_if(incomplete, [&](const String & partition_id) { return !listed.contains(partition_id) && !partitions.contains(partition_id); });
    for (const auto & partition_id : listed_partitions)
        if (!partitions.contains(partition_id))
            incomplete.insert(partition_id);
    for (const auto & partition_id : absent)
        incomplete.insert(partition_id);
    if (round >= listing_round)
    {
        listing_round = round;
        listing_zxid = std::max(listing_zxid, view_zxid);
        number_of_partitions = std::ranges::count_if(listed_partitions, [](const String & partition_id)
        {
            return !isPatchPartitionId(partition_id);
        });
    }
    return absent;
}

bool VirtualParts::applyLeaderSnapshot(
    const Partitions & new_partitions, const Strings & confirmed_absent, UInt64 round, int64_t view_zxid, Int32 alter_version)
{
    std::lock_guard lock(mutex);
    /// A snapshot older than the complete view applied here is a late reply of an old round or an old leader: drop it.
    if (view_zxid < listing_zxid)
        return false;
    /// The global partition-command version never moves back (only a complete view of a newer round may advance it).
    if (alter_version < alter_partition_version)
        return false;
    /// Within one instance the state may only grow; another instance is accepted only when it is newer.
    for (const auto & [partition_id, partition] : new_partitions)
    {
        auto it = partitions.find(partition_id);
        if (it == partitions.end())
            continue;
        if (it->second.stat.czxid != partition.stat.czxid)
        {
            if (partition.stat.czxid < it->second.stat.czxid)
                return false;
            continue;
        }
        if (!isNewer(partition.stat, it->second.stat))
            return false;
    }
    /// Every partition known here that is not in the snapshot must have the same-round exists(parts/<p>) proof; a partition
    /// added concurrently after the exists check must not be lost (or left with a stale verified_round).
    std::set<String> absent_set(confirmed_absent.begin(), confirmed_absent.end());
    for (const auto & [partition_id, _] : partitions)
    {
        if (new_partitions.contains(partition_id))
            continue;
        if (!absent_set.contains(partition_id))
            return false;
    }
    for (const auto & partition_id : confirmed_absent)
    {
        partitions.erase(partition_id);
        incomplete.erase(partition_id);
    }
    for (const auto & [partition_id, partition] : new_partitions)
    {
        auto it = partitions.find(partition_id);
        if (it != partitions.end())
        {
            const auto & known = it->second.stat;
            const auto & incoming = partition.stat;
            if (known.czxid == incoming.czxid && known.version == incoming.version
                && known.cversion == incoming.cversion && known.pzxid == incoming.pzxid
                && known.mzxid == incoming.mzxid)
            {
                it->second.verified_round = std::max(it->second.verified_round, round);
                incomplete.erase(partition_id);
                continue;
            }
        }
        partitions[partition_id] = partition;
        partitions[partition_id].verified_round = round;
        incomplete.erase(partition_id);
    }
    incomplete.clear();
    if (round >= listing_round)
    {
        listing_round = round;
        listing_zxid = std::max(listing_zxid, view_zxid);
        number_of_partitions = std::ranges::count_if(new_partitions, [](const auto & entry)
        {
            return !isPatchPartitionId(entry.first);
        });
    }
    alter_partition_version = std::max(alter_partition_version, alter_version);
    return true;
}
void VirtualParts::removeConfirmedAbsent(const String & partition_id)
{
    std::lock_guard lock(mutex);
    partitions.erase(partition_id);
    incomplete.erase(partition_id);
}

void VirtualParts::setIncomplete(const String & partition_id, bool value)
{
    std::lock_guard lock(mutex);
    if (value)
        incomplete.insert(partition_id);
    else
        incomplete.erase(partition_id);
}

VirtualParts::Snapshot VirtualParts::get() const
{
    std::lock_guard lock(mutex);
    return {partitions, incomplete, listing_round, listing_zxid, alter_partition_version};
}

VirtualParts::Stats VirtualParts::getStats() const
{
    std::lock_guard lock(mutex);
    Stats res;
    for (const auto & [partition_id, partition] : partitions)
        res.partitions.emplace(partition_id, partition.stat);
    res.incomplete = incomplete;
    res.listing_zxid = listing_zxid;
    return res;
}

VirtualParts::KnownRecord VirtualParts::findRecord(const String & partition_id, const String & name, const String & boundary_partition_id,
    const std::function<bool(const String & record_name)> & is_boundary) const
{
    std::lock_guard lock(mutex);
    KnownRecord result;
    result.incomplete = incomplete.contains(partition_id) || incomplete.contains(boundary_partition_id);
    if (auto boundary = partitions.find(boundary_partition_id); boundary != partitions.end())
        result.covered = std::ranges::any_of(boundary->second.records, [&](const auto & record) { return is_boundary(record.first); });
    auto partition = partitions.find(partition_id);
    if (partition == partitions.end())
        return result;
    result.partition_known = true;
    result.partition_mzxid = partition->second.stat.mzxid;
    if (auto record = partition->second.records.find(name); record != partition->second.records.end())
        result.record_czxid = record->second.stat.czxid;
    return result;
}

bool VirtualParts::isSame(const String & partition_id, const Partition * partition) const
{
    std::lock_guard lock(mutex);
    if (incomplete.contains(partition_id))
        return false;
    auto it = partitions.find(partition_id);
    if (!partition)
        return it == partitions.end();
    if (it == partitions.end())
        return false;
    const auto & a = it->second.stat;
    const auto & b = partition->stat;
    return a.czxid == b.czxid && a.version == b.version && a.cversion == b.cversion && a.pzxid == b.pzxid;
}

std::optional<VirtualParts::Partition> VirtualParts::get(const String & partition_id) const
{
    std::lock_guard lock(mutex);
    auto it = partitions.find(partition_id);
    if (it == partitions.end())
        return {};
    return it->second;
}

std::optional<Coordination::Stat> VirtualParts::getPartitionStat(const String & partition_id) const
{
    std::lock_guard lock(mutex);
    auto it = partitions.find(partition_id);
    if (it == partitions.end())
        return {};
    return it->second.stat;
}

std::optional<size_t> VirtualParts::getNumberOfPartitionsInKeeper() const
{
    std::lock_guard lock(mutex);
    if (listing_round == 0)
        return {};
    return number_of_partitions;
}

}
