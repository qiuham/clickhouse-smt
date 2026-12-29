#pragma once

#include <Interpreters/SharedCatalog/SharedCatalogHistory.h>
#include <Interpreters/SharedCatalog/SharedCatalogKeeper.h>
#include <Interpreters/SharedCatalog/SharedCatalogRecord.h>

#include <map>
#include <memory>
#include <unordered_map>


namespace DB
{

/// The visible state of the whole catalog at one global version, without the INTENTIONs (G23 design 4.2). Nothing of this server is in it.
struct CatalogTargetState
{
    struct Malformed
    {
        RecordIdentity identity;
        String reason;
    };

    CatalogVersions versions;
    std::unordered_map<UUID, CatalogObjectPtr> objects;
    /// The records that cannot be read. They do not make the other objects unavailable.
    std::unordered_map<UUID, Malformed> malformed;

    /// nullptr if there is no such object, or its record is malformed.
    CatalogObjectPtr tryGet(const UUID & uuid) const;
    /// The database of a table; nullptr also for a database.
    CatalogObjectPtr tryGetParent(const CatalogRecord & record) const;
};
using CatalogTargetStatePtr = std::shared_ptr<const CatalogTargetState>;

enum class CatalogFoldMode : UInt8
{
    /// The state is exactly the one before the entry. Whatever does not fit means that it is not.
    Incremental,
    /// The records were read at different moments since the first of the entries, so some of them may be newer than the entry. The last
    /// entry about an object gives its state (the proof is in the design, 4.2).
    Full,
};

/// Applies one entry. `entry_czxid` is of its node, `entry_version` is the global version after it (0: not known). Throws UNKNOWN_FORMAT if it
/// does not fit (Incremental).
void foldCatalogHistoryEntry(
    CatalogTargetState & state, const CatalogHistoryEntry & entry, int64_t entry_czxid, CatalogFoldMode mode, Int32 entry_version = 0);

/// Whether the entries after `from` that Keeper had at `to` lead exactly from the state `from` to the state `to`.
enum class CatalogTransition : UInt8
{
    Valid,
    /// `to` is older: another Keeper node that lags behind, or the data of Keeper was restored from an old copy.
    Backwards,
    /// The versions and the numbers of the entries do not grow together. Must not happen.
    Mismatch,
    /// Some of the entries are removed already.
    Trimmed,
};
CatalogTransition checkCatalogTransition(const CatalogVersions & from, const CatalogVersions & to);

/// The objects that contradict the rest of the catalog, with the reasons: they cannot be used (design 4.2). Does not compare with `names`.
std::map<UUID, String> findCatalogStateProblems(const CatalogTargetState & state);

}
