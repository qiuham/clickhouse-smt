#pragma once

#include "config.h"

#include <Interpreters/InDepthNodeVisitor.h>
#include <Parsers/IAST_fwd.h>
#include <base/types.h>
#include <memory>


namespace DB
{
class Context;
using ContextPtr = std::shared_ptr<const Context>;

/// Changes a create query to a form which is appropriate or suitable for saving in a backup.
void adjustCreateQueryForBackup(ASTPtr ast, const ContextPtr & global_context);

#if CLICKHOUSE_CLOUD
/// Whether `path` can be `path_template` with some values of its macros, except {uuid}, which must be there as it is.
bool isExpandedKeeperPathTemplate(const String & path, const String & path_template);

/// Only for a table that mounts a snapshot, and for a table of a Shared database: the definition alone looks the same as one with a path given by
/// the user. In a Shared database {shard} is always the same, so the default path can be there only with its value or as it is.
/// In a Replicated database RESTORE has expanded the macros of its path in Keeper (setCommonZooKeeperPathInReplicatedTableDef). This
/// brings the default path with the macros back, as in the definition of an ordinary SharedMergeTree table, so that the backup can be
/// restored as one anywhere. A path that does not look like the default one is not changed.
void restoreDefaultKeeperPath(const ASTPtr & create_query, const ContextPtr & global_context);
#endif

/// Visits ASTCreateQuery and changes it to a form which is appropriate or suitable for saving in a backup.
class DDLAdjustingForBackupVisitor
{
public:
    struct Data
    {
        ASTPtr create_query;
        ContextPtr global_context;
    };

    using Visitor = InDepthNodeVisitor<DDLAdjustingForBackupVisitor, false>;

    static bool needChildVisit(const ASTPtr & ast, const ASTPtr & child);
    static void visit(ASTPtr ast, const Data & data);
};

}
