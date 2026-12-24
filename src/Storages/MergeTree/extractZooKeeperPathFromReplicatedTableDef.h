#pragma once

#include <base/types.h>
#include <memory>
#include <optional>


namespace DB
{
class ASTCreateQuery;
class Context;
using ContextPtr = std::shared_ptr<const Context>;

/// Extracts a zookeeper path from a specified CREATE TABLE query.
/// The function checks the table engine and if it is Replicated*MergeTree then it takes the first argument and expands macros in it.
/// Returns std::nullopt if the specified CREATE query doesn't describe a Replicated table or its arguments can't be evaluated.
std::optional<String> extractZooKeeperPathFromReplicatedTableDef(const ASTCreateQuery & create_query, const ContextPtr & local_context);

/// Rewrites the engine arguments of a CREATE TABLE query of a Replicated database, so that all the replicas use the same path in Keeper
/// whatever macros their servers have: the path has all its macros expanded here except {uuid}, which is the same everywhere. The
/// replica name becomes the default one, with its macros. The engine must be a Replicated or Shared one, the UUID must be set.
void setCommonZooKeeperPathInReplicatedTableDef(ASTCreateQuery & create_query, const ContextPtr & local_context);

/// Whether the arguments of a Shared engine are what the function above makes: a path without macros, except {uuid}, and a replica name.
/// In a DDL entry of a Replicated database made by RESTORE it is always a table that mounts a snapshot: any other query with such a path
/// is refused by DatabaseReplicated::checkTableEngine before it is enqueued. It does not depend on the configuration of this server.
bool hasCommonZooKeeperPathInSharedTableDef(const ASTCreateQuery & create_query);

}
