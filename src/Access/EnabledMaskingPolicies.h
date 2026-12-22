#pragma once

/// The callers of ContextAccessWrapper::getEnabledMaskingPolicies() (MergeTreeDataSelectExecutor.cpp, ReadFromMergeTree.cpp,
/// MergeTreeReadPoolBase.cpp) get ContextAccess through this header (MergeTreeData.h includes it).
#include <Access/ContextAccess.h>
#include <Core/Types.h>
#include <Parsers/ASTAlterQuery.h>

#include <memory>


namespace DB
{

/// The masking policies that apply to a user with the enabled roles.
/// The interface is the one used by the `CLICKHOUSE_CLOUD` blocks (MergeTreeData.cpp, ContextAccess.cpp).
/// Masking policies are not applied in this build: AccessControl::getEnabledMaskingPolicies() returns nullptr,
/// as the build without `CLICKHOUSE_CLOUD` does (MergeTreeData::hasEnabledMaskingPolicies returns false there).
class EnabledMaskingPolicies
{
public:
    bool hasPolicies(const String & database, const String & table_name) const;

    /// ALTER commands that apply the policies to the columns of the table
    /// (MergeTreeData::getMaskingPolicyCommands passes each of them to MutationCommand::parse).
    std::vector<boost::intrusive_ptr<ASTAlterCommand>> getAlterCommands(const String & database, const String & table_name) const;
};

using EnabledMaskingPoliciesPtr = std::shared_ptr<const EnabledMaskingPolicies>;

}
