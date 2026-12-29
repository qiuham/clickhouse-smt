#include "config.h"

#if CLICKHOUSE_CLOUD

#include <Access/EnabledMaskingPolicies.h>
#include <Access/AccessControl.h>


namespace DB
{

bool EnabledMaskingPolicies::hasPolicies(const String &, const String &) const
{
    return false;
}

std::vector<boost::intrusive_ptr<ASTAlterCommand>> EnabledMaskingPolicies::getAlterCommands(const String &, const String &) const
{
    return {};
}

std::shared_ptr<const EnabledMaskingPolicies> AccessControl::getEnabledMaskingPolicies(
    const UUID & /* user_id */,
    const boost::container::flat_set<UUID> & /* enabled_roles */) const
{
    /// Masking policies are not applied in this build.
    return nullptr;
}

}

#endif
