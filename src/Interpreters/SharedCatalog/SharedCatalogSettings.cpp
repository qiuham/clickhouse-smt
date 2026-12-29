#include <Interpreters/SharedCatalog/SharedCatalogSettings.h>

#include <Backups/SnapshotCommon.h>
#include <Interpreters/SharedCatalog/SharedCatalogReplica.h>
#include <Common/Exception.h>
#include <Common/Macros.h>
#include <Common/logger_useful.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <algorithm>
#include <array>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
}

namespace
{

/// To notice a mistake, e.g. a value in other units.
constexpr UInt64 MAX_THREADS = 1000;

constexpr auto REPLACE_ARGS_MACROS_SWITCH = "_functional_tests_helper_shared_catalog_replace_args_macros";

constexpr std::array<std::string_view, 16> KNOWN_KEYS{
    "zookeeper_path", "cluster_name", "replica_name", "replica_group", "cluster_username", "cluster_password", "cluster_secret",
    "state_application_threads", "drop_local_threads", "drop_zookeeper_threads", "max_history_entries", "max_history_bytes",
    "intention_timeout_seconds", "max_read_batch_entries", "max_read_batch_bytes", "allow_static_cluster_with_same_name"};

String getKey(std::string_view name)
{
    return String(SharedCatalogSettings::CONFIG_SECTION) + "." + String(name);
}

UInt64 loadNumber(const Poco::Util::AbstractConfiguration & config, std::string_view name, UInt64 default_value, UInt64 min_value, UInt64 max_value)
{
    const UInt64 value = config.getUInt64(getKey(name), default_value);
    if (value < min_value || value > max_value)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "`{}` must be from {} to {}, but it is {}", getKey(name), min_value, max_value, value);
    return value;
}

}

bool SharedCatalogSettings::isEnabled(const Poco::Util::AbstractConfiguration & config)
{
    return config.has(CONFIG_SECTION);
}

String SharedCatalogSettings::loadZooKeeperPath(const Poco::Util::AbstractConfiguration & config)
{
    String path = config.getString(getKey("zookeeper_path"), "/clickhouse/shared_catalog");
    while (path.size() > 1 && path.ends_with('/'))
        path.pop_back();
    if (!isSafeSnapshotMountKeeperPath(path))
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
            "`{}` must be an absolute path in the default Keeper, without the name of an auxiliary one, but it is '{}'",
            getKey("zookeeper_path"), path);
    return path;
}

CatalogReadLimits SharedCatalogSettings::loadReadLimits(const Poco::Util::AbstractConfiguration & config)
{
    CatalogReadLimits limits;
    limits.max_entries = loadNumber(config, "max_read_batch_entries", limits.max_entries, 1, 100'000);
    limits.max_bytes = loadNumber(config, "max_read_batch_bytes", limits.max_bytes, 1, 64ULL << 20);
    return limits;
}

UInt64 SharedCatalogSettings::loadIntentionTimeout(const Poco::Util::AbstractConfiguration & config)
{
    return loadNumber(config, "intention_timeout_seconds", 3600, 1, 30 * 24 * 3600);
}

SharedCatalogSettings SharedCatalogSettings::load(const Poco::Util::AbstractConfiguration & config, const Macros & macros)
{
    /// Not an error: a configuration may be shared with another version of the server.
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(CONFIG_SECTION, keys);
    for (const auto & key : keys)
        if (std::ranges::find(KNOWN_KEYS, std::string_view(key)) == KNOWN_KEYS.end())
            LOG_WARNING(getLogger("SharedCatalog"), "Unknown setting `{}` is ignored", getKey(key));

    SharedCatalogSettings settings;
    settings.zookeeper_path = loadZooKeeperPath(config);
    settings.cluster_name = config.getString(getKey("cluster_name"), "default");
    if (settings.cluster_name.empty())
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "`{}` must not be empty", getKey("cluster_name"));
    settings.replica_name = macros.expand(config.getString(getKey("replica_name"), "{replica}"));
    checkCatalogReplicaName(settings.replica_name);
    settings.replica_group = config.getString(getKey("replica_group"), "");
    settings.cluster_username = config.getString(getKey("cluster_username"), "");
    settings.cluster_password = config.getString(getKey("cluster_password"), "");
    settings.cluster_secret = config.getString(getKey("cluster_secret"), "");
    settings.state_application_threads = loadNumber(config, "state_application_threads", settings.state_application_threads, 1, MAX_THREADS);
    settings.drop_local_threads = loadNumber(config, "drop_local_threads", settings.drop_local_threads, 1, MAX_THREADS);
    settings.drop_zookeeper_threads = loadNumber(config, "drop_zookeeper_threads", settings.drop_zookeeper_threads, 1, MAX_THREADS);
    settings.history_limits.max_entries
        = loadNumber(config, "max_history_entries", settings.history_limits.max_entries, CatalogHistoryLimits::MIN_ENTRIES, 1'000'000);
    settings.history_limits.max_bytes = loadNumber(config, "max_history_bytes", settings.history_limits.max_bytes, 1, 1ULL << 30);
    settings.intention_timeout_seconds = loadIntentionTimeout(config);
    settings.read_limits = loadReadLimits(config);
    settings.allow_static_cluster_with_same_name = config.getBool(getKey("allow_static_cluster_with_same_name"), false);
    settings.replace_replica_name_arguments = config.has(REPLACE_ARGS_MACROS_SWITCH);
    return settings;
}

std::map<String, String> SharedCatalogSettings::getPrintable() const
{
    auto hide = [](const String & secret) { return secret.empty() ? String() : String("[HIDDEN]"); };
    return {
        {"zookeeper_path", zookeeper_path},
        {"cluster_name", cluster_name},
        {"replica_name", replica_name},
        {"replica_group", replica_group},
        {"cluster_username", cluster_username},
        {"cluster_password", hide(cluster_password)},
        {"cluster_secret", hide(cluster_secret)},
        {"state_application_threads", std::to_string(state_application_threads)},
        {"drop_local_threads", std::to_string(drop_local_threads)},
        {"drop_zookeeper_threads", std::to_string(drop_zookeeper_threads)},
        {"max_history_entries", std::to_string(history_limits.max_entries)},
        {"max_history_bytes", std::to_string(history_limits.max_bytes)},
        {"intention_timeout_seconds", std::to_string(intention_timeout_seconds)},
        {"max_read_batch_entries", std::to_string(read_limits.max_entries)},
        {"max_read_batch_bytes", std::to_string(read_limits.max_bytes)},
        {"allow_static_cluster_with_same_name", std::to_string(allow_static_cluster_with_same_name)}};
}

String SharedCatalogSettings::getReplicaNameArgument(const String & explicit_replica_name) const
{
    return replace_replica_name_arguments ? explicit_replica_name + "auto_{replica}" : explicit_replica_name;
}

}
