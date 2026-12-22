#pragma once


namespace DB
{

class DatabaseFactory;

/// The `Shared` database engine of ClickHouse Cloud (Shared Catalog, docs web/06).
/// This build has no Shared Catalog, so the engine is not registered: registerDatabaseShared() registers nothing,
/// and `CREATE DATABASE ... ENGINE = Shared` fails as for any unknown engine.
void registerDatabaseShared(DatabaseFactory & factory);

}
