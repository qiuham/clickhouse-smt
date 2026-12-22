#include <Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobsList.h>

#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>

#include <filesystem>
#include <set>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int NOT_IMPLEMENTED;
}

namespace
{
/// A relative path inside a part: no empty, `.` or `..` component, and no component named like the node itself.
bool isValidRelativePath(const String & path)
{
    if (path.empty() || path.front() == '/' || path.back() == '/')
        return false;
    size_t begin = 0;
    while (begin <= path.size())
    {
        size_t end = path.find('/', begin);
        if (end == String::npos)
            end = path.size();
        const std::string_view component(path.data() + begin, end - begin);
        if (component.empty() || component == "." || component == ".." || component == KeeperBlobsList::NODE_NAME)
            return false;
        begin = end + 1;
    }
    return true;
}
}

String KeeperBlobsList::encode(const Entries & entries)
{
    size_t total_bytes = 0;
    for (const auto & [path, entry] : entries)
    {
        /// What decode() refuses is never written (for example a file named like the node).
        if (!isValidRelativePath(path))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Path '{}' cannot be stored in a {} node", path, NODE_NAME);
        total_bytes += entry.record.size();
    }

    WriteBufferFromOwnString out;
    writeString(NODE_NAME, out);
    out << "\t" << FORMAT_VERSION << "\n" << entries.size() << "\t" << total_bytes << "\n";
    for (const auto & [path, entry] : entries)
    {
        out << (entry.is_directory ? "d" : "f") << "\t" << escape << path << "\t" << entry.record.size() << "\n";
        out.write(entry.record.data(), entry.record.size());
        out << "\n";
    }
    return out.str();
}

KeeperBlobsList::Entries KeeperBlobsList::decode(const String & data)
{
    ReadBufferFromString in(data);
    UInt64 version = 0;
    size_t count = 0;
    size_t total_bytes = 0;
    assertString(String(NODE_NAME), in);
    in >> "\t" >> version >> "\n";
    if (version != FORMAT_VERSION)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown version {} of a {} node", version, NODE_NAME);
    in >> count >> "\t" >> total_bytes >> "\n";
    /// Bounds before any allocation: a broken header must not make us allocate what the node cannot hold.
    if (total_bytes > data.size() || count > data.size())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "A {} node of {} bytes claims {} entries and {} record bytes",
            NODE_NAME, data.size(), count, total_bytes);

    Entries entries;
    size_t bytes = 0;
    for (size_t i = 0; i < count; ++i)
    {
        char kind = 0;
        String path;
        size_t size = 0;
        readChar(kind, in);
        in >> "\t" >> escape >> path >> "\t" >> size >> "\n";
        Entry entry;
        entry.is_directory = kind == 'd';
        if (!entry.is_directory && kind != 'f')
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Unknown entry kind '{}' in a {} node", kind, NODE_NAME);
        if (entry.is_directory && size != 0)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Directory '{}' of a {} node has a record", path, NODE_NAME);
        if (size > data.size() - in.count() || bytes + size > total_bytes)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Record of '{}' in a {} node is longer than the node", path, NODE_NAME);
        entry.record.resize(size);
        in.readStrict(entry.record.data(), size);
        in >> "\n";
        bytes += size;
        if (!isValidRelativePath(path) || !entries.emplace(path, std::move(entry)).second)
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Bad or repeated path '{}' in a {} node", path, NODE_NAME);
    }
    if (bytes != total_bytes || !in.eof())
        throw Exception(ErrorCodes::CORRUPTED_DATA, "A {} node has {} record bytes, its header says {}", NODE_NAME, bytes, total_bytes);

    for (const auto & [path, entry] : entries)
    {
        const String parent = fs::path(path).parent_path();
        if (!parent.empty())
        {
            auto it = entries.find(parent);
            if (it == entries.end() || !it->second.is_directory)
                throw Exception(ErrorCodes::CORRUPTED_DATA, "Path '{}' of a {} node has no parent directory", path, NODE_NAME);
        }
    }
    return entries;
}

std::map<String, StoredObject> KeeperBlobsList::collectObjects(const Entries & entries, const String & compatible_key_prefix)
{
    std::map<String, StoredObject> objects;
    for (const auto & [path, entry] : entries)
    {
        if (entry.is_directory)
            continue;
        DiskObjectStorageMetadata record(compatible_key_prefix, path);
        record.deserializeFromString(entry.record);
        for (const auto & object : record.objects)
            objects.emplace(object.remote_path, object);
    }
    return objects;
}

void KeeperBlobsList::checkObjectsUnique(const Entries & entries, const String & compatible_key_prefix, const String & part_for_errors)
{
    /// One record per object inside a part, as MetadataStorageFromMemory requires of one storage
    /// (findRecordOfBlobUnlocked, chassert(!found)); the refcount counts parts, not records.
    std::set<String> seen;
    for (const auto & [path, entry] : entries)
    {
        if (entry.is_directory)
            continue;
        DiskObjectStorageMetadata record(compatible_key_prefix, path);
        record.deserializeFromString(entry.record);
        for (const auto & object : record.objects)
            if (!seen.insert(object.remote_path).second)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Two files of the blobs.list part {} would refer to the same object {}: not supported", part_for_errors, object.remote_path);
    }
}


KeeperBlobsListView::KeeperBlobsListView(KeeperBlobsList::Entries entries_, const String & compatible_key_prefix_)
    : entries(std::move(entries_))
    , compatible_key_prefix(compatible_key_prefix_)
    , tree(std::make_shared<MetadataStorageFromMemory>("/", /*key_generator=*/ nullptr))
{
    /// Entries are sorted: a directory comes before what is under it.
    auto transaction = tree->createTransaction();
    for (const auto & [path, entry] : entries)
    {
        if (entry.is_directory)
        {
            transaction->createDirectory(path);
            continue;
        }
        DiskObjectStorageMetadata record(compatible_key_prefix, path);
        record.deserializeFromString(entry.record);
        if (record.objects.empty())
            transaction->writeInlineDataToFile(path, record.inline_data);
        else
            transaction->createMetadataFile(path, record.objects);
    }
    transaction->commit(NoCommitOptions{});
}

bool KeeperBlobsListView::existsFile(const String & relative_path) const
{
    return !relative_path.empty() && tree->existsFile(relative_path);
}

bool KeeperBlobsListView::existsDirectory(const String & relative_path) const
{
    return relative_path.empty() || tree->existsDirectory(relative_path);
}

Strings KeeperBlobsListView::listDirectory(const String & relative_path) const
{
    Strings names;
    if (!existsDirectory(relative_path))
        return names;
    for (const auto & child : tree->listDirectory(relative_path))
        names.push_back(fs::path(child).filename());
    return names;
}

DiskObjectStorageMetadataPtr KeeperBlobsListView::readRecord(const String & relative_path, const String & full_path) const
{
    auto it = entries.find(relative_path);
    if (it == entries.end() || it->second.is_directory)
        return nullptr;
    auto record = std::make_unique<DiskObjectStorageMetadata>(compatible_key_prefix, full_path);
    record->deserializeFromString(it->second.record);
    return record;
}

Strings KeeperBlobsListView::files() const
{
    Strings result;
    for (const auto & [path, entry] : entries)
        if (!entry.is_directory)
            result.push_back(path);
    return result;
}

}
