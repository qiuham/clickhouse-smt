#include <Storages/MergeTree/FilesystemCachePrewarm.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Interpreters/FileCache/FileCacheKey.h>

#include <algorithm>
#include <filesystem>

namespace DB
{

std::vector<FileCacheRange> getFileCacheRanges(
    const DiskPtr & disk, FileCache & cache, const String & object_path, size_t logical_offset, size_t logical_size)
{
    if (logical_size == 0)
        return {};

    const auto objects = disk->getStorageObjects(object_path);
    if (objects.empty())
        return {};   /// Inline: no remote objects, nothing to download.

    std::vector<FileCacheRange> result;
    result.reserve(objects.size());
    const size_t logical_end = logical_offset + logical_size;
    size_t obj_start = 0;
    for (const auto & object : objects)
    {
        const size_t object_size = object.bytes_size == StoredObject::UnknownSize
            ? (logical_end - obj_start)
            : static_cast<size_t>(object.bytes_size);
        const size_t obj_end = obj_start + object_size;
        const size_t lo = std::max(logical_offset, obj_start);
        const size_t hi = std::min(logical_end, obj_end);
        if (hi > lo)
            result.push_back(FileCacheRange{
                object.remote_path,
                object.local_path,
                cache.getCommonOriginWithSegmentKeyType(std::filesystem::path(object_path)),
                lo - obj_start,
                hi - lo});
        obj_start = obj_end;
        if (obj_start >= logical_end)
            break;
    }
    return result;
}

size_t getDownloadedBytes(FileCache & cache, const std::vector<FileCacheRange> & ranges)
{
    size_t downloaded = 0;
    for (const auto & range : ranges)
        downloaded += cache.getDownloadedSize(
            FileCacheKey::fromPath(range.remote_path), range.offset, range.size, range.origin);
    return downloaded;
}

}
