#pragma once

#include <base/types.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Disks/IDisk.h>

#include <vector>

namespace DB
{

/// A physical range of a remote object in the filesystem cache.
struct FileCacheRange
{
    String remote_path;
    String local_path;
    FileCache::OriginInfo origin;
    size_t offset = 0;
    size_t size = 0;
};

/// Returns the physical cache ranges needed for the logical interval [logical_offset, logical_offset + logical_size)
/// of the object file `object_path` on `disk`. For a Wide/Compact file the whole file is one object [0, size); for a
/// file split into several objects the logical interval is intersected with each object's [obj_start, obj_start + obj_size).
/// Returns an empty vector when the file is inline (no remote objects) or the interval is empty.
std::vector<FileCacheRange> getFileCacheRanges(
    const DiskPtr & disk, FileCache & cache, const String & object_path, size_t logical_offset, size_t logical_size);

/// Sum of the downloaded bytes of the given physical cache ranges (read-only existence check).
size_t getDownloadedBytes(FileCache & cache, const std::vector<FileCacheRange> & ranges);

}
