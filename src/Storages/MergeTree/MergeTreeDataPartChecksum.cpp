#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <base/hex.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <filesystem>
#include <optional>

#include <fmt/ranges.h>
#include <fmt/std.h>


namespace DB
{


namespace ErrorCodes
{
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int BAD_SIZE_OF_FILE_IN_DATA_PART;
    extern const int FORMAT_VERSION_TOO_OLD;
    extern const int FILE_DOESNT_EXIST;
    extern const int INCORRECT_DATA;
    extern const int UNEXPECTED_FILE_IN_DATA_PART;
    extern const int UNKNOWN_FORMAT;
    extern const int NO_FILE_IN_DATA_PART;
}


void MergeTreeDataPartChecksum::checkEqual(const MergeTreeDataPartChecksum & rhs, bool have_uncompressed, const String & name, const String & part_name) const
{
    if (is_compressed && have_uncompressed)
    {
        if (!rhs.is_compressed)
            throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "No uncompressed checksum for file {}, data part {}", name, part_name);

        if (rhs.uncompressed_size != uncompressed_size)
        {
            throw Exception(ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART, "Unexpected uncompressed size of file {} in data part {} ({} vs {})",
                name, part_name, uncompressed_size, rhs.uncompressed_size);
        }
        if (rhs.uncompressed_hash != uncompressed_hash)
        {
            throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "Checksum mismatch for uncompressed file {} in data part {} ({} vs {})",
                name, part_name, getHexUIntLowercase(uncompressed_hash), getHexUIntLowercase(rhs.uncompressed_hash));
        }
        return;
    }
    if (rhs.file_size != file_size)
    {
        throw Exception(ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART, "Unexpected size of file {} in data part {} ({} vs {})",
            name, part_name, file_size, rhs.file_size);
    }
    if (rhs.file_hash != file_hash)
    {
        throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "Checksum mismatch for file {} in data part {} ({} vs {})",
            name, part_name, getHexUIntLowercase(file_hash), getHexUIntLowercase(rhs.file_hash));
    }
}

void MergeTreeDataPartChecksum::checkSize(const IDataPartStorage & storage, const String & name) const
{
    // This is a projection, no need to check its size.
    if (storage.existsDirectory(name))
        return;

    if (!storage.existsFile(name))
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "{} doesn't exist", std::filesystem::path(storage.getRelativePath()) / name);

    UInt64 size = storage.getFileSize(name);
    if (size != file_size)
        throw Exception(ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
            "{} has unexpected size: {} instead of {}",
            std::filesystem::path(storage.getRelativePath()) / name, size, file_size);
}


void MergeTreeDataPartChecksums::checkEqual(const MergeTreeDataPartChecksums & rhs, bool have_uncompressed, const String & part_name) const
{
    for (const auto & [name, _] : rhs.files)
        if (!files.contains(name))
            throw Exception(ErrorCodes::UNEXPECTED_FILE_IN_DATA_PART, "Unexpected file {} in data part", name);

    for (const auto & [name, checksum] : files)
    {
        auto it = rhs.files.find(name);
        if (it == rhs.files.end())
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No file {} in data part", name);

        checksum.checkEqual(it->second, have_uncompressed, name, part_name);
    }
}

UInt64 MergeTreeDataPartChecksums::getTotalSizeOnDisk() const
{
    UInt64 res = 0;
    for (const auto & [_, checksum] : files)
        res += checksum.file_size;
    return res;
}

UInt64 MergeTreeDataPartChecksums::getTotalSizeUncompressedOnDisk() const
{
    UInt64 res = 0;
    for (const auto & [_, checksum] : files)
        res += checksum.uncompressed_size;
    return res;
}

namespace
{

/// File names in checksums.txt are used verbatim to build paths inside the part directory
/// (e.g. when checking sizes or removing the part), so they must not escape it.
void assertFileNameIsRelativeAndContained(const String & name)
{
    if (name.empty())
        throw Exception(ErrorCodes::UNEXPECTED_FILE_IN_DATA_PART, "Empty file name in checksums of data part");

    if (name.starts_with('/'))
        throw Exception(ErrorCodes::UNEXPECTED_FILE_IN_DATA_PART, "Absolute file name '{}' in checksums of data part", name);

    /// A NUL byte would be kept inside a single path component here, but the local disk layer
    /// passes the joined path to C APIs which truncate at the first NUL, so "..\0/x" would act as "..".
    if (name.contains('\0'))
        throw Exception(ErrorCodes::UNEXPECTED_FILE_IN_DATA_PART, "File name '{}' in checksums of data part contains a NUL byte", name);

    for (const auto & component : std::filesystem::path(name))
    {
        if (component == "." || component == "..")
            throw Exception(ErrorCodes::UNEXPECTED_FILE_IN_DATA_PART,
                "File name '{}' in checksums of data part contains '{}' path component", name, component.string());
    }
}

}

bool MergeTreeDataPartChecksums::read(ReadBuffer & in, size_t format_version, bool strict)
{
    switch (format_version)
    {
        case 1:
            return false;
        case 2:
            return readV2(in, strict);
        case 3:
            return readV3(in, strict);
        case 4:
            return readV4(in, strict);
        default:
            throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Bad checksums format version: {}", DB::toString(format_version));
    }
}

bool MergeTreeDataPartChecksums::read(ReadBuffer & in)
{
    files.clear();

    assertString("checksums format version: ", in);
    size_t format_version = 0;
    readText(format_version, in);
    assertChar('\n', in);

    read(in, format_version);
    return true;
}

namespace
{

/// The usual functions accept a number that overflows, an absent number and a VarUInt without its last byte: they return something
/// wrong for them. The functions below are the same without `strict`, and throw for all of that with it.

template <typename T>
void readChecksumsNumber(T & x, ReadBuffer & in, bool strict)
{
    if (!strict)
    {
        readText(x, in);
        return;
    }
    if (in.eof() || !isNumericASCII(*in.position()))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Expected a number in the checksums");
    readIntText<ReadIntTextCheckOverflow::CHECK_OVERFLOW>(x, in);
}

void readChecksumsFlag(bool & x, ReadBuffer & in, bool strict)
{
    if (strict && !in.eof() && *in.position() != '0' && *in.position() != '1')
        throw Exception(ErrorCodes::INCORRECT_DATA, "Expected 0 or 1 in the checksums");
    readText(x, in);
}

template <typename T>
void readChecksumsVarUInt(T & x, ReadBuffer & in, bool strict)
{
    if (!strict)
    {
        readVarUInt(x, in);
        return;
    }
    UInt64 res = 0;
    for (size_t shift = 0; shift < 64; shift += 7)
    {
        UInt8 byte = 0;
        readBinary(byte, in);
        /// Only one bit is left for the tenth byte, and it must be the last one.
        if (shift == 63 && byte > 1)
            break;
        res |= static_cast<UInt64>(byte & 0x7F) << shift;
        if (!(byte & 0x80))
        {
            x = res;
            return;
        }
    }
    throw Exception(ErrorCodes::INCORRECT_DATA, "A number in the checksums is not terminated or is too big");
}

void readChecksumsString(String & x, ReadBuffer & in, bool strict)
{
    if (!strict)
    {
        readStringBinary(x, in);
        return;
    }
    size_t size = 0;
    readChecksumsVarUInt(size, in, strict);
    if (size > DEFAULT_MAX_STRING_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too long file name in the checksums: {} bytes", size);
    x.resize(size);
    in.readStrict(x.data(), size);
}

void readChecksumsBinaryFlag(bool & x, ReadBuffer & in, bool strict)
{
    if (!strict)
    {
        readBinaryLittleEndian(x, in);
        return;
    }
    UInt8 byte = 0;
    readBinary(byte, in);
    if (byte > 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Expected 0 or 1 in the checksums");
    x = byte;
}

}

bool MergeTreeDataPartChecksums::readV2(ReadBuffer & in, bool strict)
{
    size_t count = 0;

    readChecksumsNumber(count, in, strict);
    assertString(" files:\n", in);

    for (size_t i = 0; i < count; ++i)
    {
        String name;
        Checksum sum;

        readString(name, in);
        assertFileNameIsRelativeAndContained(name);
        assertString("\n\tsize: ", in);
        readChecksumsNumber(sum.file_size, in, strict);
        assertString("\n\thash: ", in);
        readChecksumsNumber(sum.file_hash.low64, in, strict);
        assertString(" ", in);
        readChecksumsNumber(sum.file_hash.high64, in, strict);
        assertString("\n\tcompressed: ", in);
        readChecksumsFlag(sum.is_compressed, in, strict);
        if (sum.is_compressed)
        {
            assertString("\n\tuncompressed size: ", in);
            readChecksumsNumber(sum.uncompressed_size, in, strict);
            assertString("\n\tuncompressed hash: ", in);
            readChecksumsNumber(sum.uncompressed_hash.low64, in, strict);
            assertString(" ", in);
            readChecksumsNumber(sum.uncompressed_hash.high64, in, strict);
        }
        assertChar('\n', in);

        const auto [it, inserted] = files.insert(std::make_pair(name, sum));
        if (strict && !inserted)
            throw Exception(ErrorCodes::INCORRECT_DATA, "File {} is listed twice in the checksums", it->first);
    }

    return true;
}

bool MergeTreeDataPartChecksums::readV3(ReadBuffer & in, bool strict)
{
    size_t count = 0;

    readChecksumsVarUInt(count, in, strict);

    for (size_t i = 0; i < count; ++i)
    {
        String name;
        Checksum sum;

        readChecksumsString(name, in, strict);
        assertFileNameIsRelativeAndContained(name);
        readChecksumsVarUInt(sum.file_size, in, strict);
        readBinaryLittleEndian(sum.file_hash, in);
        readChecksumsBinaryFlag(sum.is_compressed, in, strict);

        if (sum.is_compressed)
        {
            readChecksumsVarUInt(sum.uncompressed_size, in, strict);
            readBinaryLittleEndian(sum.uncompressed_hash, in);
        }

        const auto [it, inserted] = files.emplace(std::move(name), sum);
        if (strict && !inserted)
            throw Exception(ErrorCodes::INCORRECT_DATA, "File {} is listed twice in the checksums", it->first);
    }

    return true;
}

bool MergeTreeDataPartChecksums::readV4(ReadBuffer & from, bool strict)
{
    CompressedReadBuffer in{from};
    const bool res = readV3(in, strict);
    if (strict)
        assertEOF(in);
    return res;
}

void MergeTreeDataPartChecksums::write(WriteBuffer & to) const
{
    writeString("checksums format version: 4\n", to);

    CompressedWriteBuffer out{to, CompressionCodecFactory::instance().getDefaultCodec(), 1 << 16};

    writeVarUInt(files.size(), out);

    for (const auto & [name, sum] : files)
    {
        writeStringBinary(name, out);
        writeVarUInt(sum.file_size, out);
        writeBinaryLittleEndian(sum.file_hash, out);
        writeBinaryLittleEndian(sum.is_compressed, out);

        if (sum.is_compressed)
        {
            writeVarUInt(sum.uncompressed_size, out);
            writeBinaryLittleEndian(sum.uncompressed_hash, out);
        }
    }

    out.finalize();
}

void MergeTreeDataPartChecksums::addFile(const String & file_name, UInt64 file_size, MergeTreeDataPartChecksum::uint128 file_hash)
{
    files[file_name] = Checksum(file_size, file_hash);
}

void MergeTreeDataPartChecksums::addFile(const String & file_name, const Checksum & checksum)
{
    files[file_name] = checksum;
}

void MergeTreeDataPartChecksums::add(MergeTreeDataPartChecksums && rhs_checksums)
{
    for (auto && checksum : rhs_checksums.files)
    {
        files[checksum.first] = std::move(checksum.second);
    }

    rhs_checksums.files.clear();
}

/// Checksum computed from the set of control sums of .bin files.
void MergeTreeDataPartChecksums::computeTotalChecksumDataOnly(SipHash & hash) const
{
    /// We use fact that iteration is in deterministic (lexicographical) order.
    for (const auto & [name, sum] : files)
    {
        if (!endsWith(name, ".bin"))
            continue;

        UInt64 len = name.size();
        hash.update(len);
        hash.update(name.data(), len);
        hash.update(sum.uncompressed_size);
        hash.update(sum.uncompressed_hash);
    }
}

String MergeTreeDataPartChecksums::getSerializedString() const
{
    WriteBufferFromOwnString out;
    write(out);
    return out.str();
}

MergeTreeDataPartChecksums MergeTreeDataPartChecksums::deserializeFrom(const String & s)
{
    ReadBufferFromString in(s);
    MergeTreeDataPartChecksums res;
    if (!res.read(in))
        throw Exception(ErrorCodes::FORMAT_VERSION_TOO_OLD, "Checksums format is too old");
    assertEOF(in);
    return res;
}

bool MergeTreeDataPartChecksums::isBadChecksumsErrorCode(int code)
{
    return code == ErrorCodes::CHECKSUM_DOESNT_MATCH
           || code == ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART
           || code == ErrorCodes::NO_FILE_IN_DATA_PART
           || code == ErrorCodes::UNEXPECTED_FILE_IN_DATA_PART;
}

/// Puts into hash "stream" length of the string and its bytes
static void updateHash(SipHash & hash, const std::string & data)
{
    UInt64 len = data.size();
    hash.update(len);
    hash.update(data.data(), len);
}

/// Hash is the same as MinimalisticDataPartChecksums::hash_of_all_files
String MergeTreeDataPartChecksums::getTotalChecksumHex() const
{
    return getHexUIntUppercase(getTotalChecksumUInt128());
}

MergeTreeDataPartChecksums::Checksum::uint128 MergeTreeDataPartChecksums::getTotalChecksumUInt128() const
{
    SipHash hash_of_all_files;

    for (const auto & elem : files)
    {
        const String & name = elem.first;
        const auto & checksum = elem.second;

        updateHash(hash_of_all_files, name);
        hash_of_all_files.update(checksum.file_hash);
    }

    return getSipHash128AsPair(hash_of_all_files);
}

void MinimalisticDataPartChecksums::serialize(WriteBuffer & to) const
{
    writeString("checksums format version: 5\n", to);
    serializeWithoutHeader(to);
}

void MinimalisticDataPartChecksums::serializeWithoutHeader(WriteBuffer & to) const
{
    writeVarUInt(num_compressed_files, to);
    writeVarUInt(num_uncompressed_files, to);

    writeBinaryLittleEndian(hash_of_all_files, to);
    writeBinaryLittleEndian(hash_of_uncompressed_files, to);
    writeBinaryLittleEndian(uncompressed_hash_of_compressed_files, to);
}

String MinimalisticDataPartChecksums::getSerializedString() const
{
    WriteBufferFromOwnString wb;
    serialize(wb);
    return wb.str();
}

bool MinimalisticDataPartChecksums::deserialize(ReadBuffer & in)
{
    assertString("checksums format version: ", in);
    size_t format_version = 0;
    readText(format_version, in);
    assertChar('\n', in);

    if (format_version < MINIMAL_VERSION_WITH_MINIMALISTIC_CHECKSUMS)
    {
        MergeTreeDataPartChecksums new_full_checksums;
        if (!new_full_checksums.read(in, format_version))
            return false;

        computeTotalChecksums(new_full_checksums);
        full_checksums = std::move(new_full_checksums);
        return true;
    }

    if (format_version > MINIMAL_VERSION_WITH_MINIMALISTIC_CHECKSUMS)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT, "Unknown checksums format version: {}", DB::toString(format_version));

    deserializeWithoutHeader(in);

    return true;
}

void MinimalisticDataPartChecksums::deserializeWithoutHeader(ReadBuffer & in)
{
    readVarUInt(num_compressed_files, in);
    readVarUInt(num_uncompressed_files, in);

    readBinaryLittleEndian(hash_of_all_files, in);
    readBinaryLittleEndian(hash_of_uncompressed_files, in);
    readBinaryLittleEndian(uncompressed_hash_of_compressed_files, in);
}

void MinimalisticDataPartChecksums::computeTotalChecksums(const MergeTreeDataPartChecksums & full_checksums_)
{
    num_compressed_files = 0;
    num_uncompressed_files = 0;

    SipHash hash_of_all_files_state;
    SipHash hash_of_uncompressed_files_state;
    SipHash uncompressed_hash_of_compressed_files_state;

    for (const auto & [name, checksum] : full_checksums_.files)
    {
        updateHash(hash_of_all_files_state, name);
        hash_of_all_files_state.update(checksum.file_hash);

        if (!checksum.is_compressed)
        {
            ++num_uncompressed_files;
            updateHash(hash_of_uncompressed_files_state, name);
            hash_of_uncompressed_files_state.update(checksum.file_hash);
        }
        else
        {
            ++num_compressed_files;
            updateHash(uncompressed_hash_of_compressed_files_state, name);
            uncompressed_hash_of_compressed_files_state.update(checksum.uncompressed_hash);
        }
    }

    hash_of_all_files = getSipHash128AsPair(hash_of_all_files_state);
    hash_of_uncompressed_files = getSipHash128AsPair(hash_of_uncompressed_files_state);
    uncompressed_hash_of_compressed_files = getSipHash128AsPair(uncompressed_hash_of_compressed_files_state);
}

String MinimalisticDataPartChecksums::getSerializedString(const MergeTreeDataPartChecksums & full_checksums, bool minimalistic)
{
    if (!minimalistic)
        return full_checksums.getSerializedString();

    MinimalisticDataPartChecksums checksums;
    checksums.computeTotalChecksums(full_checksums);
    return checksums.getSerializedString();
}

void MinimalisticDataPartChecksums::checkEqual(const MinimalisticDataPartChecksums & rhs, bool check_uncompressed_hash_in_compressed_files, const String & part_name) const
{
    if (full_checksums && rhs.full_checksums)
        full_checksums->checkEqual(*rhs.full_checksums, check_uncompressed_hash_in_compressed_files, part_name);

    // If full checksums were checked, check total checksums just in case
    checkEqualImpl(rhs, check_uncompressed_hash_in_compressed_files);
}

void MinimalisticDataPartChecksums::checkEqual(const MergeTreeDataPartChecksums & rhs, bool check_uncompressed_hash_in_compressed_files, const String & part_name) const
{
    if (full_checksums)
        full_checksums->checkEqual(rhs, check_uncompressed_hash_in_compressed_files, part_name);

    // If full checksums were checked, check total checksums just in case
    MinimalisticDataPartChecksums rhs_minimalistic;
    rhs_minimalistic.computeTotalChecksums(rhs);
    checkEqualImpl(rhs_minimalistic, check_uncompressed_hash_in_compressed_files);
}

void MinimalisticDataPartChecksums::checkEqualImpl(const MinimalisticDataPartChecksums & rhs, bool check_uncompressed_hash_in_compressed_files) const
{
    if (num_compressed_files != rhs.num_compressed_files || num_uncompressed_files != rhs.num_uncompressed_files)
    {
        throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH,
                        "Different number of files: {} compressed (expected {}) and {} uncompressed ones (expected {})",
                        rhs.num_compressed_files, num_compressed_files, rhs.num_uncompressed_files, num_uncompressed_files);
    }

    Strings errors;

    if (hash_of_uncompressed_files != rhs.hash_of_uncompressed_files)
    {
        errors.emplace_back(fmt::format("hash of uncompressed files doesn't match ({} vs {})",
            getHexUIntLowercase(hash_of_uncompressed_files),
            getHexUIntLowercase(rhs.hash_of_uncompressed_files)));
    }

    if (check_uncompressed_hash_in_compressed_files)
    {
        if (uncompressed_hash_of_compressed_files != rhs.uncompressed_hash_of_compressed_files)
        {
            errors.emplace_back(fmt::format("uncompressed hash of compressed files doesn't match ({} vs {})",
                getHexUIntLowercase(uncompressed_hash_of_compressed_files),
                getHexUIntLowercase(rhs.uncompressed_hash_of_compressed_files)));
        }
    }
    else
    {
        if (hash_of_all_files != rhs.hash_of_all_files)
        {
            errors.emplace_back(fmt::format("total hash of all files doesn't match ({} vs {})",
                getHexUIntLowercase(hash_of_all_files),
                getHexUIntLowercase(rhs.hash_of_all_files)));
        }
    }

    if (!errors.empty())
    {
        throw Exception(ErrorCodes::CHECKSUM_DOESNT_MATCH, "Checksums of parts don't match: {}", fmt::join(errors, ", "));
    }
}

MinimalisticDataPartChecksums MinimalisticDataPartChecksums::deserializeFrom(const String & s)
{
    MinimalisticDataPartChecksums res;
    ReadBufferFromString rb(s);
    res.deserialize(rb);
    return res;
}

}
