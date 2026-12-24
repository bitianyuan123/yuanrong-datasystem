// SPDX-License-Identifier: Apache-2.0

#ifndef DATASYSTEM_CLIENT_PACKED_READ_MODE_H
#define DATASYSTEM_CLIENT_PACKED_READ_MODE_H

#include <cstdint>

namespace datasystem {
namespace object_cache {
enum class PackedReadMode : uint32_t {
    ORDINARY = 0, WORKER_READ = 1, RELEASE = 2, PREPARE = 3, DIRECT_PREPARE = 4, DIRECT_RELEASE = 5
};

inline bool DirectReadControl(PackedReadMode mode)
{
    return mode == PackedReadMode::DIRECT_PREPARE || mode == PackedReadMode::DIRECT_RELEASE;
}

inline bool PackedReadControl(PackedReadMode mode)
{
    return mode == PackedReadMode::RELEASE || mode == PackedReadMode::PREPARE || DirectReadControl(mode);
}

inline bool PackedReadRequestAllowed(PackedReadMode mode, bool explicitlyPacked, bool hasIntervals)
{
    switch (mode) {
        case PackedReadMode::ORDINARY:
            return true;
        case PackedReadMode::WORKER_READ:
            return explicitlyPacked && hasIntervals;
        case PackedReadMode::DIRECT_PREPARE:
        case PackedReadMode::DIRECT_RELEASE:
        case PackedReadMode::PREPARE:
        case PackedReadMode::RELEASE:
            return explicitlyPacked && !hasIntervals;
        default:
            return false;
    }
}

inline bool PackedReadAckMatches(PackedReadMode mode, uint64_t requestedBytes, uint32_t version, uint32_t echoedMode,
                                 uint64_t readBytes)
{
    if (version != 1 || echoedMode != static_cast<uint32_t>(mode)) {
        return false;
    }
    switch (mode) {
        case PackedReadMode::ORDINARY:
            return requestedBytes > 0 && readBytes == 0;
        case PackedReadMode::WORKER_READ:
            return requestedBytes > 0 && readBytes == requestedBytes;
        case PackedReadMode::DIRECT_PREPARE:
        case PackedReadMode::DIRECT_RELEASE:
        case PackedReadMode::PREPARE:
        case PackedReadMode::RELEASE:
            return requestedBytes == 0 && readBytes == 0;
        default:
            return false;
    }
}
}  // namespace object_cache
}  // namespace datasystem

#endif
