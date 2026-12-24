// SPDX-License-Identifier: Apache-2.0

#ifndef DATASYSTEM_WORKER_PACKED_READ_CLEANUP_H
#define DATASYSTEM_WORKER_PACKED_READ_CLEANUP_H

#include <chrono>
#include <memory>

namespace datasystem {
namespace object_cache {
namespace packed {
enum class CleanupResult { DRAINED, RETRY, RETAINED, STOPPING, REPLACED, EXHAUSTED };

// RefreshMeta runs before RemoveClient. Do not retire a live or re-registered client.
template <typename Client, typename Current, typename Retire, typename Stopping, typename Delay>
CleanupResult DrainDisconnected(const std::weak_ptr<Client> &original, Current current, Retire retire, Stopping stopping,
                                Delay delay)
{
    constexpr int backoffMs[] = { 0, 1, 4, 16, 64, 256, 512, 1024 };
    for (int wait : backoffMs) {
        if (stopping()) {
            return CleanupResult::STOPPING;
        }
        if (wait) {
            delay(std::chrono::milliseconds(wait));
            if (stopping()) {
                return CleanupResult::STOPPING;
            }
        }
        if (auto client = current()) {
            if (client != original.lock()) {
                return CleanupResult::REPLACED;
            }
            continue;
        }
        auto result = retire();
        if (result != CleanupResult::RETRY) {
            return result;
        }
    }
    return CleanupResult::EXHAUSTED;
}
}  // namespace packed
}  // namespace object_cache
}  // namespace datasystem

#endif
