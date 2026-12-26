/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DATASYSTEM_COMMON_RDMA_PACKED_RAILS_H
#define DATASYSTEM_COMMON_RDMA_PACKED_RAILS_H

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <string>
#include <vector>

namespace datasystem {
struct PackedDevice {
    std::string name;
    int eid;
};

constexpr size_t MAX_PACKED_RAILS = 4;

inline bool ParsePackedDevices(const std::string &config, std::vector<PackedDevice> &devices, bool portEids = false)
{
    std::vector<PackedDevice> parsed;
    size_t begin = 0;
    while (begin < config.size()) {
        auto end = config.find(',', begin);
        auto spec = config.substr(begin, end - begin);
        auto colon = spec.find(':');
        auto name = spec.substr(0, colon);
        if (name.empty() || name.size() > 63 || name.find("bond") == 0 || colon == std::string::npos
            || colon + 1 == spec.size() || parsed.size() == MAX_PACKED_RAILS
            || name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-")
                != std::string::npos) {
            return false;
        }
        int eid = 0;
        auto last = spec.data() + spec.size();
        auto result = std::from_chars(spec.data() + colon + 1, last, eid);
        if (result.ec != std::errc{} || result.ptr != last || spec[colon + 1] == '-') {
            return false;
        }
        if (std::any_of(parsed.begin(), parsed.end(), [&](const PackedDevice &d) {
                return d.name == name && (!portEids || d.eid == eid);
            })) {
            return false;
        }
        parsed.push_back({ name, eid });
        if (end == std::string::npos) {
            break;
        }
        begin = end + 1;
        if (begin == config.size()) {
            return false;
        }
    }
    devices.swap(parsed);
    return true;
}

inline bool ParseNativeJfsDepth(const std::string &config, uint32_t maxJfs, uint32_t maxJfc, uint32_t &depth)
{
    constexpr uint32_t minDepth = 256;
    constexpr uint32_t maxDepth = 65536;
    if (config.empty()) {
        depth = minDepth;
        return true;
    }
    uint32_t requested = 0;
    const auto end = config.data() + config.size();
    const auto result = std::from_chars(config.data(), end, requested);
    if (result.ec != std::errc{} || result.ptr != end || requested < minDepth || requested > maxDepth
        || (requested & (requested - 1)) || requested > maxJfs || requested > maxJfc) {
        return false;
    }
    depth = requested;
    return true;
}

template <class Request>
bool ValidPackedPeers(const Request &parent, size_t count, bool acceptClient = false)
{
    if (count > MAX_PACKED_RAILS || count != 1 + static_cast<size_t>(parent.packed_rails_size())) {
        return false;
    }
    if (count == 1) {
        return true;
    }
    const bool client = !parent.client_id().empty();
    if (parent.urma_instance_id().empty() || parent.eid().empty() || parent.jfr_ids_size() != 1
        || (client && (!acceptClient || parent.client_entity_id().empty()))
        || (!client && (parent.address().host().empty() || !parent.address().port()))) {
        return false;
    }
    for (int i = 0; i < parent.packed_rails_size(); ++i) {
        const auto &p = parent.packed_rails(i);
        if (p.packed_rails_size() || p.client_id() != parent.client_id()
            || (client ? p.client_entity_id() != parent.client_entity_id() : !p.client_entity_id().empty())
            || p.address().host() != parent.address().host() || p.address().port() != parent.address().port()
            || p.urma_instance_id() != parent.urma_instance_id() || p.jfr_ids_size() != 1
            || p.eid().size() != parent.eid().size() || p.eid() == parent.eid()) {
            return false;
        }
        for (int j = 0; j < i; ++j) {
            if (parent.packed_rails(j).eid() == p.eid()) {
                return false;
            }
        }
    }
    return true;
}

template <typename Counts>
bool ValidPackedRailBytes(const Counts &counts, uint32_t expected, uint64_t total)
{
    if (expected == 0) {
        return counts.size() == 0;
    }
    if (expected < 2 || expected > MAX_PACKED_RAILS || static_cast<size_t>(counts.size()) != expected) {
        return false;
    }
    for (auto bytes : counts) {
        if (bytes > total) {
            return false;
        }
        total -= bytes;
    }
    return total == 0;
}
}  // namespace datasystem
#endif
