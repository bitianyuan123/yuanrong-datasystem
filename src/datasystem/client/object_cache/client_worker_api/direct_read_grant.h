// SPDX-License-Identifier: Apache-2.0

#ifndef DATASYSTEM_CLIENT_DIRECT_READ_GRANT_H
#define DATASYSTEM_CLIENT_DIRECT_READ_GRANT_H

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace datasystem {
namespace object_cache {
struct DirectReadOptions {
    const std::string &session;
    uint32_t rails;
};

namespace direct_read {
inline bool LowerHex(std::string_view text)
{
    return std::all_of(text.begin(), text.end(), [](char c) {
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
    });
}

inline bool ValidOptions(const DirectReadOptions &options)
{
    return options.session.size() == 32 && LowerHex(options.session) && options.rails >= 1 && options.rails <= 4;
}

inline bool ValidAck(const DirectReadOptions &options, std::string_view echoedSession, uint32_t echoedRails,
                     int grants, size_t expected)
{
    return options.session == echoedSession && options.rails == echoedRails && grants >= 0
           && static_cast<size_t>(grants) == expected;
}

inline uint64_t ObjectSize(std::string_view key)
{
    constexpr size_t digest = 64;
    constexpr size_t role = 4 + digest;
    constexpr size_t second = role + 9;
    constexpr size_t sizeOffset = second + digest + 1;
    constexpr size_t prefixSuffix = sizeOffset + 1 + digest;
    if (key.size() <= prefixSuffix || key.size() > prefixSuffix + 20 || key.substr(0, 4) != "hs1."
        || !LowerHex(key.substr(4, digest))
        || (key.substr(role, 9) != ".m.data2." && key.substr(role, 9) != ".m.data3.")
        || !LowerHex(key.substr(second, digest)) || key[sizeOffset - 1] != '.' || key[sizeOffset] == '0'
        || key[key.size() - digest - 1] != '.' || !LowerHex(key.substr(key.size() - digest))) {
        return 0;
    }
    uint64_t bytes = 0;
    auto end = key.data() + key.size() - digest - 1;
    auto parsed = std::from_chars(key.data() + sizeOffset, end, bytes);
    return parsed.ec == std::errc{} && parsed.ptr == end ? bytes : 0;
}

inline bool ValidKeys(const std::vector<std::string> &keys)
{
    if (keys.empty() || keys.size() > 1024) {
        return false;
    }
    std::unordered_set<std::string_view> seen;
    for (const auto &key : keys) {
        if (!ObjectSize(key) || !seen.emplace(key).second) {
            return false;
        }
    }
    return true;
}

inline bool ValidUuid(std::string_view text)
{
    return text.size() == 36 && text[8] == '-' && text[13] == '-' && text[18] == '-' && text[23] == '-'
           && LowerHex(text.substr(0, 8)) && LowerHex(text.substr(9, 4)) && LowerHex(text.substr(14, 4))
           && LowerHex(text.substr(19, 4)) && LowerHex(text.substr(24, 12));
}

inline bool ValidToken(uint32_t token)
{
    constexpr uint32_t arenaToken = 0xACFE;
    return token != 0 && token != arenaToken;
}

inline bool ValidSegment(std::string_view wire, uint64_t bytes, uint64_t pageBytes)
{
    constexpr uint32_t plainReadOnly = 0x41;
    if (!bytes || !pageBytes || wire.size() != 48 || bytes > UINT64_MAX - (pageBytes - 1)) {
        return false;
    }
    auto field = [&](size_t offset, size_t length) {
        uint64_t value = 0;
        for (auto c : wire.substr(offset, length)) {
            value = (value << 8) | static_cast<uint8_t>(c);
        }
        return value;
    };
    const auto va = field(24, 8);
    const auto length = field(32, 8);
    const auto rounded = ((bytes + pageBytes - 1) / pageBytes) * pageBytes;
    return (field(0, 8) || field(8, 8)) && va && va % pageBytes == 0 && length == rounded && length <= UINT64_MAX - va
           && field(40, 4) == plainReadOnly && ValidToken(static_cast<uint32_t>(field(44, 4)));
}

template <typename Grant>
bool ValidGrant(const Grant &grant, const std::string &key, uint32_t index, uint32_t rails, uint64_t pageBytes)
{
    if (!grant.has_object_index() || grant.object_index() != index || grant.key() != key || !grant.version()
        || !grant.size() || grant.size() != ObjectSize(key) || grant.owner().empty() || grant.owner().size() > 256
        || !ValidUuid(grant.epoch()) || !ValidUuid(grant.token()) || grant.rails_size() != static_cast<int>(rails)) {
        return false;
    }
    for (int i = 0; i < grant.rails_size(); ++i) {
        const auto &rail = grant.rails(i);
        if (rail.index() != static_cast<uint32_t>(i) || !rail.jetty_id() || !ValidToken(rail.jetty_token())
            || !ValidSegment(rail.segment(), grant.size(), pageBytes)) {
            return false;
        }
        if (i && rail.segment().compare(24, 16, grant.rails(0).segment(), 24, 16)) {
            return false;
        }
        for (int j = 0; j < i; ++j) {
            if (rail.segment().compare(0, 20, grant.rails(j).segment(), 0, 20) == 0) {
                return false;
            }
        }
    }
    return true;
}
}  // namespace direct_read

// A Get retry on a new client identity cannot acknowledge retirement on the original worker.
class DirectReadRoutes {
public:
    bool Begin(const DirectReadOptions &options, const std::string &client, const std::string &worker,
               uint32_t generation, const std::vector<std::string> &keys, bool release)
    {
        if (client.empty() || worker.empty() || !direct_read::ValidOptions(options) || !direct_read::ValidKeys(keys)) {
            return false;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        auto [it, created] = routes_.try_emplace(options.session);
        auto &route = it->second;
        if (created) {
            route.client = client;
            route.worker = worker;
            route.generation = generation;
            route.rails = options.rails;
        }
        if (route.busy || route.client != client || route.worker != worker || route.generation != generation
            || route.rails != options.rails || (route.closing && !release)) {
            return false;
        }
        if (!release) {
            route.keys.insert(keys.begin(), keys.end());
        }
        route.closing = release;
        route.busy = true;
        return true;
    }

    void Finish(const DirectReadOptions &options, const std::vector<std::string> &keys, bool released)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = routes_.find(options.session);
        if (it == routes_.end()) {
            return;
        }
        auto &route = it->second;
        route.busy = false;
        if (route.closing && released) {
            for (const auto &key : keys) {
                route.keys.erase(key);
            }
        }
        if (route.keys.empty()) {
            routes_.erase(it);
        }
    }

private:
    struct Route {
        std::string client;
        std::string worker;
        uint32_t generation = 0;
        uint32_t rails = 0;
        bool busy = false;
        bool closing = false;
        std::unordered_set<std::string> keys;
    };
    std::mutex mutex_;
    std::unordered_map<std::string, Route> routes_;
};
}  // namespace object_cache
}  // namespace datasystem

#endif
