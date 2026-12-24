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

#ifndef DATASYSTEM_WORKER_OBJECT_CACHE_PACKED_READ_LEASE_H
#define DATASYSTEM_WORKER_OBJECT_CACHE_PACKED_READ_LEASE_H

#include <bitset>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace datasystem {
namespace object_cache {
namespace packed {
constexpr uint32_t ACQUIRE_READ = 1;
constexpr uint32_t RELEASE_READ = 2;
constexpr uint32_t PREPARE_READ = 3;

// A lost release reply may mean the owner already reused the address.
enum class ReadState { PENDING, READY, RETIRING, QUARANTINED };

// Reject late grants even if release arrived before acquire. Older serials fail closed.
class RetiredSerials {
public:
    bool Contains(uint64_t serial) const
    {
        return !serial || (high_ >= serial && (high_ - serial >= bits_.size() || bits_.test(high_ - serial)));
    }

    void Mark(uint64_t serial)
    {
        if (serial > high_) {
            bits_ <<= serial - high_;
            high_ = serial;
        }
        if (high_ - serial < bits_.size()) {
            bits_.set(high_ - serial);
        }
    }

private:
    uint64_t high_ = 0;
    std::bitset<16384> bits_;
};

template <typename Record>
class ReadLedger {
public:
    using Key = std::pair<std::string, std::string>;
    using Entry = std::shared_ptr<Record>;

    // Conflicting reads and retirements cannot overlap, even while an RPC is in flight.
    bool Enter(const std::string &client, const std::vector<std::string> &keys)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto &key : keys) {
            if (active_.count({ client, key })) {
                return false;
            }
        }
        for (const auto &key : keys) {
            active_.emplace(client, key);
        }
        return true;
    }

    void Leave(const std::string &client, const std::vector<std::string> &keys)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto &key : keys) {
            active_.erase({ client, key });
        }
    }

    bool EnterClient(const std::string &client, std::vector<std::string> &keys)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto busy = active_.lower_bound({ client, {} });
        if (busy != active_.end() && busy->first == client) {
            return false;
        }
        auto item = entries_.lower_bound({ client, {} });
        while (item != entries_.end() && item->first.first == client) {
            keys.push_back(item->first.second);
            active_.insert(item->first);
            ++item;
        }
        return true;
    }

    Entry Find(const Key &key)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = entries_.find(key);
        return it == entries_.end() ? nullptr : it->second.record;
    }

    bool Insert(const Key &key, const Entry &record, uint64_t limit, uint32_t slots, const void *backing = nullptr)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        bool shared = backing && shares_.count(backing);
        if (!record || !record->charge || used_ > limit || (!shared && record->charge > limit - used_)
            || entries_.size() >= slots || !entries_.emplace(key, Slot{ record, backing }).second) {
            return false;
        }
        if (backing) {
            ++shares_[backing];
        }
        if (!shared) {
            used_ += record->charge;
        }
        return true;
    }

    void Erase(const Key &key, const Entry &expected)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = entries_.find(key);
        if (it != entries_.end() && it->second.record == expected) {
            auto backing = it->second.backing;
            if (!backing || --shares_.at(backing) == 0) {
                used_ -= expected->charge;
                if (backing) {
                    shares_.erase(backing);
                }
            }
            entries_.erase(it);
        }
    }

private:
    std::mutex mutex_;
    uint64_t used_ = 0;
    struct Slot {
        Entry record;
        const void *backing;
    };
    std::map<Key, Slot> entries_;
    std::map<const void *, uint32_t> shares_;
    std::set<Key> active_;
};

template <typename Records>
bool BeginRetire(const Records &entries)
{
    for (const auto &entry : entries) {
        if (entry->state == ReadState::QUARANTINED) {
            return false;
        }
    }
    for (const auto &entry : entries) {
        entry->state = ReadState::RETIRING;
    }
    return true;
}

template <typename Submit, typename Drain>
bool ReadWaves(int count, size_t depth, Submit submit, Drain drain)
{
    std::vector<uint64_t> wave;
    std::vector<uint64_t> keys;
    wave.reserve(depth);
    for (int i = 0; i < count; ++i) {
        keys.clear();
        bool ok = submit(i, keys) && !keys.empty();
        wave.insert(wave.end(), keys.begin(), keys.end());
        if (!ok || wave.size() >= depth || i + 1 == count) {
            if ((!wave.empty() && !drain(wave)) || !ok) {
                return false;
            }
            wave.clear();
        }
    }
    return true;
}
}  // namespace packed
}  // namespace object_cache
}  // namespace datasystem
#endif
