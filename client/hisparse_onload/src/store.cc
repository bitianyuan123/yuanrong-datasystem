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

#include "hisparse_onload/store.h"

#include <algorithm>
#include <chrono>
#include <utility>

namespace datasystem {
namespace hisparse_onload {
namespace {
constexpr uint64_t FNV_OFFSET = 1469598103934665603ULL;
constexpr uint64_t FNV_PRIME = 1099511628211ULL;
constexpr int64_t NEVER_EXPIRES = 0;
constexpr int64_t WHOLE_OBJECT = 0;

int64_t NowNs()
{
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
}

std::string Fingerprint(const Manifest &manifest)
{
    std::string text = manifest.compatibilityId + ":" + std::to_string(manifest.validTokens);
    for (const ShardRef &shard : manifest.shards) {
        text += "|" + shard.key + ":" + std::to_string(shard.contentVersion) + ":" + std::to_string(shard.length) + ":"
                + std::to_string(shard.digest);
    }
    return text;
}

bool Terminal(Status status)
{
    return !status.Is(StatusCode::K_PENDING);
}
}  // namespace

uint64_t DigestBytes(const uint8_t *bytes, int64_t length)
{
    uint64_t digest = FNV_OFFSET;
    for (int64_t i = 0; i < length; ++i) {
        digest ^= bytes[i];
        digest *= FNV_PRIME;
    }
    return digest;
}

Store::Store(Options options) : options_(options)
{
    InstallDefaultHook();
}

void Store::InstallDefaultHook()
{
    hook_ = [this](const std::string &key, int64_t version, std::vector<uint8_t> *bytes) {
        std::lock_guard<std::mutex> guard(mutex_);
        for (const auto *source : { &durable_, &remote_, &spilled_ }) {
            const auto found = source->find(key);
            if (found != source->end() && found->second.version == version) {
                *bytes = found->second.bytes;
                return Status::OK();
            }
        }
        return Status(StatusCode::K_NOT_FOUND);
    };
}

Status Store::Resolve(const std::vector<std::string> &keys, std::vector<LocationHint> *hints)
{
    if (hints == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    hints->clear();
    hints->reserve(keys.size());
    for (const std::string &key : keys) {
        LocationHint hint;
        hint.key = key;
        const auto object = objects_.find(key);
        if (object != objects_.end()) {
            hint.contentVersion = object->second.version;
            hint.locality = object->second.locality;
            hint.size = object->second.size;
        }
        const auto manifest = manifests_.find(key);
        if (manifest != manifests_.end()) {
            hint.manifestVersion = manifest->second.version;
        }
        hints->push_back(std::move(hint));
    }
    return Status::OK();
}

bool Store::Recoverable(const Object &object) const
{
    return object.durable || object.remote;
}

bool Store::Evictable(const Object &object) const
{
    if (object.leases > 0) {
        return false;
    }
    if (Recoverable(object)) {
        return true;
    }
    return object.manifestRefs == 0 && object.expireAtNs != NEVER_EXPIRES && NowNs() >= object.expireAtNs;
}

void Store::FreeBytes(int64_t bytes)
{
    localBytes_ = std::max<int64_t>(0, localBytes_ - bytes);
}

Status Store::ReserveBytes(int64_t bytes, bool evict)
{
    if (localBytes_ + bytes <= options_.localBudgetBytes) {
        localBytes_ += bytes;
        return Status::OK();
    }
    if (evict) {
        std::vector<std::string> candidates;
        for (const auto &entry : objects_) {
            if (entry.second.locality == Locality::K_LOCAL && Evictable(entry.second)) {
                candidates.push_back(entry.first);
            }
        }
        for (const std::string &key : candidates) {
            Object &object = objects_[key];
            FreeBytes(object.size);
            object.bytes.clear();
            object.bytes.shrink_to_fit();
            object.locality = Locality::K_REMOTE;
            object.extentGeneration = ++generation_;
            if (localBytes_ + bytes <= options_.localBudgetBytes) {
                break;
            }
        }
        if (localBytes_ + bytes <= options_.localBudgetBytes) {
            localBytes_ += bytes;
            return Status::OK();
        }
    }
    return Status(StatusCode::K_NO_CAPACITY);
}

void Store::ApplyTicketResult(uint64_t ticket, size_t index, Status status)
{
    const auto found = tickets_.find(ticket);
    if (found != tickets_.end()) {
        found->second.status[index] = static_cast<int32_t>(status.code);
    }
}

Status Store::SettleInFlightLocked(const InFlightKey &key, Status status, std::vector<uint8_t> &&bytes)
{
    const auto flight = inFlight_.find(key);
    if (flight == inFlight_.end()) {
        return Status::OK();
    }
    const auto object = objects_.find(key.first);
    if (status.IsOk() && (object == objects_.end() || object->second.version != key.second)) {
        status = Status(StatusCode::K_STALE);
    }
    if (status.IsOk()) {
        object->second.bytes = std::move(bytes);
        object->second.size = static_cast<int64_t>(object->second.bytes.size());
        object->second.locality = Locality::K_LOCAL;
        object->second.extentGeneration = ++generation_;
    } else {
        FreeBytes(flight->second.bytes);
    }
    for (const auto &subscriber : flight->second.subscribers) {
        ApplyTicketResult(subscriber.first, subscriber.second, status);
    }
    inFlight_.erase(flight);
    return Status::OK();
}

Status Store::Prefetch(const std::vector<ObjectRef> &refs, int64_t byteBudget, uint64_t *ticket,
                       std::vector<PrefetchItem> *items)
{
    if (ticket == nullptr || items == nullptr || byteBudget < 0) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    TransferHook hook;
    std::vector<InFlightKey> transfers;
    uint64_t id = 0;
    {
        std::lock_guard<std::mutex> guard(mutex_);
        hook = hook_;
        id = nextTicketId_++;
        Ticket &issued = tickets_[id];
        issued.keys.reserve(refs.size());
        issued.versions.reserve(refs.size());
        issued.status.reserve(refs.size());
        items->clear();
        int64_t budget = byteBudget;
        for (const ObjectRef &ref : refs) {
            PrefetchItem item{ ref.key, ref.contentVersion, Status::OK() };
            const auto object = objects_.find(ref.key);
            if (object == objects_.end()) {
                item.status = Status(StatusCode::K_NOT_FOUND);
            } else if (ref.contentVersion >= 0 && object->second.version != ref.contentVersion) {
                item.status = Status(StatusCode::K_STALE);
            } else if (object->second.locality == Locality::K_LOCAL) {
                item.contentVersion = object->second.version;
            } else {
                const InFlightKey key{ ref.key, object->second.version };
                item.contentVersion = object->second.version;
                const auto flight = inFlight_.find(key);
                if (flight != inFlight_.end()) {
                    flight->second.subscribers.emplace_back(id, items->size());
                    item.status = Status(StatusCode::K_PENDING);
                } else if (budget >= object->second.size
                           && ReserveBytes(object->second.size, true).IsOk()) {
                    budget -= object->second.size;
                    InFlight &started = inFlight_[key];
                    started.bytes = object->second.size;
                    started.subscribers.emplace_back(id, items->size());
                    transfers.push_back(key);
                    item.status = Status(StatusCode::K_PENDING);
                } else {
                    item.status = Status(StatusCode::K_NO_CAPACITY);
                }
            }
            issued.keys.push_back(ref.key);
            issued.versions.push_back(item.contentVersion);
            issued.status.push_back(static_cast<int32_t>(item.status.code));
            items->push_back(std::move(item));
        }
    }
    for (const InFlightKey &key : transfers) {
        std::vector<uint8_t> bytes;
        const Status status = hook(key.first, key.second, &bytes);
        if (!status.Is(StatusCode::K_PENDING)) {
            std::lock_guard<std::mutex> guard(mutex_);
            SettleInFlightLocked(key, status, std::move(bytes));
        }
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const auto settled = tickets_.find(id);
    if (settled != tickets_.end()) {
        for (size_t i = 0; i < items->size() && i < settled->second.status.size(); ++i) {
            (*items)[i].status = Status(static_cast<StatusCode>(settled->second.status[i]));
        }
    }
    *ticket = id;
    return Status::OK();
}

Status Store::PollPrefetch(uint64_t ticket, std::vector<PrefetchItem> *items)
{
    if (items == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const auto found = tickets_.find(ticket);
    if (found == tickets_.end()) {
        return Status(StatusCode::K_NOT_FOUND);
    }
    items->clear();
    const Ticket &issued = found->second;
    bool done = true;
    for (size_t i = 0; i < issued.keys.size(); ++i) {
        const Status status(static_cast<StatusCode>(issued.status[i]));
        done = done && Terminal(status);
        items->push_back(PrefetchItem{ issued.keys[i], issued.versions[i], status });
    }
    if (done) {
        tickets_.erase(found);
    }
    return Status::OK();
}

Status Store::CancelPrefetch(uint64_t ticket)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto found = tickets_.find(ticket);
    if (found == tickets_.end()) {
        return Status::OK();
    }
    for (auto &flight : inFlight_) {
        auto &subscribers = flight.second.subscribers;
        for (auto subscriber = subscribers.begin(); subscriber != subscribers.end();) {
            if (subscriber->first == ticket) {
                found->second.status[subscriber->second] = static_cast<int32_t>(StatusCode::K_CANCELLED);
                subscriber = subscribers.erase(subscriber);
            } else {
                ++subscriber;
            }
        }
    }
    for (auto flight = inFlight_.begin(); flight != inFlight_.end();) {
        if (flight->second.subscribers.empty()) {
            FreeBytes(flight->second.bytes);
            flight = inFlight_.erase(flight);
        } else {
            ++flight;
        }
    }
    for (auto &status : found->second.status) {
        if (status == static_cast<int32_t>(StatusCode::K_PENDING)) {
            status = static_cast<int32_t>(StatusCode::K_CANCELLED);
        }
    }
    tickets_.erase(found);
    return Status::OK();
}

Status Store::FinishTransfer(const std::string &key, int64_t contentVersion, bool ok)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const InFlightKey id{ key, contentVersion };
    if (inFlight_.count(id) == 0) {
        return Status::OK();
    }
    std::vector<uint8_t> bytes;
    Status status(ok ? StatusCode::K_OK : StatusCode::K_TIMEOUT);
    if (ok) {
        for (const auto *source : { &durable_, &remote_, &spilled_ }) {
            const auto found = source->find(key);
            if (found != source->end() && found->second.version == contentVersion) {
                bytes = found->second.bytes;
                break;
            }
        }
        if (bytes.empty()) {
            status = Status(StatusCode::K_CORRUPT);
        }
    }
    return SettleInFlightLocked(id, status, std::move(bytes));
}

Status Store::AcquireRead(const ObjectRef &ref, int64_t offset, int64_t length, ReadLease *lease)
{
    if (lease == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const auto found = objects_.find(ref.key);
    if (found == objects_.end()) {
        return Status(StatusCode::K_NOT_FOUND);
    }
    Object &object = found->second;
    if (ref.contentVersion >= 0 && object.version != ref.contentVersion) {
        return Status(StatusCode::K_STALE);
    }
    if (object.locality != Locality::K_LOCAL) {
        return Status(StatusCode::K_PENDING);
    }
    if (length == WHOLE_OBJECT) {
        length = object.size - offset;
    }
    if (offset < 0 || length < 0 || offset > object.size - length) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    lease->leaseId = nextLeaseId_++;
    lease->key = ref.key;
    lease->contentVersion = object.version;
    lease->extentGeneration = object.extentGeneration;
    lease->offset = offset;
    lease->length = length;
    ++object.leases;
    leases_[lease->leaseId] = *lease;
    return Status::OK();
}

Status Store::Release(const ReadLease &lease)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto found = leases_.find(lease.leaseId);
    if (found == leases_.end()) {
        return Status::OK();
    }
    const auto object = objects_.find(found->second.key);
    if (object != objects_.end() && object->second.version == found->second.contentVersion
        && object->second.leases > 0) {
        --object->second.leases;
    }
    leases_.erase(found);
    return Status::OK();
}

Status Store::Retain(const std::string &pageKey, int64_t manifestVersion, uint64_t requestEpoch, LogicalRef *ref)
{
    if (ref == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const auto manifest = manifests_.find(pageKey);
    if (manifest == manifests_.end()
        || (manifestVersion >= 0 && manifest->second.version != manifestVersion)) {
        return Status(StatusCode::K_NOT_FOUND);
    }
    for (const ShardRef &shard : manifest->second.manifest.shards) {
        const auto object = objects_.find(shard.key);
        if (object == objects_.end() || object->second.version != shard.contentVersion
            || (object->second.locality != Locality::K_LOCAL && !Recoverable(object->second))) {
            return Status(StatusCode::K_NOT_FOUND);
        }
    }
    ++manifest->second.logicalRefs;
    *ref = LogicalRef{ pageKey, manifest->second.version, requestEpoch };
    return Status::OK();
}

Status Store::DropLogicalRef(const LogicalRef &ref)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto manifest = manifests_.find(ref.pageKey);
    if (manifest != manifests_.end() && manifest->second.version == ref.manifestVersion
        && manifest->second.logicalRefs > 0) {
        --manifest->second.logicalRefs;
    }
    return Status::OK();
}

Status Store::BeginWrite(const WriteIntent &intent, WriteLease *lease)
{
    if (lease == nullptr || intent.size <= 0) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const Status reserved = ReserveBytes(intent.size, true);
    if (reserved.IsError()) {
        return reserved;
    }
    const uint64_t opId = nextOpId_++;
    WriteOp &operation = writes_[opId];
    operation.intent = intent;
    operation.staging.assign(static_cast<size_t>(intent.size), 0);
    operation.extentGeneration = ++generation_;
    operation.receipt = CommitReceipt{ opId, intent.objectKey, -1, 0, AckLevel::K_OWNER, CommitState::K_PENDING };
    *lease = WriteLease{ opId, intent.objectKey, 0, intent.size, operation.extentGeneration };
    return Status::OK();
}

uint8_t *Store::WriteBuffer(const WriteLease &lease)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto operation = writes_.find(lease.opId);
    if (operation == writes_.end() || operation->second.state != CommitState::K_PENDING
        || operation->second.extentGeneration != lease.extentGeneration) {
        return nullptr;
    }
    return operation->second.staging.data();
}

Status Store::WriteRegion(uint64_t opId, uint8_t **data, int64_t *length)
{
    if (data == nullptr || length == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const auto operation = writes_.find(opId);
    if (operation == writes_.end() || operation->second.state != CommitState::K_PENDING) {
        return Status(StatusCode::K_STALE);
    }
    *data = operation->second.staging.data();
    *length = operation->second.intent.size;
    return Status::OK();
}

Status Store::Commit(const WriteLease &lease, int64_t validBytes, uint64_t digest, AckLevel ack, CommitReceipt *receipt)
{
    if (receipt == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const auto operation = writes_.find(lease.opId);
    if (operation == writes_.end()) {
        return Status(StatusCode::K_UNKNOWN_COMMIT);
    }
    WriteOp &current = operation->second;
    if (current.state == CommitState::K_COMMITTED) {
        if (current.digest != digest || current.receipt.validBytes != validBytes) {
            return Status(StatusCode::K_CONFLICT);
        }
        *receipt = current.receipt;
        return Status::OK();
    }
    if (current.state == CommitState::K_ABORTED) {
        return Status(StatusCode::K_CANCELLED);
    }
    if (current.extentGeneration != lease.extentGeneration) {
        return Status(StatusCode::K_STALE);
    }
    if (validBytes <= 0 || validBytes > current.intent.size) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    if (digest != 0 && DigestBytes(current.staging.data(), validBytes) != digest) {
        return Status(StatusCode::K_CORRUPT);
    }
    const auto existing = objects_.find(current.intent.objectKey);
    if (existing != objects_.end()
        && (existing->second.manifestRefs > 0 || Recoverable(existing->second) || existing->second.leases > 0)) {
        return Status(StatusCode::K_CONFLICT);
    }
    const AckLevel granted = ack == AckLevel::K_DURABLE && options_.durableBackend && !options_.externalBacking
        ? AckLevel::K_DURABLE
        : AckLevel::K_OWNER;
    Object object;
    object.key = current.intent.objectKey;
    object.version = existing != objects_.end() ? existing->second.version + 1 : 1;
    const int64_t version = object.version;
    object.bytes.assign(current.staging.begin(), current.staging.begin() + validBytes);
    object.size = validBytes;
    object.locality = Locality::K_LOCAL;
    object.remote = current.intent.shared;
    object.durable = granted == AckLevel::K_DURABLE;
    object.digest = digest == 0 ? DigestBytes(object.bytes.data(), validBytes) : digest;
    object.extentGeneration = ++generation_;
    if (existing != objects_.end()) {
        FreeBytes(existing->second.size);
    }
    if (!options_.externalBacking) {
        const Copy copy{ object.version, object.bytes, object.digest };
        if (object.remote) {
            remote_[object.key] = copy;
        }
        if (object.durable) {
            durable_[object.key] = copy;
        }
    }
    localBytes_ += object.size;
    objects_[object.key] = std::move(object);
    current.state = CommitState::K_COMMITTED;
    current.digest = digest;
    current.receipt = CommitReceipt{ lease.opId, lease.objectKey, version, validBytes, granted, CommitState::K_COMMITTED };
    current.durableRecord = object.durable;
    current.staging.clear();
    current.staging.shrink_to_fit();
    FreeBytes(current.intent.size);
    *receipt = current.receipt;
    return Status::OK();
}

Status Store::Abort(const WriteLease &lease)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto operation = writes_.find(lease.opId);
    if (operation == writes_.end()) {
        return Status(StatusCode::K_UNKNOWN_COMMIT);
    }
    WriteOp &current = operation->second;
    if (current.state == CommitState::K_COMMITTED) {
        return Status(StatusCode::K_CONFLICT);
    }
    if (current.state == CommitState::K_PENDING) {
        FreeBytes(current.intent.size);
        current.staging.clear();
        current.staging.shrink_to_fit();
        current.state = CommitState::K_ABORTED;
        current.receipt.state = CommitState::K_ABORTED;
    }
    return Status::OK();
}

Status Store::QueryCommit(uint64_t opId, CommitReceipt *receipt)
{
    if (receipt == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const auto operation = writes_.find(opId);
    if (operation == writes_.end()) {
        return Status(StatusCode::K_UNKNOWN_COMMIT);
    }
    *receipt = operation->second.receipt;
    return Status::OK();
}

Status Store::PublishManifest(const Manifest &manifest, AckLevel ack, ManifestReceipt *receipt)
{
    if (receipt == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    bool allDurable = true;
    std::vector<std::string> referenced;
    for (const ShardRef &shard : manifest.shards) {
        const auto object = objects_.find(shard.key);
        if (object == objects_.end() || object->second.locality == Locality::K_MISSING) {
            return Status(StatusCode::K_NOT_FOUND);
        }
        if (object->second.version != shard.contentVersion) {
            return Status(StatusCode::K_STALE);
        }
        if ((shard.length > 0 && shard.length != object->second.size)
            || (shard.digest != 0 && shard.digest != object->second.digest)) {
            return Status(StatusCode::K_CORRUPT);
        }
        allDurable = allDurable && object->second.durable;
        if (std::find(referenced.begin(), referenced.end(), shard.key) == referenced.end()) {
            referenced.push_back(shard.key);
        }
    }
    const std::string fingerprint = Fingerprint(manifest);
    const auto existing = manifests_.find(manifest.pageKey);
    if (existing != manifests_.end()) {
        if (existing->second.fingerprint != fingerprint) {
            return Status(StatusCode::K_CONFLICT);
        }
        *receipt = ManifestReceipt{ manifest.pageKey, existing->second.version, existing->second.ack,
                                    CommitState::K_COMMITTED };
        return Status::OK();
    }
    ManifestState state;
    state.manifest = manifest;
    state.fingerprint = fingerprint;
    const AckLevel granted = ack == AckLevel::K_DURABLE && options_.durableBackend && allDurable
                                 ? AckLevel::K_DURABLE
                                 : AckLevel::K_OWNER;
    state.ack = granted;
    state.durable = granted == AckLevel::K_DURABLE;
    state.version = 1;
    for (const auto &entry : manifests_) {
        state.version = std::max(state.version, entry.second.version + 1);
    }
    for (const std::string &key : referenced) {
        ++objects_[key].manifestRefs;
    }
    manifests_[manifest.pageKey] = state;
    if (state.durable) {
        durableManifests_[manifest.pageKey] = state;
    }
    *receipt = ManifestReceipt{ manifest.pageKey, state.version, state.ack, CommitState::K_COMMITTED };
    return Status::OK();
}

Status Store::Expire(const std::string &key, int64_t ttlNs)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto object = objects_.find(key);
    if (object == objects_.end()) {
        return Status(StatusCode::K_NOT_FOUND);
    }
    object->second.expireAtNs = ttlNs > 0 ? NowNs() + ttlNs : NEVER_EXPIRES;
    return Status::OK();
}

Status Store::Evict(const std::string &key)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto object = objects_.find(key);
    if (object == objects_.end()) {
        return Status(StatusCode::K_NOT_FOUND);
    }
    if (!Evictable(object->second)) {
        return Status(StatusCode::K_NO_CAPACITY);
    }
    if (Recoverable(object->second)) {
        FreeBytes(object->second.size);
        object->second.bytes.clear();
        object->second.bytes.shrink_to_fit();
        object->second.locality = Locality::K_REMOTE;
        object->second.extentGeneration = ++generation_;
    } else {
        FreeBytes(object->second.size);
        objects_.erase(object);
    }
    return Status::OK();
}

Status Store::Spill(const std::string &key)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto object = objects_.find(key);
    if (object == objects_.end()) {
        return Status(StatusCode::K_NOT_FOUND);
    }
    if (object->second.locality != Locality::K_LOCAL || object->second.leases > 0) {
        return Status(StatusCode::K_NO_CAPACITY);
    }
    spilled_[key] = Copy{ object->second.version, object->second.bytes, object->second.digest };
    FreeBytes(object->second.size);
    object->second.bytes.clear();
    object->second.bytes.shrink_to_fit();
    object->second.locality = Locality::K_NEEDS_RESTORE;
    object->second.extentGeneration = ++generation_;
    return Status::OK();
}

Status Store::SetRemoteCopy(const std::string &key, int64_t contentVersion, const std::vector<uint8_t> &bytes)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto object = objects_.find(key);
    if (object != objects_.end() && object->second.version != contentVersion) {
        return Status(StatusCode::K_STALE);
    }
    Copy copy{ contentVersion, bytes, DigestBytes(bytes.data(), static_cast<int64_t>(bytes.size())) };
    if (copy.bytes.empty() && object != objects_.end()) {
        copy.bytes = object->second.bytes;
        copy.digest = object->second.digest;
    }
    remote_[key] = copy;
    Object &target = objects_[key];
    target.key = key;
    target.version = contentVersion;
    target.size = static_cast<int64_t>(copy.bytes.size());
    target.digest = copy.digest;
    target.remote = true;
    if (target.locality == Locality::K_MISSING) {
        target.locality = Locality::K_REMOTE;
    }
    return Status::OK();
}

Status Store::DeclareRemote(const std::string &key, int64_t contentVersion, int64_t size)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto object = objects_.find(key);
    if (contentVersion < 0 || size < 0) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    if (object != objects_.end() && object->second.version != contentVersion) {
        return Status(StatusCode::K_STALE);
    }
    Object &target = objects_[key];
    target.key = key;
    target.version = contentVersion;
    target.remote = true;
    if (target.locality == Locality::K_MISSING) {
        target.size = size;
        target.locality = Locality::K_REMOTE;
    }
    return Status::OK();
}

Status Store::CompleteTransfer(const std::string &key, int64_t contentVersion, const uint8_t *bytes, int64_t length)
{
    std::lock_guard<std::mutex> guard(mutex_);
    const InFlightKey id{ key, contentVersion };
    if (inFlight_.count(id) == 0) {
        return Status(StatusCode::K_NOT_FOUND);
    }
    const auto object = objects_.find(key);
    if (bytes == nullptr || length <= 0 || object == objects_.end() || object->second.size != length) {
        SettleInFlightLocked(id, Status(StatusCode::K_CORRUPT), {});
        return Status(StatusCode::K_CORRUPT);
    }
    SettleInFlightLocked(id, Status::OK(), std::vector<uint8_t>(bytes, bytes + length));
    return Status::OK();
}

void Store::SetTransferHook(TransferHook hook)
{
    std::lock_guard<std::mutex> guard(mutex_);
    hook_ = std::move(hook);
}

void Store::ResetTransferHook()
{
    std::lock_guard<std::mutex> guard(mutex_);
    InstallDefaultHook();
}

Status Store::ReadRegion(uint64_t leaseId, const uint8_t **data, int64_t *length)
{
    if (data == nullptr || length == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    const auto lease = leases_.find(leaseId);
    if (lease == leases_.end()) {
        return Status(StatusCode::K_STALE);
    }
    const auto object = objects_.find(lease->second.key);
    if (object == objects_.end() || object->second.extentGeneration != lease->second.extentGeneration) {
        return Status(StatusCode::K_STALE);
    }
    *data = object->second.bytes.data() + lease->second.offset;
    *length = lease->second.length;
    return Status::OK();
}

void Store::Restart()
{
    std::lock_guard<std::mutex> guard(mutex_);
    leases_.clear();
    tickets_.clear();
    inFlight_.clear();
    for (auto operation = writes_.begin(); operation != writes_.end();) {
        const bool keep = operation->second.state == CommitState::K_COMMITTED && operation->second.durableRecord;
        operation = keep ? std::next(operation) : writes_.erase(operation);
    }
    localBytes_ = 0;
    for (auto object = objects_.begin(); object != objects_.end();) {
        Object &current = object->second;
        current.leases = 0;
        current.manifestRefs = 0;
        current.expireAtNs = NEVER_EXPIRES;
        current.bytes.clear();
        current.bytes.shrink_to_fit();
        current.extentGeneration = ++generation_;
        if (Recoverable(current)) {
            current.locality = Locality::K_REMOTE;
            ++object;
        } else {
            object = objects_.erase(object);
        }
    }
    manifests_.clear();
    manifests_.insert(durableManifests_.begin(), durableManifests_.end());
    for (auto &entry : manifests_) {
        entry.second.logicalRefs = 0;
        for (const ShardRef &shard : entry.second.manifest.shards) {
            ++objects_[shard.key].manifestRefs;
        }
    }
}

int64_t Store::LocalBytesUsed() const
{
    std::lock_guard<std::mutex> guard(mutex_);
    return localBytes_;
}

int64_t Store::Generation() const
{
    std::lock_guard<std::mutex> guard(mutex_);
    return generation_;
}

Locality Store::LocalityOf(const std::string &key) const
{
    std::lock_guard<std::mutex> guard(mutex_);
    const auto object = objects_.find(key);
    return object == objects_.end() ? Locality::K_MISSING : object->second.locality;
}

Status Store::ReadBinding(const ReadLease &lease, BoundPage *page, Binding *binding)
{
    if (page == nullptr || binding == nullptr) {
        return Status(StatusCode::K_INVALID_ARGUMENT);
    }
    std::lock_guard<std::mutex> guard(mutex_);
    if (leases_.count(lease.leaseId) == 0) {
        return Status(StatusCode::K_STALE);
    }
    const auto object = objects_.find(lease.key);
    if (object == objects_.end() || object->second.extentGeneration != lease.extentGeneration
        || object->second.locality != Locality::K_LOCAL) {
        return Status(StatusCode::K_STALE);
    }
    *page = BoundPage{ object->second.bytes.data() + lease.offset, lease.length, 0 };
    *binding = Binding{ page, 1, lease.extentGeneration, ACCESS_READ };
    return Status::OK();
}
}  // namespace hisparse_onload
}  // namespace datasystem
